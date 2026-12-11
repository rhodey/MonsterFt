mod common;

use monsterft::{
    error::{Code, Error, Result},
    local::{Received, SendFrame},
    proc::Proc,
    storage::ProcRole,
};
use tokio::{sync::mpsc, task::LocalSet};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    LocalSet::new().run_until(run()).await
}

async fn run() -> Result<()> {
    let args = common::ChildArgs::parse()?;

    // Adopt the inherited parent pipe before opening other child resources.
    let parent = common::parent_lifetime(&args)?;

    let mut ipc = common::child_endpoint(&args, "procA")?;
    let sender = ipc.sender();

    // Replies are queued for Gate; the IPC adapter sends them on this event loop.
    let local_send: SendFrame =
        Box::new(move |_, frame| sender.send(frame).map_err(common::send_error));

    let nodes = common::NODES.iter().map(|id| (*id).into()).collect();

    let mut proc = Proc::new(
        ProcRole::A,
        &args.id,
        nodes,
        local_send,
        &args.database_path,
        common::timeouts::proc_options(),
    )?;

    let id = args.id.clone();
    let mut repair_exit_scheduled = false;

    proc.diagnostics.on_error(move |error| {
        eprintln!("{id}/procA: {error}");

        if matches!(
            error.code,
            Some(
                Code::RepairNoQuorum
                    | Code::RepairOutside
                    | Code::RepairNoRepl
                    | Code::RepairCorrupt
            )
        ) {
            // Gate/Supervisor coordinates repair shutdown; bound the wait if it cannot.
            if !repair_exit_scheduled {
                repair_exit_scheduled = true;
                tokio::task::spawn_local(async {
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    std::process::exit(1);
                });
            }
        } else {
            std::process::exit(1);
        }
    });

    // Wait for Gate's endpoint before starting this component.
    ipc.ready().await?;

    let (incoming, receiver) = mpsc::channel(64);

    let owner = async {
        if let Err(error) = proc.run(receiver).await {
            if error.code != Some(Code::RepairCorrupt) {
                return Err(error);
            }
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            return Err(error);
        }

        // After a graceful close, Supervisor still owns this child's lifetime.
        std::future::pending::<Result<()>>().await
    };

    // Forward frames to the owner queue, without reentering the component.
    let network = async {
        loop {
            let frame = ipc.recv().await?;
            let message = Received {
                from: "gate".into(),
                frame,
            };

            incoming
                .try_send(message)
                .map_err(|error| Error::new(Code::SendError, error.to_string()))?;
        }

        #[allow(unreachable_code)]
        Ok::<(), Error>(())
    };

    // Exit if the owner, transport, or supervising parent fails.
    tokio::select! {
        result = owner => result,
        result = network => result,

        result = parent.closed() => {
            result?;

            Err(Error::new(Code::NodeNotOpen, "supervisor parent exited"))
        },
    }
}
