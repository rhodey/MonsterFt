use bytes::Bytes;
use monsterft::{
    Value,
    apply::{Apply, ApplyContext, apply_async},
    diagnostics::StopHandle,
    error::{Code, Error, Result},
    gate::{Gate, GateOptions},
    local::{LocalReply, Received, SendFrame},
    log::LogEntry,
    proc::{Options, Proc},
    protocol::{Entry, Envelope},
    rpc::{Rpc, RpcEnvelope},
    rusqlite::Connection,
    storage::{self, DatabasePaths, Meta, ProcRole},
    wire,
};
use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    path::Path,
    rc::Rc,
    time::Duration,
};
use tokio::{
    sync::{Notify, mpsc},
    task::{JoinHandle, LocalSet},
};

// Real owners and transactions, with local deliveries held at the two commit
// boundaries. Remote leader b supplies deterministic setup/CMD/cancellation RPCs.
struct Node {
    gate: Gate,
    paths: DatabasePaths,
    owners: Vec<JoinHandle<Result<()>>>,
    driver: JoinHandle<()>,
    hold_fence: Rc<Cell<bool>>,
    fences: Rc<RefCell<BTreeMap<String, (Bytes, Meta)>>>,
    receipts: Rc<RefCell<Vec<Bytes>>>,
    errors: Rc<RefCell<Vec<(String, Error)>>>,
    remote: Rc<RefCell<Vec<Rpc>>>,
    calls: Rc<RefCell<Vec<i64>>>,
    entered: Rc<Notify>,
    release: Rc<Notify>,
    apply_stop: StopHandle,
}

impl Node {
    fn new(base: &Path, held_seq: Option<i64>) -> Self {
        let paths = storage::database_paths(base).unwrap();
        let ids = vec!["a".into(), "b".into(), "c".into()];
        let mut routes = BTreeMap::new();
        let mut receivers = BTreeMap::new();
        for role in ["procA", "procB", "procC", "apply"] {
            let (tx, rx) = mpsc::channel(64);
            routes.insert(role.to_owned(), tx);
            receivers.insert(role, rx);
        }
        let remote = Rc::new(RefCell::new(Vec::new()));
        let capture = remote.clone();
        let send: SendFrame = Box::new(move |_, frame| {
            let envelope: Envelope<RpcEnvelope> = wire::decode_frame(&frame)?;
            capture.borrow_mut().push(envelope.message.rpc);
            Ok(())
        });
        let local: SendFrame = Box::new(move |to, frame| {
            routes[to]
                .try_send(Received {
                    from: "gate".into(),
                    frame,
                })
                .map_err(|e| Error::new(Code::SendError, e.to_string()))
        });
        let (gate, mut driver) = Gate::new(
            "a",
            ids.clone(),
            send,
            local,
            GateOptions {
                tick_interval: Duration::from_secs(60),
                local_timeout: Duration::from_secs(10),
                apply_timeout: Some(Duration::from_secs(10)),
                ..Default::default()
            },
        )
        .unwrap();
        let errors = Rc::new(RefCell::new(Vec::new()));
        let capture = errors.clone();
        driver
            .diagnostics()
            .on_error(move |error| capture.borrow_mut().push(("gate".into(), error.clone())));
        let hold_fence = Rc::new(Cell::new(false));
        let fences = Rc::new(RefCell::new(BTreeMap::new()));
        let mut owners = Vec::new();
        for role in ProcRole::ALL {
            let tx = gate.clone();
            let hold = hold_fence.clone();
            let held = fences.clone();
            let path = paths.proc(role).to_owned();
            let send: SendFrame = Box::new(move |_, frame| {
                if hold.get()
                    && matches!(
                        wire::decode_frame::<LocalReply>(&frame)?,
                        LocalReply::Ack {
                            outputs: Some(_),
                            ..
                        }
                    )
                {
                    let meta = storage::read_database(&path, storage::read_meta)?;
                    if meta.repair_state == storage::REPAIR_NO_REPL {
                        held.borrow_mut()
                            .insert(role.as_str().to_owned(), (frame, meta));
                        return Ok(());
                    }
                }
                tx.on_receive(frame, Some(role.as_str()))
            });
            let mut opts = Options {
                local_timeout: Duration::from_secs(10),
                ..Default::default()
            };
            opts.protocol.election_timeout = 60_000;
            let mut proc = Proc::new(role, "a", ids.clone(), send, base, opts).unwrap();
            let capture = errors.clone();
            proc.diagnostics.on_error(move |error| {
                capture
                    .borrow_mut()
                    .push((role.as_str().into(), error.clone()))
            });
            owners.push(tokio::task::spawn_local(
                proc.run(receivers.remove(role.as_str()).unwrap()),
            ));
        }
        let receipts = Rc::new(RefCell::new(Vec::new()));
        let held = receipts.clone();
        let tx = gate.clone();
        let send: SendFrame = Box::new(move |_, frame| {
            if let LocalReply::Ack {
                receipt: Some(receipt),
                ..
            } = wire::decode_frame(&frame)?
                && Some(receipt.seq) == held_seq
            {
                held.borrow_mut().push(frame);
                return Ok(());
            }
            tx.on_receive(frame, Some("apply"))
        });
        let entered = Rc::new(Notify::new());
        let release = Rc::new(Notify::new());
        let calls = Rc::new(RefCell::new(Vec::new()));
        let callback_entered = entered.clone();
        let callback_release = release.clone();
        let callback_calls = calls.clone();
        let callback = apply_async(
            async move |db: &Connection, command: Option<&[u8]>, ctx: &ApplyContext| {
                callback_calls.borrow_mut().push(ctx.seq);
                if let Some(command) = command {
                    db.execute("INSERT INTO items(value) VALUES(?)", [command])?;
                } else {
                    db.execute_batch(
                        "CREATE TABLE items(id INTEGER PRIMARY KEY,value BLOB NOT NULL) STRICT",
                    )?;
                }
                if Some(ctx.seq) == held_seq {
                    assert!(
                        !db.is_autocommit(),
                        "callback pauses inside Apply's transaction"
                    );
                    callback_entered.notify_one();
                    callback_release.notified().await;
                }
                Ok(Value::Nil)
            },
        );
        let mut apply = Apply::new("a", base, callback).unwrap();
        let apply_stop = apply.stop_handle();
        let capture = errors.clone();
        apply
            .diagnostics()
            .on_error(move |error| capture.borrow_mut().push(("apply".into(), error.clone())));
        owners.push(tokio::task::spawn_local(
            apply.run(receivers.remove("apply").unwrap(), send),
        ));
        Self {
            gate,
            paths,
            owners,
            driver: tokio::task::spawn_local(driver.run()),
            hold_fence,
            fences,
            receipts,
            errors,
            remote,
            calls,
            entered,
            release,
            apply_stop,
        }
    }

    fn rpc(&self, rpc: Rpc) {
        self.gate
            .on_receive(
                wire::encode_frame(&Envelope {
                    to: "a".into(),
                    message: RpcEnvelope {
                        from: "b".into(),
                        rpc,
                    },
                })
                .unwrap(),
                None,
            )
            .unwrap();
    }

    fn meta(&self, role: ProcRole) -> Meta {
        storage::read_database(self.paths.proc(role), storage::read_meta).unwrap()
    }

    async fn finish(self) {
        self.gate.close().await.unwrap();
        for owner in self.owners {
            owner.await.unwrap().unwrap();
        }
        self.driver.abort();
    }
}

async fn until(mut predicate: impl FnMut() -> bool) {
    while !predicate() {
        tokio::task::yield_now().await;
    }
}

fn append(seq_p: i64, commit_seq: i64, data: Option<Vec<LogEntry>>, cancelled: bool) -> Rpc {
    Rpc::Append {
        cid: rpc_id(if cancelled { "cancel" } else { "append" }),
        term: 1,
        term_p: if seq_p < 0 { -1 } else { 1 },
        seq_p,
        commit_seq,
        repl_cancelled: data.is_none().then_some(cancelled),
        data,
    }
}

#[derive(Clone, Copy, Debug)]
enum Boundary {
    BeforeFence,
    AfterFence,
    RollbackOnClose,
}

#[tokio::test(flavor = "current_thread")]
async fn cancellation_during_real_apply_preserves_receipts_and_fences_on_restart() {
    LocalSet::new()
        .run_until(async {
            for seq in [0, 1] {
                for boundary in [
                    Boundary::BeforeFence,
                    Boundary::AfterFence,
                    Boundary::RollbackOnClose,
                ] {
                    tokio::time::timeout(Duration::from_secs(10), race(seq, boundary))
                        .await
                        .unwrap_or_else(|_| {
                            panic!("setup/CMD seq {seq}, boundary {boundary:?} timed out")
                        });
                }
            }
        })
        .await;
}

async fn race(seq: i64, boundary: Boundary) {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("a");
    let node = Node::new(&base, Some(seq));
    node.gate.open().await.unwrap();
    node.rpc(append(
        -1,
        0,
        Some(vec![LogEntry {
            term: 1,
            entry: Vec::new(),
        }]),
        false,
    ));
    if seq == 1 {
        until(|| node.meta(ProcRole::A).applied_seq == 0).await;
        let cmd = Entry::Cmd {
            repair_complete: None,
            scrub: None,
            items: vec![Bytes::from_static(b"once")],
            match_index: vec![0; 3],
        };
        node.rpc(append(
            0,
            1,
            Some(vec![LogEntry {
                term: 1,
                entry: wire::encode_payload(&cmd).unwrap(),
            }]),
            false,
        ));
    }
    node.entered.notified().await;
    if matches!(boundary, Boundary::BeforeFence) {
        node.release.notify_one();
        until(|| node.receipts.borrow().len() == 1).await;
    }
    node.hold_fence.set(true);
    node.rpc(append(seq, seq, None, true));
    until(|| node.fences.borrow().len() == 3).await;
    for (_, meta) in node.fences.borrow().values() {
        assert_eq!(
            meta.repair_state,
            storage::REPAIR_NO_REPL,
            "independent reader sees the committed fence at publication"
        );
        assert_eq!(
            meta.applied_seq,
            seq - 1,
            "fencing cannot invent Apply completion"
        );
    }
    for role in ProcRole::ALL {
        let frame = node.fences.borrow().get(role.as_str()).unwrap().0.clone();
        node.gate.on_receive(frame, Some(role.as_str())).unwrap();
        if role != ProcRole::C {
            tokio::task::yield_now().await;
            assert!(
                node.gate.is_open(),
                "Gate waits for the third durable fence completion"
            );
        }
    }
    assert_eq!(
        node.gate.wait_stopped().await.code,
        Some(Code::RepairNoRepl)
    );
    assert!(node.owners.iter().all(|owner| !owner.is_finished()));
    assert_eq!(
        node.errors
            .borrow()
            .iter()
            .filter(
                |(role, error)| role.starts_with("proc") && error.code == Some(Code::RepairNoRepl)
            )
            .count(),
        3
    );
    assert!(
        !node
            .remote
            .borrow()
            .iter()
            .any(|rpc| matches!(rpc, Rpc::Ack { cid, .. } if cid == &rpc_id("cancel")))
    );

    let committed = !matches!(boundary, Boundary::RollbackOnClose);
    if committed {
        node.release.notify_one();
        until(|| node.receipts.borrow().len() == 1).await;
        let frame = node.receipts.borrow()[0].clone();
        node.gate.on_receive(frame, Some("apply")).unwrap();
        tokio::task::yield_now().await;
        for role in ProcRole::ALL {
            assert_eq!(node.meta(role).applied_seq, seq - 1);
        }
    } else {
        let closing = node.gate.close();
        until(|| node.apply_stop.is_stopped()).await;
        node.release.notify_one();
        closing.await.unwrap();
    }
    assert_eq!(
        node.calls
            .borrow()
            .iter()
            .filter(|&&called| called == seq)
            .count(),
        1
    );
    node.finish().await;

    let paths = storage::database_paths(&base).unwrap();
    let receipt = storage::read_database(&paths.apply, storage::read_apply).unwrap();
    assert_eq!(receipt.seq, if committed { seq } else { seq - 1 });
    if seq == 1 {
        let rows: i64 = storage::read_database(&paths.apply, |db| {
            Ok(db.query_row("SELECT count(*) FROM items", [], |r| r.get(0))?)
        })
        .unwrap();
        assert_eq!(rows, i64::from(committed));
    }
    let reopened = Node::new(&base, None);
    assert_eq!(
        reopened.gate.open().await.unwrap_err().code,
        Some(Code::RepairNoRepl)
    );
    assert!(
        reopened.calls.borrow().is_empty(),
        "restart does not rerun setup or command callbacks"
    );
    assert!(
        reopened.remote.borrow().is_empty(),
        "fenced restart does not participate in Raft"
    );
    for role in ProcRole::ALL {
        let meta = reopened.meta(role);
        assert_eq!(meta.repair_state, storage::REPAIR_NO_REPL);
        assert_eq!(meta.applied_seq, receipt.seq);
        assert_eq!(meta.pending_cmd_seq, (committed && seq > 0).then_some(seq));
    }
    reopened.finish().await;
}

fn rpc_id(value: impl AsRef<str>) -> String {
    format!("{:0<32}", value.as_ref())
}
