//! A Proc's startup state. The owner releases it after the committed start input.
use crate::{
    error::{Code, Error, Result},
    local::StartupRequest,
    repair::types::RepairSettings,
    storage::{Capture, ProtocolStore},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Hello,
    Opened,
    Captured,
    Adopted,
    Reconciled,
}

pub(crate) enum StartupAction {
    Ack,
    Hello {
        append_timeout: u64,
        repair: RepairSettings,
    },
    Capture(Capture),
    ConstructEngine([u8; 16]),
}

pub(crate) struct Startup {
    seed: Option<[u8; 16]>,
    step: Step,
    append_timeout: u64,
    repair: RepairSettings,
}

impl Startup {
    pub fn new(base: &std::path::Path, options: &crate::engine::Options) -> Self {
        let election_ms = options.election_timeout_ms();
        Self {
            seed: None,
            step: Step::Hello,
            append_timeout: options.append_timeout_ms(),
            repair: RepairSettings {
                database_path: base.to_owned(),
                repair_pages: options.repair_pages(),
                repair_timeout: options.repair_timeout_ms(),
                rpc_timeout: (election_ms / 10) * 3 + ((election_ms % 10) * 3).div_ceil(10),
                retryms: election_ms.div_ceil(10).max(2),
                rpc_max: options.rpc_max,
                rpc_max_bytes: options.rpc_max_bytes,
            },
        }
    }
    pub fn seed(&self) -> Result<[u8; 16]> {
        self.seed
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "Proc has not received hello"))
    }
    pub fn is_reconciled(&self) -> bool {
        self.step == Step::Reconciled
    }

    pub fn receive(
        &mut self,
        request: &StartupRequest,
        store: &mut ProtocolStore,
    ) -> Result<StartupAction> {
        if let StartupRequest::Hello { seed, .. } = request {
            if self.step != Step::Hello {
                return Err(Error::new(
                    Code::MonsterIllegal,
                    "Proc received hello after startup",
                ));
            }
            crate::storage::validate_generation(seed).map_err(|mut error| {
                error.code = Some(Code::RpcIllegal);
                error
            })?;
            // Repeated hello does not consume deterministic random values.
            self.seed = Some(*seed);
            return Ok(StartupAction::Hello {
                append_timeout: self.append_timeout,
                repair: self.repair.clone(),
            });
        }
        let seed = self.seed()?;
        match (request, self.step) {
            (
                StartupRequest::Open {
                    first_ever,
                    verify_db1,
                    ..
                },
                Step::Hello,
            ) => {
                store.open_with_options(
                    &seed,
                    first_ever.unwrap_or(true),
                    verify_db1.unwrap_or(false),
                )?;
                self.step = Step::Opened;
                Ok(StartupAction::Ack)
            }
            (StartupRequest::Capture { .. }, Step::Opened) => {
                let capture = store.capture()?;
                self.step = Step::Captured;
                Ok(StartupAction::Capture(capture))
            }
            (StartupRequest::Adopt { .. }, Step::Captured) => {
                store.adopt()?;
                self.step = Step::Adopted;
                Ok(StartupAction::Ack)
            }
            (StartupRequest::Reconcile { .. }, Step::Adopted) => {
                store.reconcile()?;
                let state = store.state_digest()?;
                self.step = Step::Reconciled;
                Ok(StartupAction::ConstructEngine(state))
            }
            _ => Err(Error::new(
                Code::MonsterIllegal,
                "Proc startup step is illegal",
            )),
        }
    }
}
