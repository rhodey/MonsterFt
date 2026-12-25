//! One of the two independent protocol owners. No output escapes an uncommitted input.
use crate::{
    Value,
    diagnostics::{Diagnostics, StopHandle, panic_error},
    engine::{self, Context, Engine, Task},
    error::{Code, Error, Result},
    executor::Executor,
    local::{self, Input, LocalReply, OrderedInput, Received, SendFrame, StartupRequest},
    protocol,
    repair::{RepairTask, db1::RepairDb1, scrub_db1::Db1Scrubber},
    rpc::{Diagnostic, GateNotice, Output, OutputMessage},
    startup::{Startup, StartupAction},
    storage::{self, ProcRole, ProtocolStore, REPAIR_NONE},
    wal::{self, WalCheckpointer},
    wire,
};
use bytes::Bytes;
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    path::Path,
    time::Duration,
};

#[derive(Clone, Debug)]
pub struct Options {
    pub protocol: engine::Options,
    pub local_timeout: Duration,
    pub iter_step: usize,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            protocol: engine::Options::default(),
            local_timeout: Duration::from_millis(1000),
            iter_step: 1024,
        }
    }
}

pub struct Proc {
    pub role: ProcRole,
    pub id: String,
    pub nodes: Vec<String>,
    pub tick_count: i64,
    pub store: ProtocolStore,
    pub diagnostics: Diagnostics,
    options: Options,
    max_time_step: u64,
    local_send: SendFrame,
    startup: Option<Startup>,
    engine: Option<Engine>,
    executor: Executor<Task>,
    watchdog: Option<tokio::time::Instant>,
    stop: StopHandle,
    stopped: bool,
    fenced: bool,
    close_error: Option<Error>,
    fatal_error: Option<Error>,
    repair1: RepairDb1,
    db1_scrubber: Option<Db1Scrubber>,
    db1_scrub_timer: Option<tokio::time::Instant>,
    db1_scrub_pending: bool,
    db1_scrub_cmd_count: u64,
    checkpointer: Option<WalCheckpointer>,
    checkpoint_failed: Option<tokio::sync::oneshot::Receiver<Error>>,
}

struct InputContext<'a> {
    engine: &'a mut Engine,
    store: &'a mut ProtocolStore,
    repair1: &'a RepairDb1,
    outputs: &'a mut Vec<Output>,
    diagnostics: &'a mut Vec<Diagnostic>,
    tick_count: i64,
}

impl Proc {
    pub fn new(
        role: ProcRole,
        id: impl Into<String>,
        nodes: Vec<String>,
        local_send: SendFrame,
        base: impl AsRef<Path>,
        options: Options,
    ) -> Result<Self> {
        let id = id.into();
        let (nodes, _) = protocol::membership(&id, nodes, options.protocol.quorum)?;
        options.protocol.validate()?;
        if options.local_timeout.is_zero() || options.local_timeout.as_millis() > i64::MAX as u128 {
            return Err(Error::new(
                Code::ArgumentIllegal,
                "localTimeout must be positive milliseconds",
            ));
        }
        let store = ProtocolStore::new(role, base.as_ref(), options.iter_step)?;
        let repair1 = RepairDb1::new(store.paths.proc(role));
        let startup = Startup::new(base.as_ref(), &options.protocol);
        let local_ms = u64::try_from(options.local_timeout.as_millis()).unwrap_or(u64::MAX);
        let max_time_step = options
            .protocol
            .election_timeout
            .saturating_mul(10)
            .max(local_ms.saturating_mul(2));
        Ok(Self {
            role,
            id,
            nodes,
            tick_count: 0,
            store,
            diagnostics: Diagnostics::default(),
            options,
            max_time_step,
            local_send,
            startup: Some(startup),
            engine: None,
            executor: Executor::new(),
            watchdog: None,
            stop: StopHandle::default(),
            stopped: false,
            fenced: false,
            close_error: None,
            fatal_error: None,
            repair1,
            db1_scrubber: None,
            db1_scrub_timer: None,
            db1_scrub_pending: false,
            db1_scrub_cmd_count: 0,
            checkpointer: None,
            checkpoint_failed: None,
        })
    }

    fn stop_db1_scrub(&mut self) {
        self.db1_scrub_timer = None;
        self.db1_scrub_pending = false;
        if let Some(mut scrubber) = self.db1_scrubber.take() {
            scrubber.close();
        }
    }

    fn schedule_db1_scrub_timer(&mut self) {
        self.db1_scrub_timer = None;
        let Some(engine) = &self.engine else {
            return;
        };
        if self.stopped
            || self.fenced
            || engine.draining
            || engine.repair_state != REPAIR_NONE
            || self.db1_scrubber.is_none()
        {
            return;
        }
        if let Some(scrub) = engine.opts.scrub
            && scrub.interval_ms > 0
        {
            self.db1_scrub_timer =
                Some(tokio::time::Instant::now() + Duration::from_millis(scrub.interval_ms));
        }
    }

    fn note_db1_scrub_cmds(&mut self, count: u64) {
        if count == 0 || self.db1_scrubber.is_none() {
            return;
        }
        let Some(scrub) = self.engine.as_ref().and_then(|e| e.opts.scrub) else {
            return;
        };
        if scrub.interval_cmd == 0 {
            return;
        }
        self.db1_scrub_cmd_count = self.db1_scrub_cmd_count.saturating_add(count);
        if self.db1_scrub_cmd_count >= scrub.interval_cmd {
            self.db1_scrub_pending = true;
        }
    }

    fn run_db1_scrub_step(&mut self) {
        self.db1_scrub_pending = false;
        self.db1_scrub_timer = None;
        let Some(engine) = &self.engine else {
            return;
        };
        if self.stopped || self.fenced || engine.draining || engine.repair_state != REPAIR_NONE {
            return;
        }
        let Some(scrub) = engine.opts.scrub else {
            return;
        };
        let db2_pages = engine.scrub_page_count.max(1) as u64;
        let db2_steps = db2_pages.div_ceil(u64::from(scrub.pages)).max(1);
        let db1_row_count = if engine.applied_seq >= 0
            && self.store.log.begin >= 0
            && engine.applied_seq >= self.store.log.begin
        {
            (engine.applied_seq - self.store.log.begin + 1) as u64
        } else {
            0
        };
        let max_rows = (db1_row_count.div_ceil(db2_steps) as usize).clamp(1, engine.opts.rpc_max);
        let max_bytes = ((scrub.pages as usize).saturating_mul(4096).max(256 * 1024))
            .min(engine.opts.rpc_max_bytes);
        self.db1_scrub_cmd_count = 0;

        let Some(scrubber) = self.db1_scrubber.as_mut() else {
            return;
        };
        match scrubber.step(max_rows, max_bytes) {
            Ok(_) => self.schedule_db1_scrub_timer(),
            Err(err) => {
                if self.stopped || self.fenced {
                    return;
                }
                let sql_base = err.sql_code.map(|c| c & 0xff);
                if matches!(sql_base, Some(5 | 6)) {
                    self.schedule_db1_scrub_timer();
                    return;
                }
                if err.code == Some(Code::GenerationDiff) {
                    self.stop_db1_scrub();
                    return;
                }
                if err.is_corruption() {
                    let repair_err = err.with_code(Code::RepairCorrupt).without_stack();
                    let hint = storage::corrupt_hint_path(self.store.paths.proc(self.role));
                    let _ = std::fs::write(hint, []);
                    let notice = Value::Map(vec![
                        ("type".into(), "db1_scrub_error".into()),
                        (
                            "error".into(),
                            wire::decode_payload(
                                &wire::encode_payload(&repair_err).unwrap_or_default(),
                            )
                            .unwrap_or(Value::Nil),
                        ),
                    ]);
                    if let Ok(frame) = wire::encode_frame(&notice) {
                        let _ = (self.local_send)("gate", frame);
                    }
                    self.fatal(repair_err);
                    return;
                }
                self.fatal(err);
            }
        }
    }

    pub fn is_open(&self) -> bool {
        self.startup.is_none() && !self.is_stopped()
    }
    pub fn is_stopped(&self) -> bool {
        self.stopped || self.stop.is_stopped()
    }
    pub fn stop_handle(&self) -> StopHandle {
        self.stop.clone()
    }
    pub fn fatal_error(&self) -> Option<&Error> {
        self.fatal_error.as_ref()
    }
    pub fn watchdog_deadline(&self) -> Option<tokio::time::Instant> {
        self.watchdog
    }

    pub fn close(&mut self) -> Result<()> {
        self.close_with(None, None)
    }

    fn close_with(&mut self, error: Option<Error>, reply: Option<LocalReply>) -> Result<()> {
        if self.stopped {
            return self.close_error.clone().map_or(Ok(()), Err);
        }
        self.stopped = true;
        self.stop.stop();
        self.watchdog = None;
        if let Some(engine) = &mut self.engine {
            engine.stop();
        }
        self.executor.clear();
        self.stop_db1_scrub();
        self.checkpoint_failed = None;
        if let Some(mut checkpointer) = self.checkpointer.take() {
            checkpointer.close();
        }
        self.close_error = self.repair1.close().err();
        let store_error = self.store.close().err();
        if self.close_error.is_none() {
            self.close_error = store_error;
        }
        // Send best-effort fatal ERR after closing storage and before local error
        // listeners run (a child owner may exit synchronously inside an error listener).
        if let Some(reply) = reply {
            self.send_best_effort(reply);
        }
        if let Some(error) = error {
            self.diagnostics.error(&error);
        }
        if let Some(error) = &self.close_error {
            self.diagnostics.error(error);
            return Err(error.clone());
        }
        self.diagnostics.close();
        Ok(())
    }

    fn fatal(&mut self, error: Error) {
        self.fatal_with_reply(error, None);
    }

    fn fatal_with_reply(&mut self, error: Error, reply: Option<LocalReply>) {
        if self.stopped {
            return;
        }
        self.fatal_error = Some(error.clone());
        let _ = self.close_with(Some(error), reply);
    }

    fn warn(&mut self, error: Error) {
        let diagnostics = self.diagnostics.clone();
        diagnostics.warn(&error, |failure| {
            if self.stopped {
                self.diagnostics.error(&failure);
            } else {
                self.fatal(failure);
            }
        });
        if self.stop.is_stopped() && !self.stopped {
            let _ = self.close();
        }
    }

    fn send_reply(&mut self, reply: LocalReply) {
        let sent = wire::encode_frame(&reply).and_then(|frame| (self.local_send)("gate", frame));
        if let Err(mut error) = sent {
            error.code = Some(Code::SendError);
            error.message = format!("Proc send {}", error.message);
            self.fatal(error);
        }
    }

    fn send_best_effort(&mut self, reply: LocalReply) {
        let _ = wire::encode_frame(&reply).and_then(|frame| (self.local_send)("gate", frame));
    }

    fn startup_request(&mut self, request: StartupRequest) -> Result<()> {
        if request.cid() < 1 {
            return Err(Error::new(Code::RpcIllegal, "Proc request cid is illegal"));
        }
        if matches!(request, StartupRequest::Close { .. }) {
            let cid = request.cid();
            let reply = match self.close() {
                Ok(()) => LocalReply::ack(cid),
                Err(error) => LocalReply::Err {
                    cid,
                    error,
                    tick_count: None,
                },
            };
            self.send_reply(reply);
            return Ok(());
        }
        if self.stopped {
            return Ok(());
        }
        if self.stop.is_stopped() {
            self.close()?;
            return Ok(());
        }
        if self.fenced {
            return Ok(());
        }
        let startup = self
            .startup
            .as_mut()
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "Proc startup is complete"))?;
        let action = startup.receive(&request, &mut self.store)?;
        let mut reply = LocalReply::ack(request.cid());
        match action {
            StartupAction::Ack => (),
            StartupAction::Hello {
                append_timeout,
                repair,
            } => {
                if let LocalReply::Ack {
                    append_timeout: timeout,
                    repair: settings,
                    ..
                } = &mut reply
                {
                    *timeout = Some(append_timeout);
                    *settings = Some(repair);
                }
            }
            StartupAction::Capture(capture) => {
                if let LocalReply::Ack { selection, .. } = &mut reply {
                    *selection = Some(capture);
                }
            }
            StartupAction::ConstructEngine(digest) => {
                self.engine = Some(Engine::new(
                    self.id.clone(),
                    self.nodes.clone(),
                    startup.seed()?,
                    self.options.protocol.clone(),
                    &self.store,
                )?);
                if let LocalReply::Ack { state, .. } = &mut reply {
                    *state = Some(digest);
                }
            }
        }
        self.send_reply(reply);
        Ok(())
    }

    fn prepare_input(&self, input: &OrderedInput) -> Result<(Task, Option<Error>)> {
        input.validate()?;
        let task = match &input.input {
            Input::Start { frame } => Task::Start {
                page_count: local::decode_start_frame(frame)?,
            },
            Input::Tick => Task::Tick,
            Input::Append { client_id, items } => Task::Submit {
                client_id: *client_id,
                items: items.clone(),
            },
            Input::Drain { client_id } => Task::Drain {
                client_id: *client_id,
            },
            Input::ApplyResult { frame } => {
                // Gate accepted this checksum already. A failure here is local and terminal.
                let payload = wire::verify_frame(frame)?;
                let reply: LocalReply = wire::decode_payload(payload)
                    .map_err(|error| error.with_code(Code::RpcIllegal))?;
                match reply {
                    LocalReply::Ack {
                        cid,
                        tick_count,
                        receipt,
                        outcomes,
                        patchset_hash,
                        ..
                    } => {
                        let tick_count = tick_count.filter(|t| *t >= 0).ok_or_else(|| {
                            Error::new(Code::RpcIllegal, "Proc apply_result reply is illegal")
                        })?;
                        if cid < 1 {
                            return Err(Error::new(
                                Code::RpcIllegal,
                                "Proc apply_result reply is illegal",
                            ));
                        }
                        Task::Apply(protocol::ApplyCompletion {
                            cid,
                            tick_count,
                            receipt: receipt.ok_or_else(|| {
                                Error::new(Code::RpcIllegal, "Apply receipt missing")
                            })?,
                            outcomes: outcomes.ok_or_else(|| {
                                Error::new(Code::RpcIllegal, "Apply outcomes missing")
                            })?,
                            patchset_hash: patchset_hash.ok_or_else(|| {
                                Error::new(Code::RpcIllegal, "Apply patchsetHash missing")
                            })?,
                        })
                    }
                    LocalReply::Err {
                        cid,
                        tick_count,
                        error,
                    } => {
                        let tick_count = tick_count.filter(|t| *t >= 0).ok_or_else(|| {
                            Error::new(Code::RpcIllegal, "Proc apply_result reply is illegal")
                        })?;
                        if cid < 1 {
                            return Err(Error::new(
                                Code::RpcIllegal,
                                "Proc apply_result reply is illegal",
                            ));
                        }
                        Task::ApplyError {
                            cid,
                            tick_count,
                            error,
                        }
                    }
                }
            }
            Input::ApplyCommitResult { frame } | Input::ApplyRollbackResult { frame } => {
                let is_commit = matches!(input.input, Input::ApplyCommitResult { .. });
                let payload = wire::verify_frame(frame)?;
                let reply: LocalReply = wire::decode_payload(payload)
                    .map_err(|error| error.with_code(Code::RpcIllegal))?;
                match reply {
                    LocalReply::Ack {
                        cid, tick_count, ..
                    } => {
                        let tick_count = tick_count.filter(|t| *t >= 0).ok_or_else(|| {
                            Error::new(Code::RpcIllegal, "Proc apply tx reply is illegal")
                        })?;
                        if cid < 1 {
                            return Err(Error::new(
                                Code::RpcIllegal,
                                "Proc apply tx reply is illegal",
                            ));
                        }
                        if is_commit {
                            Task::ApplyCommit { cid, tick_count }
                        } else {
                            Task::ApplyRollback { cid, tick_count }
                        }
                    }
                    LocalReply::Err {
                        cid,
                        tick_count,
                        error,
                    } => {
                        let tick_count = tick_count.filter(|t| *t >= 0).ok_or_else(|| {
                            Error::new(Code::RpcIllegal, "Proc apply tx reply is illegal")
                        })?;
                        if cid < 1 {
                            return Err(Error::new(
                                Code::RpcIllegal,
                                "Proc apply tx reply is illegal",
                            ));
                        }
                        if is_commit {
                            Task::ApplyCommitError {
                                cid,
                                tick_count,
                                error,
                            }
                        } else {
                            Task::ApplyRollbackError {
                                cid,
                                tick_count,
                                error,
                            }
                        }
                    }
                }
            }
            Input::Repair(input) => Task::Repair(RepairTask::Input(input.decode()?)),
            Input::ClusterMessage { frame } => {
                // Gate accepted this checksum already. A failure here is local and terminal.
                let payload = wire::verify_frame(frame)?;
                let parsed = (|| -> Result<Task> {
                    let envelope: protocol::Envelope<Value> = wire::decode_payload(payload)?;
                    let from = local::field(&envelope.message, "from").and_then(Value::as_str);
                    let Some(from) = from
                        .filter(|id| *id != self.id && self.nodes.iter().any(|peer| peer == id))
                    else {
                        return Err(Error::new(
                            Code::RpcIllegal,
                            "Proc cluster sender is illegal",
                        ));
                    };
                    if envelope.to != self.id {
                        return Err(Error::new(
                            Code::RpcIllegal,
                            "Proc cluster destination is illegal",
                        ));
                    }
                    local::kind(&envelope.message)?;
                    Ok(Task::Receive {
                        from: from.to_owned(),
                        message: envelope.message,
                    })
                })();
                match parsed {
                    Ok(task) => task,
                    Err(error) => return Ok((Task::Tick, Some(error.context("cluster frame: ")))),
                }
            }
        };
        Ok((task, None))
    }

    fn input(&mut self, input: OrderedInput) -> Result<()> {
        let (task, warning) = self.prepare_input(&input)?;
        if self
            .startup
            .as_ref()
            .is_some_and(|startup| !startup.is_reconciled())
        {
            return Err(Error::new(
                Code::MonsterIllegal,
                "Proc startup step is illegal",
            ));
        }
        let starting = matches!(input.input, Input::Start { .. });
        if self.startup.is_some() && !starting {
            return Err(Error::new(
                Code::MonsterIllegal,
                "Proc runtime has not started",
            ));
        }
        if self.startup.is_none() && starting {
            return Err(Error::new(Code::MonsterIllegal, "Proc startup is complete"));
        }
        if self.tick_count.checked_add(1) != Some(input.tick_count)
            || input.timems < self.executor.timems()
        {
            return Err(Error::new(
                Code::MonsterIllegal,
                "Proc input order is illegal",
            ));
        }
        if self.tick_count >= 1 && input.timems - self.executor.timems() > self.max_time_step {
            return Err(Error::new(
                Code::MonsterIllegal,
                "Proc clock step exceeded bound",
            ));
        }
        self.tick_count = input.tick_count;
        self.store
            .db()?
            .prepare_cached("BEGIN IMMEDIATE")?
            .execute([])?;
        self.store.check_generation()?;
        let mut outputs = Vec::new();
        let mut diagnostics = Vec::new();
        if let Some(warning) = warning {
            diagnostics.push(Diagnostic::Warn(warning));
        }
        let engine = self
            .engine
            .as_mut()
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "Proc engine is missing"))?;
        let mut context = InputContext {
            engine,
            store: &mut self.store,
            repair1: &self.repair1,
            outputs: &mut outputs,
            diagnostics: &mut diagnostics,
            tick_count: input.tick_count,
        };
        self.executor.run(
            input.timems,
            task,
            &mut context,
            |context, executor, task| {
                context.engine.dispatch(
                    task,
                    &mut Context {
                        store: context.store,
                        repair1: context.repair1,
                        executor,
                        outputs: context.outputs,
                        diagnostics: context.diagnostics,
                        tick_count: context.tick_count,
                    },
                )
            },
            |context, executor| {
                context.engine.change(&mut Context {
                    store: context.store,
                    repair1: context.repair1,
                    executor,
                    outputs: context.outputs,
                    diagnostics: context.diagnostics,
                    tick_count: context.tick_count,
                })
            },
        )?;
        // Capture and encode while the transaction still belongs to this input.
        // Encoding failure must roll it back, just like a processing failure.
        let fatal_error = self.engine.as_ref().and_then(Engine::fatal_error).cloned();
        let repair_code = fatal_error
            .as_ref()
            .and_then(|error| error.code)
            .filter(|code| {
                matches!(
                    code,
                    Code::RepairOutside | Code::RepairNoQuorum | Code::RepairNoRepl
                )
            });
        if let Some(code) = repair_code {
            outputs.push(Output {
                to: "gate".into(),
                message: OutputMessage::Notice(GateNotice::Fence { code }),
            });
        }
        let committed_outputs = outputs
            .iter()
            .map(|output| {
                let payload = wire::encode_payload(output)?;
                Ok(match self.role {
                    ProcRole::A => payload.into(),
                    ProcRole::B => Bytes::copy_from_slice(&wire::checksum(&payload)),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        if self.store.dirty || self.store.log.dirty {
            self.store.bump_rev()?;
        }
        self.store.db()?.prepare_cached("COMMIT")?.execute([])?;
        if fatal_error.is_none()
            && let Some(checkpointer) = &self.checkpointer
        {
            checkpointer.maybe_finish_reset(self.store.db()?)?;
        }
        let generation = self.store.generation();
        self.engine
            .as_mut()
            .unwrap()
            .after_commit(&self.repair1, generation.as_ref())?;
        let scrub_cmds = std::mem::take(&mut self.engine.as_mut().unwrap().db1_scrub_cmd_events);
        if self
            .engine
            .as_ref()
            .is_some_and(|e| e.draining || e.repair_state != REPAIR_NONE)
        {
            self.stop_db1_scrub();
        } else {
            self.note_db1_scrub_cmds(scrub_cmds);
        }
        if let Some(error) = fatal_error {
            if repair_code.is_none() {
                let error = if error.is_corruption() {
                    error.with_code(Code::RepairCorrupt)
                } else {
                    error
                };
                let reply = (input.cid >= 1).then(|| LocalReply::Err {
                    cid: input.cid,
                    error: error.clone().without_stack(),
                    tick_count: Some(input.tick_count),
                });
                self.fatal_with_reply(error, reply);
                return Ok(());
            }
            // Remain alive for Gate's two-Proc agreement and Supervisor cleanup.
            self.fenced = true;
            self.stop_db1_scrub();
            self.engine.as_mut().unwrap().stop();
            if let Err(close_error) = self.repair1.close() {
                diagnostics.push(Diagnostic::Error(close_error));
            }
            self.executor.clear();
            diagnostics.push(Diagnostic::Error(error));
        }
        if starting {
            self.startup = None;
            if !self.stopped && !self.fenced {
                let (checkpointer, checkpoint_failed) =
                    WalCheckpointer::start(self.store.paths.proc(self.role), None)?;
                self.checkpointer = Some(checkpointer);
                self.checkpoint_failed = Some(checkpoint_failed);
                if self.engine.as_ref().is_some_and(|e| e.opts.scrub.is_some()) {
                    self.db1_scrubber = Some(Db1Scrubber::new(
                        self.store.paths.proc(self.role),
                        self.store.generation(),
                    ));
                    self.schedule_db1_scrub_timer();
                }
            }
        }
        self.watchdog = Some(tokio::time::Instant::now() + self.options.local_timeout);
        self.send_reply(LocalReply::Ack {
            cid: input.cid,
            tick_count: Some(input.tick_count),
            outputs: Some(committed_outputs),
            selection: None,
            state: None,
            receipt: None,
            outcomes: None,
            patchset_hash: None,
            page_count: None,
            append_timeout: None,
            repair: None,
        });
        // Local diagnostics can call user code only after committing and attempting ACK.
        for diagnostic in diagnostics {
            match diagnostic {
                Diagnostic::Warn(error) => self.warn(error),
                Diagnostic::Error(error) => self.diagnostics.error(&error),
            }
            if self.stop.is_stopped() && !self.stopped {
                let _ = self.close();
            }
        }
        Ok(())
    }

    pub fn on_receive(&mut self, frame: Bytes, from: &str) {
        if from != "gate" {
            if !self.is_stopped() {
                self.warn(Error::new(
                    Code::RpcIllegal,
                    format!("Proc sender {from} is illegal, expected gate"),
                ));
            }
            return;
        }
        let mut reply_cid: Option<u64> = None;
        let processed = catch_unwind(AssertUnwindSafe(|| -> Result<()> {
            let value: Value = wire::decode_frame(&frame)?;
            reply_cid = local::field(&value, "cid")
                .and_then(Value::as_u64)
                .filter(|cid| *cid >= 1);
            let kind = local::kind(&value)?;
            if matches!(
                kind,
                "hello" | "open" | "capture" | "adopt" | "reconcile" | "ready" | "close"
            ) {
                let request: StartupRequest = local::decode_value(value)?;
                let close = matches!(request, StartupRequest::Close { .. });
                let repair_startup = self.startup.is_some()
                    && matches!(
                        request,
                        StartupRequest::Open { .. }
                            | StartupRequest::Capture { .. }
                            | StartupRequest::Adopt { .. }
                            | StartupRequest::Reconcile { .. }
                    );
                return self.startup_request(request).map_err(|error| {
                    if close {
                        reply_cid = None;
                    }
                    if repair_startup && error.is_startup_corruption() {
                        error.with_code(Code::RepairCorrupt)
                    } else {
                        error
                    }
                });
            }
            if self.stopped {
                return Ok(());
            }
            if self.stop.is_stopped() {
                self.close()?;
                return Ok(());
            }
            if self.fenced {
                return Ok(());
            }
            self.input(local::decode_value(value)?)
        }));
        match processed {
            Ok(Ok(())) => (),
            Ok(Err(error)) => {
                if !self.stopped {
                    let error = if error.is_corruption() {
                        error.with_code(Code::RepairCorrupt)
                    } else {
                        error
                    };
                    let reply = reply_cid.map(|cid| LocalReply::Err {
                        cid,
                        error: error.clone().without_stack(),
                        tick_count: None,
                    });
                    self.fatal_with_reply(error, reply);
                }
            }
            Err(panic) => {
                if !self.stopped {
                    let error = panic_error(panic);
                    let reply = reply_cid.map(|cid| LocalReply::Err {
                        cid,
                        error: error.clone().without_stack(),
                        tick_count: None,
                    });
                    self.fatal_with_reply(error, reply);
                }
            }
        }
    }

    pub fn check_watchdog(&mut self, now: tokio::time::Instant) {
        if self.watchdog.is_some_and(|deadline| deadline <= now) {
            self.fatal(Error::new(Code::LocalTimeout, "Gate communication timeout"));
        }
        if self.stop.is_stopped() && !self.stopped {
            let _ = self.close();
        }
    }

    pub async fn run(mut self, mut received: tokio::sync::mpsc::Receiver<Received>) -> Result<()> {
        let stop = self.stop.clone();
        loop {
            if self.db1_scrub_pending && !self.stopped && !self.fenced {
                self.run_db1_scrub_step();
                if self.stopped {
                    break;
                }
            }
            let deadline = self.watchdog;
            let scrub_deadline = self.db1_scrub_timer;
            tokio::select! {
                _=stop.stopped()=>{self.close()?;break;},
                failed=async {
                    match &mut self.checkpoint_failed {
                        Some(rx)=>rx.await,
                        None=>std::future::pending().await,
                    }
                }=>{
                    self.checkpoint_failed = None;
                    if !self.stopped {
                        let error = failed.unwrap_or_else(|_| wal::unexpected_exit_error());
                        self.fatal(error);
                    }
                },
                message=received.recv()=>match message {
                    Some(message)=>self.on_receive(message.frame, &message.from),
                    None=>{self.close()?;break;},
                },
                _=async {match deadline {Some(deadline)=>tokio::time::sleep_until(deadline).await,None=>std::future::pending().await}}=>self.check_watchdog(tokio::time::Instant::now()),
                _=async {match scrub_deadline {Some(deadline)=>tokio::time::sleep_until(deadline).await,None=>std::future::pending().await}}=>{
                    self.db1_scrub_timer = None;
                    self.run_db1_scrub_step();
                },
            }
            if self.stopped {
                break;
            }
        }
        self.fatal_error.or(self.close_error).map_or(Ok(()), Err)
    }
}
