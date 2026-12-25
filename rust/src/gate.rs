//! Gate orders inputs and releases only outputs committed by all three Procs.
pub use crate::diagnostics::ListenerId;
pub use crate::repair::target::{PreparedRepair, RepairContext};
use crate::{
    Value,
    diagnostics::{ErrorListener, Listeners, emit_error, emit_warn, panic_error},
    error::{Code, Error, Result},
    local::{self, COMPONENTS, Input, LocalReply, OrderedInput, PROCS, SendFrame, StartupRequest},
    protocol::{self, ApplyTx, CommandResult, Envelope, Event, Execute, Outcome, State, Status},
    repair::{
        pages,
        target::{Outgoing, RepairInstalled, RepairTarget},
        types::*,
    },
    rpc::GateNotice,
    storage::{Capture, Digest},
    wire,
};
use bytes::Bytes;
use futures_util::{FutureExt, future::LocalBoxFuture};
use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::Future,
    ops::ControlFlow,
    panic::{AssertUnwindSafe, catch_unwind},
    path::Path,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot},
    time::Instant,
};

const DEFAULT_MAX_INBOX: usize = 1024;

fn count_database_files(database_path: &Path) -> Result<usize> {
    let paths = crate::storage::database_paths(database_path)?;
    let mut count = 0;
    for path in [&paths.proc_a, &paths.proc_b, &paths.proc_c, &paths.apply] {
        match std::fs::symlink_metadata(path) {
            Ok(_) => count += 1,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(Error::new(Code::FsError, error.to_string())),
        }
    }
    Ok(count)
}

#[derive(Clone)]
pub struct GateOptions {
    pub tick_interval: Duration,
    pub local_timeout: Duration,
    pub apply_timeout: Option<Duration>,
    pub startup_timeout: Option<Duration>,
    pub before_repair: Option<BeforeRepair>,
    pub first_ever: Option<bool>,
}
impl Default for GateOptions {
    fn default() -> Self {
        Self {
            tick_interval: Duration::from_millis(10),
            local_timeout: Duration::from_millis(1000),
            apply_timeout: None,
            startup_timeout: None,
            before_repair: None,
            first_ever: None,
        }
    }
}

pub type BeforeRepair = Rc<dyn Fn(RepairContext) -> LocalBoxFuture<'static, Result<bool>>>;
impl std::fmt::Debug for GateOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GateOptions")
            .field("tick_interval", &self.tick_interval)
            .field("local_timeout", &self.local_timeout)
            .field("apply_timeout", &self.apply_timeout)
            .field("startup_timeout", &self.startup_timeout)
            .field("before_repair", &self.before_repair.is_some())
            .field("first_ever", &self.first_ever)
            .finish()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum GateEvent {
    Change(Status),
    Commit(i64),
    Cmd {
        cmd_seq: i64,
        cmd_count: usize,
    },
    Sync {
        cmd_seq: i64,
        sync_seq: i64,
        quorum: bool,
        agree: Vec<String>,
        disagree: Vec<String>,
        outcomes: Option<Vec<Outcome>>,
    },
    Close,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EventKind {
    Change,
    Commit,
    Cmd,
    Sync,
    Close,
}
impl GateEvent {
    pub fn kind(&self) -> EventKind {
        match self {
            Self::Change(_) => EventKind::Change,
            Self::Commit(_) => EventKind::Commit,
            Self::Cmd { .. } => EventKind::Cmd,
            Self::Sync { .. } => EventKind::Sync,
            Self::Close => EventKind::Close,
        }
    }
}

/// Admission happens when the operation is created. Dropping it only stops waiting.
pub struct Operation<T>(oneshot::Receiver<Result<T>>);
impl<T> Future for Operation<T> {
    type Output = Result<T>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0)
            .poll(cx)
            .map(|r| r.unwrap_or_else(|_| Err(closed())))
    }
}
impl<T> Operation<T> {
    fn failed(error: Error) -> Self {
        let (tx, rx) = oneshot::channel();
        let _ = tx.send(Err(error));
        Self(rx)
    }
}

type Reply<T> = oneshot::Sender<Result<T>>;
type Listener = Box<dyn FnMut(&GateEvent)>;
type Condition = Box<dyn FnMut(&GateEvent) -> Result<bool>>;
struct View {
    status: Status,
    open: bool,
    stopped: bool,
    closed: bool,
    error: Option<Error>,
    notify: Rc<tokio::sync::Notify>,
    repair_settings: Option<RepairSettings>,
    repair_reason: Option<Error>,
    local_repair_candidate: bool,
    pending_corrupt_check: bool,
    before_repair: Option<BeforeRepair>,
    first_ever: bool,
}
enum Command {
    Open(Reply<()>),
    Repair(PreparedRepair, Reply<()>),
    Close(Reply<()>),
    Stop,
    Drain(Reply<()>),
    Append(Vec<Bytes>, Instant, Reply<CommandResult>),
    Wait(EventKind, Condition, Reply<GateEvent>),
    Leader(bool, Reply<()>),
}
/// Gate mailbox entries contain a local component role or `None` for a cluster frame.
pub type GateMessage = (Bytes, Option<String>);
/// Local handle; event listeners and status access remain on its owner thread.
#[derive(Clone)]
pub struct Gate {
    id: String,
    nodes: Vec<String>,
    commands: mpsc::Sender<Command>,
    incoming: mpsc::Sender<GateMessage>,
    view: Rc<RefCell<View>>,
    listeners: Listeners<(EventKind, Listener)>,
    warnings: Listeners<ErrorListener>,
    errors: Listeners<ErrorListener>,
    waiters: Rc<RefCell<Vec<EventWait>>>,
    max_waiters: usize,
}
impl Gate {
    pub fn new(
        id: impl Into<String>,
        nodes: Vec<String>,
        send: SendFrame,
        local_send: SendFrame,
        options: GateOptions,
    ) -> Result<(Self, GateRunner)> {
        let id = id.into();
        let (nodes, _) = protocol::membership(&id, nodes, None)?;
        if options.tick_interval.is_zero()
            || options.local_timeout.is_zero()
            || options
                .apply_timeout
                .is_some_and(|timeout| timeout.is_zero())
            || options
                .startup_timeout
                .is_some_and(|timeout| timeout.is_zero())
        {
            return Err(Error::new(
                Code::ArgumentIllegal,
                "Gate timeouts must be positive",
            ));
        }
        let max_inbox = protocol::env_positive_usize("FT_MAX_INBOX", DEFAULT_MAX_INBOX)?;
        let max_waiters = protocol::env_positive_usize("FT_MAX_WAITERS", 1024)?;
        let first_ever = match options.first_ever {
            Some(value) => value,
            None => protocol::env_bool("FT_FIRST_EVER", false)?,
        };
        let (commands, command_rx) = mpsc::channel(max_inbox);
        let (incoming, incoming_rx) = mpsc::channel(max_inbox);
        let view = Rc::new(RefCell::new(View {
            status: Status {
                state: State::Follower,
                leader: None,
                term: 0,
                seq: -1,
                commit_seq: -1,
                commit_term: -1,
                followers: Vec::new(),
            },
            open: false,
            stopped: false,
            closed: false,
            error: None,
            notify: Rc::new(tokio::sync::Notify::new()),
            repair_settings: None,
            repair_reason: None,
            local_repair_candidate: false,
            pending_corrupt_check: false,
            before_repair: options.before_repair.clone(),
            first_ever,
        }));
        let listeners = Listeners::default();
        let warnings = Listeners::default();
        let errors = Listeners::default();
        let waiters = Rc::new(RefCell::new(Vec::new()));
        let gate = Self {
            id: id.clone(),
            nodes: nodes.clone(),
            commands,
            incoming,
            view: view.clone(),
            listeners: listeners.clone(),
            warnings: warnings.clone(),
            errors: errors.clone(),
            waiters: waiters.clone(),
            max_waiters,
        };
        let (repair_outgoing, repair_outgoing_rx) = mpsc::channel(max_inbox);
        let runner = GateRunner {
            id,
            nodes,
            send,
            local_send,
            options,
            view,
            commands: command_rx,
            incoming: incoming_rx,
            warnings,
            errors,
            seed: [0; 16],
            append_timeout: Duration::ZERO,
            stage: Stage::Idle,
            hello_done: BTreeSet::new(),
            hello_settings: BTreeMap::new(),
            repair_outgoing,
            repair_outgoing_rx,
            repair_target: None,
            repair_work: None,
            repair_reply: None,
            repair_session: None,
            repair_installed: None,
            db1_prepare: BTreeMap::new(),
            phase_wait: BTreeSet::new(),
            captures: Vec::new(),
            reconciled: Vec::new(),
            requests: BTreeMap::new(),
            stopped_requests: BTreeMap::new(),
            queue: VecDeque::new(),
            current: None,
            clients: BTreeMap::new(),
            next_cid: 1,
            next_client_id: 1,
            tick_count: 0,
            timems: 0,
            clock_start: None,
            tick_queued: false,
            next_tick: None,
            open_waiters: Vec::new(),
            close_waiters: Vec::new(),
            close_result: None,
            close_error: None,
            closing: false,
            drain_result: None,
            drain_waiters: Vec::new(),
            draining: false,
            drain_ready: false,
            shutdown_error: None,
            listeners,
            waiters,
            leader_waiters: Vec::new(),
            max_inbox,
            max_waiters,
        };
        Ok((gate, runner))
    }
    pub fn repair_needed(&self) -> bool {
        self.view.borrow().repair_reason.is_some()
    }
    pub(crate) fn local_repair_candidate(&self) -> bool {
        self.view.borrow().local_repair_candidate
    }
    pub(crate) fn has_stopped_requests(&self) -> bool {
        self.view.borrow().pending_corrupt_check
    }
    pub(crate) async fn wait_repair_notice(&self, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        loop {
            let notify = {
                let view = self.view.borrow();
                if view.repair_reason.is_some() || !view.pending_corrupt_check {
                    return;
                }
                view.notify.clone()
            };
            tokio::select! {
                _ = notify.notified() => {}
                _ = tokio::time::sleep_until(deadline) => return,
            }
        }
    }
    pub fn prepare_auto_repair(
        &self,
    ) -> impl Future<Output = Result<Option<PreparedRepair>>> + use<> {
        let id = self.id.clone();
        let (reason, settings, callback) = {
            let view = self.view.borrow();
            (
                view.repair_reason.clone(),
                view.repair_settings.clone(),
                view.before_repair.clone(),
            )
        };
        async move {
            let (Some(reason), Some(settings)) = (reason, settings) else {
                return Ok(None);
            };
            if settings.repair_pages == 0 {
                return Ok(None);
            }
            let context = RepairContext { id, reason };
            if let Some(callback) = callback {
                let work = guarded(|| Ok(callback(context.clone())))?;
                let allowed = AssertUnwindSafe(work)
                    .catch_unwind()
                    .await
                    .map_err(panic_error)??;
                if !allowed {
                    return Ok(None);
                }
            }
            let deadline = Instant::now() + Duration::from_millis(settings.repair_timeout);
            Ok(Some(PreparedRepair {
                context,
                settings,
                deadline,
            }))
        }
    }
    pub fn repair(&self, prepared: PreparedRepair) -> Operation<()> {
        self.operation(|reply| Command::Repair(prepared, reply))
    }
    pub fn id(&self) -> &str {
        &self.id
    }
    pub fn nodes(&self) -> &[String] {
        &self.nodes
    }
    pub fn is_open(&self) -> bool {
        self.view.borrow().open
    }
    pub fn is_stopped(&self) -> bool {
        self.view.borrow().stopped
    }
    pub fn status(&self) -> Status {
        self.view.borrow().status.clone()
    }
    pub fn wait_stopped(&self) -> impl Future<Output = Error> + use<> {
        let view = self.view.clone();
        let notify = view.borrow().notify.clone();
        async move {
            loop {
                let notified = notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if let Some(error) = view.borrow().error.clone() {
                    return error;
                }
                notified.await;
            }
        }
    }
    pub fn receiver(&self) -> mpsc::Sender<GateMessage> {
        self.incoming.clone()
    }
    pub fn on_receive(&self, frame: Bytes, from: Option<&str>) -> Result<()> {
        self.incoming
            .try_send((frame, from.map(str::to_owned)))
            .map_err(|_| Error::new(Code::SendError, "Gate input queue is full or stopped"))
    }
    fn operation<T>(&self, make: impl FnOnce(Reply<T>) -> Command) -> Operation<T> {
        let (tx, rx) = oneshot::channel();
        if self.commands.try_send(make(tx)).is_err() {
            return Operation::failed(Error::new(
                Code::SendError,
                "Gate API queue is full or stopped",
            ));
        }
        Operation(rx)
    }
    pub fn open(&self) -> Operation<()> {
        self.operation(Command::Open)
    }
    pub fn close(&self) -> Operation<()> {
        let (tx, rx) = oneshot::channel();
        if self.commands.try_send(Command::Close(tx)).is_err() {
            return Operation::failed(Error::new(
                Code::SendError,
                "Gate API queue is full or stopped",
            ));
        }
        self.request_stop();
        Operation(rx)
    }
    pub fn drain_cmd(&self) -> Operation<()> {
        self.operation(Command::Drain)
    }
    pub(crate) fn clear_first_ever(&self) {
        self.view.borrow_mut().first_ever = false;
    }
    pub fn stop(&self) -> Result<()> {
        if self.is_stopped() {
            return Ok(());
        }
        self.commands
            .try_send(Command::Stop)
            .map_err(|_| closed())?;
        self.request_stop();
        Ok(())
    }
    fn request_stop(&self) {
        // Admission disables work immediately; owner cleanup remains queued.
        let mut view = self.view.borrow_mut();
        view.open = false;
        view.stopped = true;
        view.error.get_or_insert_with(closed);
        view.notify.notify_waiters();
    }
    pub fn append_batch(&self, items: Vec<Bytes>) -> Operation<CommandResult> {
        if items.is_empty() {
            return Operation::failed(Error::new(
                Code::ArgumentIllegal,
                "data must be non-empty array of buffers",
            ));
        }
        let max_bytes = match wire::max_frame_bytes() {
            Ok(limit) => limit,
            Err(error) => return Operation::failed(error),
        };
        if protocol::command_bytes(&items, &self.nodes) > max_bytes {
            return Operation::failed(Error::new(
                Code::ArgumentIllegal,
                "command items are illegal",
            ));
        }
        let admitted = Instant::now();
        self.operation(|reply| Command::Append(items, admitted, reply))
    }
    pub fn append(&self, item: Bytes) -> impl Future<Output = Result<(i64, Value)>> + use<> {
        let operation = self.append_batch(vec![item]);
        async move {
            let result = operation.await?;
            match result.results.into_iter().next() {
                Some(Outcome::Fulfilled(value)) => Ok((result.cmd_seq, value)),
                Some(Outcome::Rejected(error)) => Err(error),
                None => Err(Error::new(
                    Code::MonsterIllegal,
                    "command result is missing",
                )),
            }
        }
    }
    pub fn await_leader(&self, commit: bool) -> Operation<()> {
        self.operation(|reply| Command::Leader(commit, reply))
    }
    pub fn await_event(
        &self,
        kind: EventKind,
        matches: impl FnMut(&GateEvent) -> Result<bool> + 'static,
    ) -> Operation<GateEvent> {
        if kind == EventKind::Close {
            return self.operation(|reply| Command::Wait(kind, Box::new(matches), reply));
        }
        if self.commands.is_closed() || !self.view.borrow().open {
            let error = self.view.borrow().error.clone().unwrap_or_else(closed);
            return Operation::failed(error);
        }
        let (tx, rx) = oneshot::channel();
        let mut waiters = self.waiters.borrow_mut();
        waiters.retain(|wait| !wait.reply.is_closed());
        if waiters.len() >= self.max_waiters {
            return Operation::failed(Error::new(
                Code::SendError,
                "Gate waiter capacity is exhausted",
            ));
        }
        waiters.push(EventWait {
            kind,
            condition: Box::new(matches),
            reply: tx,
        });
        Operation(rx)
    }
    pub fn on(
        &self,
        kind: EventKind,
        listener: impl FnMut(&GateEvent) + 'static,
    ) -> Result<ListenerId> {
        if self.commands.is_closed() {
            return Err(closed());
        }
        Ok(self.listeners.add((kind, Box::new(listener))))
    }
    pub fn on_warn(&self, listener: impl FnMut(&Error) + 'static) -> ListenerId {
        self.warnings.add(Box::new(listener))
    }
    pub fn on_error(&self, listener: impl FnMut(&Error) + 'static) -> ListenerId {
        self.errors.add(Box::new(listener))
    }
    pub fn off(&self, id: ListenerId) -> bool {
        self.listeners.remove(id) || self.warnings.remove(id) || self.errors.remove(id)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Idle,
    Hello,
    Open(usize),
    Capture(usize),
    Adopt,
    Reconcile,
    Ready,
    Starting,
    Running,
    Stopped,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Component {
    ProcA,
    ProcB,
    ProcC,
    Apply,
}
impl Component {
    fn from_name(name: &str) -> Option<Self> {
        match name {
            "procA" => Some(Self::ProcA),
            "procB" => Some(Self::ProcB),
            "procC" => Some(Self::ProcC),
            "apply" => Some(Self::Apply),
            _ => None,
        }
    }
    fn as_str(self) -> &'static str {
        match self {
            Self::ProcA => "procA",
            Self::ProcB => "procB",
            Self::ProcC => "procC",
            Self::Apply => "apply",
        }
    }
    fn is_proc(self) -> bool {
        !matches!(self, Self::Apply)
    }
}

#[derive(Clone)]
enum Purpose {
    Hello,
    Startup(bool),
    Input(i64),
    Apply(Execute),
    ApplyCommit(ApplyTx),
    ApplyRollback(ApplyTx),
    RepairApply(RepairApplyRequest),
    RepairPrepare,
    Close,
}
struct Pending {
    purpose: Purpose,
    deadline: Instant,
}
struct StoppedRequest {
    purpose: Purpose,
    was_open: bool,
}
struct Flight {
    input: OrderedInput,
    outputs: [Option<Vec<Bytes>>; 3],
}
struct Client {
    items: usize,
    reply: Option<Reply<CommandResult>>,
    drain: bool,
    deadline: Option<Instant>,
}
struct EventWait {
    kind: EventKind,
    condition: Condition,
    reply: Reply<GateEvent>,
}

pub struct GateRunner {
    id: String,
    nodes: Vec<String>,
    send: SendFrame,
    local_send: SendFrame,
    options: GateOptions,
    view: Rc<RefCell<View>>,
    commands: mpsc::Receiver<Command>,
    incoming: mpsc::Receiver<GateMessage>,
    warnings: Listeners<ErrorListener>,
    errors: Listeners<ErrorListener>,
    seed: [u8; 16],
    append_timeout: Duration,
    stage: Stage,
    hello_done: BTreeSet<String>,
    hello_settings: BTreeMap<String, (u64, Option<RepairSettings>)>,
    repair_outgoing: mpsc::Sender<Outgoing>,
    repair_outgoing_rx: mpsc::Receiver<Outgoing>,
    repair_target: Option<RepairTarget>,
    repair_work: Option<LocalBoxFuture<'static, Result<RepairSession>>>,
    repair_reply: Option<Reply<()>>,
    repair_session: Option<RepairSession>,
    repair_installed: Option<RepairInstalled>,
    db1_prepare: BTreeMap<u64, (RepairIdentity, BTreeSet<Component>)>,
    phase_wait: BTreeSet<String>,
    captures: Vec<Capture>,
    reconciled: Vec<Digest>,
    requests: BTreeMap<(Component, u64), Pending>,
    stopped_requests: BTreeMap<(Component, u64), StoppedRequest>,
    queue: VecDeque<Input>,
    current: Option<Flight>,
    clients: BTreeMap<u64, Client>,
    next_cid: u64,
    next_client_id: u64,
    tick_count: i64,
    timems: u64,
    clock_start: Option<Instant>,
    tick_queued: bool,
    next_tick: Option<Instant>,
    open_waiters: Vec<Reply<()>>,
    close_waiters: Vec<Reply<()>>,
    close_result: Option<Result<()>>,
    close_error: Option<Error>,
    closing: bool,
    drain_result: Option<Result<()>>,
    drain_waiters: Vec<Reply<()>>,
    draining: bool,
    drain_ready: bool,
    shutdown_error: Option<Error>,
    listeners: Listeners<(EventKind, Listener)>,
    waiters: Rc<RefCell<Vec<EventWait>>>,
    leader_waiters: Vec<(bool, Reply<()>)>,
    max_inbox: usize,
    max_waiters: usize,
}
impl GateRunner {
    pub async fn run(mut self) {
        loop {
            self.observe_stop();
            let deadline = self
                .requests
                .values()
                .map(|p| p.deadline)
                .chain(self.clients.values().filter_map(|client| client.deadline))
                .chain(self.repair_target.as_ref().map(RepairTarget::deadline))
                .chain(
                    self.repair_installed
                        .as_ref()
                        .and_then(|installed| installed.deadline),
                )
                .chain(self.next_tick)
                .min()
                .unwrap_or_else(|| Instant::now() + Duration::from_secs(86400));
            let result = tokio::select! {
                message=self.incoming.recv(), if !self.incoming.is_closed()=>match message {Some(m)=>guarded(||self.receive(m)),None=>Ok(())},
                command=self.commands.recv()=>match command {Some(c)=>guarded(||self.command(c)),None=>{self.stop_with(closed());break;}},
                _=tokio::time::sleep_until(deadline)=>guarded(||self.on_time()),
                outgoing=self.repair_outgoing_rx.recv()=>match outgoing {Some(outgoing)=>self.send_repair(outgoing),None=>Ok(())},
                result=async {match self.repair_work.as_mut(){Some(work)=>work.await,None=>std::future::pending().await}}=>{self.finish_repair(result);Ok(())},
            };
            if let Err(error) = result {
                self.fatal(error);
            }
            self.observe_stop();
            if let Err(error) = guarded(|| self.pump()) {
                self.fatal(error);
            }
        }
    }
    fn send_repair(&mut self, outgoing: Outgoing) -> Result<()> {
        if let Err(error) = guarded(|| (self.send)(&outgoing.to, outgoing.frame)) {
            if let Some(target) = &self.repair_target {
                target.send_failed(outgoing.cid, error);
            } else if let Some(installed) = self.repair_installed.as_mut() {
                installed.send_failed(outgoing.cid);
            }
        }
        Ok(())
    }
    fn finish_repair(&mut self, result: Result<RepairSession>) {
        self.repair_work = None;
        if let Some(target) = self.repair_target.take() {
            target.close(result.as_ref().err().cloned().unwrap_or_else(closed));
        }
        if let Ok(session) = &result {
            self.repair_session = Some(session.clone());
            self.view.borrow_mut().repair_reason = None;
        }
        if let Some(reply) = self.repair_reply.take() {
            let _ = reply.send(result.map(|_| ()));
        }
    }
    fn error(&self) -> Error {
        self.shutdown_error.clone().unwrap_or_else(closed)
    }
    fn stopped(&self) -> bool {
        self.view.borrow().stopped
    }
    fn observe_stop(&mut self) {
        if self.stopped() && self.stage != Stage::Stopped {
            self.stop_with(closed());
        }
    }
    fn stop_with(&mut self, error: Error) {
        if self.stage == Stage::Stopped {
            return;
        }
        let was_open = self.stage == Stage::Running;
        let error = self.view.borrow().error.clone().unwrap_or(error);
        self.shutdown_error = Some(error.clone());
        self.stage = Stage::Stopped;
        self.next_tick = None;
        if let Some(target) = self.repair_target.take()
            && let Some(outgoing) = target.cancel(error.clone())
        {
            let _ = self.send_repair(outgoing);
        }
        self.repair_work = None;
        if let Some(reply) = self.repair_reply.take() {
            let _ = reply.send(Err(error.clone()));
        }
        self.repair_installed = None;
        self.db1_prepare.clear();
        let no_repair = self.view.borrow().repair_reason.is_none();
        for (key, pending) in std::mem::take(&mut self.requests) {
            if no_repair && !matches!(pending.purpose, Purpose::Close) {
                self.stopped_requests.insert(
                    key,
                    StoppedRequest {
                        purpose: pending.purpose,
                        was_open,
                    },
                );
            }
        }
        {
            let mut v = self.view.borrow_mut();
            v.open = false;
            v.stopped = true;
            v.error = Some(error.clone());
            v.pending_corrupt_check =
                v.repair_reason.is_none() && !self.stopped_requests.is_empty();
            v.notify.notify_waiters();
        }
        self.queue.clear();
        self.current = None;
        for (_, client) in std::mem::take(&mut self.clients) {
            if let Some(reply) = client.reply {
                let _ = reply.send(Err(error.clone()));
            }
        }
        settle(&mut self.open_waiters, Err(error.clone()));
        if self.draining {
            self.drain_result = Some(Err(error.clone()));
        }
        settle(&mut self.drain_waiters, Err(error.clone()));
        for (_, reply) in self.leader_waiters.drain(..) {
            let _ = reply.send(Err(error.clone()));
        }
        let waits = std::mem::take(&mut *self.waiters.borrow_mut());
        let mut close_waits = Vec::new();
        for wait in waits {
            if wait.kind == EventKind::Close {
                close_waits.push(wait);
            } else {
                let _ = wait.reply.send(Err(error.clone()));
            }
        }
        self.waiters.borrow_mut().extend(close_waits);
    }
    fn fatal(&mut self, error: Error) {
        if self.stopped() {
            self.observe_stop();
            return;
        }
        if matches!(
            error.code,
            Some(
                Code::RepairOutside
                    | Code::RepairNoQuorum
                    | Code::RepairNoRepl
                    | Code::RepairCorrupt
            )
        ) {
            self.view.borrow_mut().repair_reason = Some(error.clone());
        }
        self.stop_with(error.clone());
        emit_error(&self.errors, &error);
    }
    fn warning(&mut self, error: Error) -> Result<()> {
        let listeners = self.warnings.clone();
        let failure = emit_warn(&listeners, &error, |failure| {
            self.observe_stop();
            if self.stopped() {
                emit_error(&self.errors, &failure);
            } else {
                self.fatal(failure);
            }
        });
        self.observe_stop();
        failure.map_or(Ok(()), Err)
    }
    fn command(&mut self, command: Command) -> Result<()> {
        match command {
            Command::Repair(prepared, reply) => {
                if self.stage != Stage::Idle
                    || self.stopped()
                    || self.repair_work.is_some()
                    || self.repair_session.is_some()
                    || prepared.context.id != self.id
                {
                    let _ = reply.send(Err(Error::new(
                        Code::MonsterIllegal,
                        "repair requires a fresh Gate for the same node",
                    )));
                    return Ok(());
                }
                {
                    let mut view = self.view.borrow_mut();
                    view.repair_settings = Some(prepared.settings.clone());
                    view.repair_reason = Some(prepared.context.reason.clone());
                }
                let target = RepairTarget::new(
                    self.id.clone(),
                    self.nodes.clone(),
                    prepared,
                    self.repair_outgoing.clone(),
                )?;
                let work = target.clone();
                self.repair_work = Some(Box::pin(async move { work.run().await }));
                self.repair_target = Some(target);
                self.repair_reply = Some(reply);
            }
            Command::Open(reply) => {
                if self.stopped() {
                    let _ = reply.send(Err(self.error()));
                    return Ok(());
                }
                if self.repair_work.is_some() {
                    let _ = reply.send(Err(Error::new(
                        Code::MonsterIllegal,
                        "repair is still active",
                    )));
                    return Ok(());
                }
                if self.stage == Stage::Running {
                    let _ = reply.send(Ok(()));
                    return Ok(());
                }
                self.open_waiters.retain(|waiter| !waiter.is_closed());
                if self.open_waiters.len() >= self.max_waiters {
                    let _ = reply.send(Err(Error::new(
                        Code::SendError,
                        "Gate waiter capacity is exhausted",
                    )));
                    return Ok(());
                }
                self.open_waiters.push(reply);
                if self.stage != Stage::Idle {
                    return Ok(());
                }
                loop {
                    getrandom::fill(&mut self.seed)
                        .map_err(|e| Error::new(Code::FsError, e.to_string()))?;
                    if self.seed != [0; 16] {
                        break;
                    }
                }
                self.stage = Stage::Hello;
                for to in COMPONENTS {
                    self.hello(to)?;
                }
            }
            Command::Stop => self.stop_with(closed()),
            Command::Close(reply) => {
                self.close_waiters.retain(|waiter| !waiter.is_closed());
                if self.close_waiters.len() >= self.max_waiters {
                    let _ = reply.send(Err(Error::new(
                        Code::SendError,
                        "Gate waiter capacity is exhausted",
                    )));
                    return Ok(());
                }
                self.close_waiters.push(reply);
                self.begin_close()?;
            }
            Command::Drain(reply) => {
                if self.draining {
                    if let Some(result) = self.drain_result.clone() {
                        let _ = reply.send(result);
                    } else {
                        self.drain_waiters.retain(|waiter| !waiter.is_closed());
                        if self.drain_waiters.len() >= self.max_waiters {
                            let _ = reply.send(Err(Error::new(
                                Code::SendError,
                                "Gate waiter capacity is exhausted",
                            )));
                            return Ok(());
                        }
                        self.drain_waiters.push(reply);
                    }
                    return Ok(());
                }
                if !self.view.borrow().open {
                    let _ = reply.send(Err(self.error()));
                    return Ok(());
                }
                if self.queue.len() >= self.max_inbox || self.clients.len() >= self.max_inbox {
                    let _ = reply.send(Err(Error::new(
                        Code::SendError,
                        "Gate command capacity is exhausted",
                    )));
                    return Ok(());
                }
                self.draining = true;
                self.drain_waiters.push(reply);
                let client_id = self.next_client_id();
                self.clients.insert(
                    client_id,
                    Client {
                        items: 0,
                        reply: None,
                        drain: true,
                        deadline: None,
                    },
                );
                self.enqueue(Input::Drain { client_id })?;
            }
            Command::Append(items, admitted, reply) => {
                if !self.view.borrow().open {
                    let _ = reply.send(Err(self.error()));
                    return Ok(());
                }
                if self.draining {
                    let _ = reply.send(Err(Error::new(Code::Draining, "node draining")));
                    return Ok(());
                }
                if self.queue.len() >= self.max_inbox || self.clients.len() >= self.max_inbox {
                    let _ = reply.send(Err(Error::new(
                        Code::SendError,
                        "Gate command capacity is exhausted",
                    )));
                    return Ok(());
                }
                let client_id = self.next_client_id();
                if self.clients.contains_key(&client_id) {
                    let _ =
                        reply.send(Err(Error::new(Code::MonsterIllegal, "duplicate client id")));
                    return Ok(());
                }
                self.clients.insert(
                    client_id,
                    Client {
                        items: items.len(),
                        reply: Some(reply),
                        drain: false,
                        deadline: Some(admitted + self.append_timeout),
                    },
                );
                self.enqueue(Input::Append { client_id, items })?;
            }
            Command::Wait(kind, condition, reply) => {
                if kind != EventKind::Close && !self.view.borrow().open {
                    let _ = reply.send(Err(self.error()));
                    return Ok(());
                }
                self.waiters
                    .borrow_mut()
                    .retain(|wait| !wait.reply.is_closed());
                if self.waiters.borrow().len() >= self.max_waiters {
                    let _ = reply.send(Err(Error::new(
                        Code::SendError,
                        "Gate waiter capacity is exhausted",
                    )));
                    return Ok(());
                }
                let wait = EventWait {
                    kind,
                    condition,
                    reply,
                };
                if kind == EventKind::Close && self.view.borrow().closed {
                    // This registration observes the completed close; it is not
                    // another close event for earlier unsatisfied predicates.
                    if let Some(wait) = self.resolve_waiter(wait, &GateEvent::Close) {
                        self.waiters.borrow_mut().push(wait);
                    }
                } else if kind == EventKind::Close && matches!(self.close_result, Some(Err(_))) {
                    let _ = wait.reply.send(
                        self.close_result
                            .clone()
                            .unwrap()
                            .map(|()| GateEvent::Close),
                    );
                } else {
                    self.waiters.borrow_mut().push(wait);
                }
            }
            Command::Leader(commit, reply) => {
                if !self.view.borrow().open {
                    let _ = reply.send(Err(self.error()));
                } else if leader_ready(&self.view.borrow().status, commit) {
                    let _ = reply.send(Ok(()));
                } else {
                    self.leader_waiters
                        .retain(|(_, waiter)| !waiter.is_closed());
                    if self.leader_waiters.len() >= self.max_waiters {
                        let _ = reply.send(Err(Error::new(
                            Code::SendError,
                            "Gate waiter capacity is exhausted",
                        )));
                        return Ok(());
                    }
                    self.leader_waiters.push((commit, reply));
                }
            }
        }
        Ok(())
    }
    fn evict_droppable(&mut self) -> bool {
        if let Some(index) = self
            .queue
            .iter()
            .position(|entry| matches!(entry, Input::ClusterMessage { .. }))
        {
            self.queue.remove(index);
            return true;
        }
        if let Some(index) = self
            .queue
            .iter()
            .position(|entry| matches!(entry, Input::Tick))
        {
            self.queue.remove(index);
            self.tick_queued = false;
            return true;
        }
        false
    }
    fn enqueue(&mut self, input: Input) -> Result<()> {
        if self.queue.len() >= self.max_inbox {
            if matches!(input, Input::ClusterMessage { .. }) {
                return Ok(());
            }
            if matches!(input, Input::Tick) {
                self.tick_queued = false;
                return Ok(());
            }
            if !self.evict_droppable() {
                return Err(Error::new(
                    Code::SendError,
                    "Gate ordered input capacity is exhausted",
                ));
            }
        }
        self.queue.push_back(input);
        Ok(())
    }
    fn next_local_cid(&mut self) -> u64 {
        let cid = self.next_cid;
        self.next_cid = if cid == u64::MAX { 1 } else { cid + 2 };
        cid
    }
    fn next_client_id(&mut self) -> u64 {
        let id = self.next_client_id;
        self.next_client_id = if id == u64::MAX { 1 } else { id + 1 };
        id
    }
    fn request(&mut self, to: Component, cid: u64, purpose: Purpose, frame: Bytes) -> Result<()> {
        if self.stopped() && !matches!(purpose, Purpose::Close) {
            return Err(self.error());
        }
        let key = (to, cid);
        if self.requests.contains_key(&key) {
            return Err(Error::new(
                Code::MonsterIllegal,
                "duplicate local request cid",
            ));
        }
        let timeout = match purpose {
            Purpose::Apply(_) => self
                .options
                .apply_timeout
                .expect("startup resolves Apply timeout"),
            Purpose::Startup(true) => self
                .options
                .startup_timeout
                .expect("startup resolves startup timeout"),
            Purpose::Close => self
                .options
                .startup_timeout
                .unwrap_or(self.options.local_timeout),
            _ => self.options.local_timeout,
        };
        let is_close = matches!(purpose, Purpose::Close);
        self.requests.insert(
            key,
            Pending {
                purpose,
                deadline: Instant::now() + timeout,
            },
        );
        if let Err(error) = guarded(|| (self.local_send)(to.as_str(), frame)) {
            self.requests.remove(&key);
            return Err(error.with_code(Code::SendError).context("localSend "));
        }
        if !is_close {
            self.view.borrow_mut().pending_corrupt_check = true;
        }
        Ok(())
    }
    fn hello(&mut self, to: &str) -> Result<()> {
        let component = Component::from_name(to)
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "local target is illegal"))?;
        let cid = self.next_local_cid();
        let frame = wire::encode_frame(&StartupRequest::Hello {
            cid,
            seed: self.seed,
        })?;
        self.request(component, cid, Purpose::Hello, frame)
    }
    fn startup(&mut self, stage: Stage, targets: &[&str]) -> Result<()> {
        self.stage = stage;
        self.phase_wait = targets.iter().map(|s| (*s).to_owned()).collect();
        for to in targets {
            let component = Component::from_name(to)
                .ok_or_else(|| Error::new(Code::MonsterIllegal, "local target is illegal"))?;
            let cid = self.next_local_cid();
            let message = match stage {
                Stage::Open(_) => StartupRequest::Open {
                    cid,
                    first_ever: Some(self.view.borrow().first_ever),
                },
                Stage::Capture(_) => StartupRequest::Capture { cid },
                Stage::Adopt => StartupRequest::Adopt { cid },
                Stage::Reconcile => StartupRequest::Reconcile { cid },
                Stage::Ready => StartupRequest::Ready { cid },
                _ => return Err(Error::new(Code::MonsterIllegal, "startup stage is illegal")),
            };
            let long_timeout = matches!(
                stage,
                Stage::Open(_) | Stage::Capture(_) | Stage::Adopt | Stage::Reconcile
            );
            self.request(
                component,
                cid,
                Purpose::Startup(long_timeout),
                wire::encode_frame(&message)?,
            )?;
        }
        Ok(())
    }
    fn startup_reply(
        &mut self,
        from: &str,
        selection: Option<Capture>,
        state: Option<Digest>,
        page_count: Option<u32>,
        frame: Bytes,
    ) -> Result<()> {
        if matches!(self.stage, Stage::Capture(_)) {
            self.captures
                .push(selection.ok_or_else(|| {
                    Error::new(Code::RpcIllegal, "capture ACK missing selection")
                })?);
        }
        if self.stage == Stage::Reconcile {
            self.reconciled.push(
                state.ok_or_else(|| Error::new(Code::RpcIllegal, "reconcile ACK missing state"))?,
            );
        }
        self.phase_wait.remove(from);
        if !self.phase_wait.is_empty() {
            return Ok(());
        }
        match self.stage {
            Stage::Open(index) if index + 1 < COMPONENTS.len() => {
                self.startup(Stage::Open(index + 1), &[COMPONENTS[index + 1]])
            }
            // New readers can contend while SQLite recovers the shared WAL index.
            Stage::Open(_) => self.startup(Stage::Capture(0), &PROCS[..1]),
            Stage::Capture(index) if index + 1 < PROCS.len() => {
                self.startup(Stage::Capture(index + 1), &[PROCS[index + 1]])
            }
            Stage::Capture(_) => {
                if self.captures.len() != 3 || !self.captures.iter().all(|c| c == &self.captures[0])
                {
                    return Err(Error::new(
                        Code::LocalDisagree,
                        "startup selections disagree",
                    ));
                }
                self.startup(Stage::Adopt, &PROCS)
            }
            Stage::Adopt => self.startup(Stage::Reconcile, &PROCS),
            Stage::Reconcile => {
                if !self
                    .reconciled
                    .iter()
                    .all(|state| state == &self.reconciled[0])
                {
                    return Err(Error::new(
                        Code::LocalDisagree,
                        "reconciled DB1 pages disagree",
                    ));
                }
                self.startup(Stage::Ready, &["apply"])
            }
            Stage::Ready => {
                page_count
                    .filter(|count| (1..=0xffff_fffe).contains(count))
                    .ok_or_else(|| {
                        Error::new(Code::RpcIllegal, "Apply ready pageCount is illegal")
                    })?;
                if self.queue.len() >= self.max_inbox && !self.evict_droppable() {
                    return Err(Error::new(
                        Code::SendError,
                        "Gate ordered input capacity is exhausted",
                    ));
                }
                self.stage = Stage::Starting;
                self.view.borrow_mut().open = true;
                self.queue.push_front(Input::Start { frame });
                Ok(())
            }
            _ => Err(Error::new(
                Code::MonsterIllegal,
                "unexpected startup completion",
            )),
        }
    }
    fn begin_close(&mut self) -> Result<()> {
        if let Some(result) = self.close_result.clone() {
            settle(&mut self.close_waiters, result);
            return Ok(());
        }
        if self.closing {
            return Ok(());
        }
        self.closing = true;
        self.stopped_requests.clear();
        {
            let mut v = self.view.borrow_mut();
            v.pending_corrupt_check = false;
            v.notify.notify_waiters();
        }
        // Stop before creating close requests; fatal stop itself never creates them.
        let drain_waiters = std::mem::take(&mut self.drain_waiters);
        self.stop_with(closed());
        self.drain_waiters = drain_waiters;
        if self.drain_ready || !self.drain_waiters.is_empty() {
            self.drain_result = None;
        }
        let owners: Vec<_> = self.hello_done.iter().cloned().collect();
        for to in owners {
            let component = Component::from_name(&to)
                .ok_or_else(|| Error::new(Code::MonsterIllegal, "local target is illegal"))?;
            let cid = self.next_local_cid();
            let frame = wire::encode_frame(&StartupRequest::Close { cid })?;
            if let Err(error) = self.request(component, cid, Purpose::Close, frame) {
                self.close_error.get_or_insert(error);
            }
        }
        self.finish_close();
        Ok(())
    }
    fn finish_close(&mut self) {
        if self
            .requests
            .values()
            .any(|r| matches!(r.purpose, Purpose::Close))
        {
            return;
        }
        let result = self
            .close_result
            .get_or_insert_with(|| self.close_error.clone().map_or(Ok(()), Err))
            .clone();
        if self.draining {
            self.drain_result = Some(result.clone());
        }
        if result.is_ok() && !self.view.borrow().closed {
            self.view.borrow_mut().closed = true;
            let _ = self.emit(GateEvent::Close);
        }
        if let Err(error) = &result {
            self.fail_close_waits(error.clone());
        }
        settle(&mut self.close_waiters, result.clone());
        settle(&mut self.drain_waiters, result);
    }
    fn fail_close_waits(&mut self, error: Error) {
        let waits = std::mem::take(&mut *self.waiters.borrow_mut());
        let mut kept = Vec::new();
        for wait in waits {
            if wait.kind == EventKind::Close {
                let _ = wait.reply.send(Err(error.clone()));
            } else {
                kept.push(wait);
            }
        }
        self.waiters.borrow_mut().extend(kept);
    }
    fn on_time(&mut self) -> Result<()> {
        let now = Instant::now();
        if let Some(target) = &self.repair_target
            && target.deadline() <= now
        {
            target.close(Error::new(
                Code::RepairTimeout,
                "online repair deadline expired",
            ));
        }
        if let Some(installed) = self.repair_installed.as_mut()
            && let Some(outgoing) = installed.on_time()?
        {
            self.send_repair(outgoing)?;
        }
        let expired_clients: Vec<_> = self
            .clients
            .iter()
            .filter(|(_, client)| client.deadline.is_some_and(|deadline| deadline <= now))
            .map(|(id, _)| *id)
            .collect();
        for id in expired_clients {
            if let Some(client) = self.clients.remove(&id)
                && let Some(reply) = client.reply
            {
                let _ = reply.send(Err(Error::new(Code::AppendTimeout, "append timeout")));
            }
        }
        let expired: Vec<_> = self
            .requests
            .iter()
            .filter(|(_, p)| p.deadline <= now)
            .map(|(k, _)| *k)
            .collect();
        for key in expired {
            let Some(request) = self.requests.remove(&key) else {
                continue;
            };
            let error = Error::new(
                if matches!(request.purpose, Purpose::Apply(_)) {
                    Code::ApplyTimeout
                } else {
                    Code::LocalTimeout
                },
                format!("{} request timeout", key.0.as_str()),
            );
            match request.purpose {
                Purpose::Hello if !self.stopped() => self.hello(key.0.as_str())?,
                Purpose::Close => {
                    self.close_error.get_or_insert(error);
                    self.finish_close();
                }
                _ => return Err(error),
            }
        }
        if self.next_tick.is_some_and(|deadline| deadline <= now) && !self.stopped() {
            if !self.tick_queued && self.queue.len() < self.max_inbox {
                self.enqueue(Input::Tick)?;
                self.tick_queued = true;
            }
            self.next_tick = Some(now + self.options.tick_interval);
        }
        Ok(())
    }
    fn next_timems(&mut self) -> Result<u64> {
        self.next_timems_at(Instant::now())
    }
    fn next_timems_at(&mut self, now_instant: Instant) -> Result<u64> {
        let clock_start = match self.clock_start {
            Some(start) => start,
            None => {
                if self.tick_count != 1 {
                    return Err(Error::new(
                        Code::MonsterIllegal,
                        "Gate monotonic clock start is missing",
                    ));
                }
                self.clock_start = Some(now_instant);
                now_instant
            }
        };
        let elapsed = now_instant
            .checked_duration_since(clock_start)
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "Gate monotonic clock regressed"))?;
        let now = u64::try_from(elapsed.as_millis())
            .ok()
            .filter(|n| *n <= i64::MAX as u64)
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "clock exhausted"))?;
        if now < self.timems {
            return Err(Error::new(
                Code::MonsterIllegal,
                "Gate monotonic clock regressed",
            ));
        }
        let append_ms = u64::try_from(self.append_timeout.as_millis()).unwrap_or(u64::MAX);
        let local_ms = u64::try_from(self.options.local_timeout.as_millis()).unwrap_or(u64::MAX);
        let max_step = append_ms.saturating_mul(10).max(local_ms.saturating_mul(2));
        if self.tick_count > 1 && now - self.timems > max_step {
            return Err(Error::new(
                Code::MonsterIllegal,
                "Gate clock step exceeded bound",
            ));
        }
        self.timems = now;
        Ok(now)
    }
    fn pump(&mut self) -> Result<()> {
        if self.stopped() || !self.view.borrow().open || self.current.is_some() {
            return Ok(());
        }
        let Some(input) = self.queue.pop_front() else {
            return Ok(());
        };
        if matches!(input, Input::Tick) {
            self.tick_queued = false;
        }
        self.tick_count = self
            .tick_count
            .checked_add(1)
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "tick count exhausted"))?;
        let timems = self.next_timems()?;
        let input = OrderedInput {
            cid: self.next_local_cid(),
            tick_count: self.tick_count,
            timems,
            input,
        };
        let frame = wire::encode_frame(&input)?;
        self.current = Some(Flight {
            input: input.clone(),
            outputs: [None, None, None],
        });
        for to in [Component::ProcA, Component::ProcB, Component::ProcC] {
            self.request(
                to,
                input.cid,
                Purpose::Input(input.tick_count),
                frame.clone(),
            )?;
        }
        Ok(())
    }
    fn receive(&mut self, (frame, from): GateMessage) -> Result<()> {
        if let Some(role) = from {
            return self.receive_local(frame, role);
        }
        if let Some(target) = &self.repair_target {
            return match target.receive(&frame) {
                Ok(()) => Ok(()),
                Err(error) => self.warning(error),
            };
        }
        if let Some(installed) = &mut self.repair_installed
            && installed.receive(&frame)
        {
            return Ok(());
        }
        if self.stopped() || self.stage == Stage::Idle {
            return Ok(());
        }
        if let Err(error) = wire::verify_frame(&frame) {
            return self.warning(error.context("cluster frame: "));
        }
        if self.queue.len() < self.max_inbox {
            self.enqueue(Input::ClusterMessage { frame })?;
        }
        Ok(())
    }
    fn capture_late_repair(&mut self, frame: &[u8], component: Component) -> Result<()> {
        let payload = wire::verify_frame(frame)?;
        let envelope: local::LocalEnvelope<'_> = wire::decode_payload(payload)?;
        if envelope.kind != Some("err") {
            return Ok(());
        }
        let Some(cid) = envelope.cid.filter(|cid| *cid >= 1) else {
            return Ok(());
        };
        let key = (component, cid);
        let Some(stopped) = self.stopped_requests.get(&key) else {
            return Ok(());
        };
        let error = match &stopped.purpose {
            Purpose::Apply(request) => {
                let local::ApplyHeader::Err { tick_count, error } = wire::decode_payload(payload)?
                else {
                    return Ok(());
                };
                if tick_count != Some(request.tick_count) {
                    return Ok(());
                }
                error
            }
            Purpose::ApplyCommit(request) | Purpose::ApplyRollback(request) => {
                let local::ApplyHeader::Err { tick_count, error } = wire::decode_payload(payload)?
                else {
                    return Ok(());
                };
                if tick_count != Some(request.tick_count) {
                    return Ok(());
                }
                error
            }
            _ => {
                let LocalReply::Err { error, .. } = wire::decode_payload(payload)? else {
                    return Ok(());
                };
                error
            }
        };
        if error.code != Some(Code::RepairCorrupt) {
            return Ok(());
        }
        let was_open = stopped.was_open;
        self.stopped_requests.remove(&key);
        let mut view = self.view.borrow_mut();
        if view.repair_reason.is_none() {
            view.repair_reason = Some(error);
            if was_open && component.is_proc() {
                view.local_repair_candidate = true;
            }
            view.pending_corrupt_check = false;
            view.notify.notify_waiters();
        }
        Ok(())
    }
    fn receive_local(&mut self, frame: Bytes, from: String) -> Result<()> {
        if self.stopped() && self.stage != Stage::Stopped {
            self.observe_stop();
        }
        let Some(component) = Component::from_name(&from) else {
            return self.warning(Error::new(
                Code::RpcIllegal,
                "local reply has invalid sender",
            ));
        };
        let can_capture_late_repair = self.stopped()
            && self.view.borrow().repair_reason.is_none()
            && !self.stopped_requests.is_empty();
        if (self.stage == Stage::Idle && !self.stopped())
            || (self.stopped() && self.requests.is_empty() && !can_capture_late_repair)
        {
            return Ok(());
        }
        if can_capture_late_repair && self.requests.is_empty() {
            let _ = self.capture_late_repair(&frame, component);
            return Ok(());
        }
        let payload = wire::verify_frame(&frame)?;
        let envelope: local::LocalEnvelope<'_> = wire::decode_payload(payload)?;
        let kind = envelope
            .kind
            .ok_or_else(|| Error::new(Code::RpcIllegal, "message type is illegal"))?;
        if kind == "repair_db1_prepare_result" {
            if self.stopped() {
                return Ok(());
            }
            let reply: RepairIdentity =
                wire::decode_payload(payload).map_err(|error| error.with_code(Code::RpcIllegal))?;
            reply.session.validate(true)?;
            if reply.cid < 1 || !component.is_proc() {
                return Err(Error::new(
                    Code::RpcIllegal,
                    "DB1 preparation result is illegal",
                ));
            }
            if let Some((original, ready)) = self.db1_prepare.get_mut(&reply.cid) {
                if !reply.session.same_session(&original.session) {
                    return Err(Error::new(
                        Code::LocalDisagree,
                        "DB1 preparation session disagrees",
                    ));
                }
                ready.insert(component);
                if ready.len() == 3 {
                    let reply = original.clone();
                    self.db1_prepare.remove(&reply.cid);
                    self.enqueue(Input::Repair(RepairInput::RepairDb1PrepareFinish { reply }))?;
                }
            }
            return Ok(());
        }
        if kind == "repair_db2_inventory_result" {
            if self.stopped() {
                return Ok(());
            }
            if component != Component::Apply {
                return Err(Error::new(
                    Code::RpcIllegal,
                    "DB2 inventory sender is illegal",
                ));
            }
            let notice: RepairInventoryNotice =
                wire::decode_payload(payload).map_err(|error| error.with_code(Code::RpcIllegal))?;
            notice.validate()?;
            return self.enqueue(Input::Repair(RepairInput::RepairDb2InventoryResult {
                frame,
            }));
        }
        let cid = envelope
            .cid
            .filter(|cid| *cid >= 1)
            .ok_or_else(|| Error::new(Code::RpcIllegal, "local reply cid is illegal"))?;
        let key = (component, cid);
        if let Some(Pending {
            purpose: Purpose::RepairApply(request),
            ..
        }) = self.requests.get(&key)
        {
            let request = request.clone();
            match kind {
                "ack" => {
                    self.requests.remove(&key);
                    if matches!(request, RepairApplyRequest::RepairDb2Inventory { .. }) {
                        return Ok(());
                    }
                }
                "err" => {
                    self.requests.remove(&key);
                }
                _ => {
                    return Err(Error::new(
                        Code::RpcIllegal,
                        "Apply repair response is illegal",
                    ));
                }
            }
            let input = match request {
                RepairApplyRequest::RepairDb2Pin { .. } => {
                    RepairInput::RepairDb2PinResult { frame }
                }
                RepairApplyRequest::RepairDb2Inventory { .. } => {
                    RepairInput::RepairDb2InventoryResult { frame }
                }
                RepairApplyRequest::RepairDb2Read { .. } => {
                    RepairInput::RepairDb2ReadResult { frame }
                }
                RepairApplyRequest::RepairDb2Release { .. } => {
                    RepairInput::RepairDb2ReleaseResult { frame }
                }
            };
            return self.enqueue(Input::Repair(input));
        }
        let Some(pending) = self.requests.get(&key) else {
            if can_capture_late_repair {
                let _ = self.capture_late_repair(&frame, component);
                return Ok(());
            }
            let _: LocalReply = wire::decode_payload(payload)?;
            return Ok(());
        };
        if let Purpose::Apply(request) = &pending.purpose {
            let expected = request.tick_count;
            let header: local::ApplyHeader = wire::decode_payload(payload)?;
            match header {
                local::ApplyHeader::Ack { tick_count } => {
                    if tick_count != Some(expected) {
                        return Err(Error::new(
                            Code::MonsterIllegal,
                            "Apply completion tickCount is illegal",
                        ));
                    }
                    self.requests.remove(&key);
                    return self.enqueue(Input::ApplyResult { frame });
                }
                local::ApplyHeader::Err { tick_count, error } => {
                    let tick_count = tick_count.ok_or_else(|| {
                        Error::new(Code::RpcIllegal, "Apply error tickCount missing")
                    })?;
                    if tick_count != expected {
                        return Err(Error::new(
                            Code::MonsterIllegal,
                            "Apply completion tickCount is illegal",
                        ));
                    }
                    self.requests.remove(&key);
                    if error.code != Some(Code::RepairOutside) {
                        return Err(error);
                    }
                    return self.enqueue(Input::ApplyResult { frame });
                }
            }
        }
        if let Purpose::ApplyCommit(request) = &pending.purpose {
            let expected = request.tick_count;
            let header: local::ApplyHeader = wire::decode_payload(payload)?;
            match header {
                local::ApplyHeader::Ack { tick_count } => {
                    if tick_count != Some(expected) {
                        return Err(Error::new(
                            Code::MonsterIllegal,
                            "Apply completion tickCount is illegal",
                        ));
                    }
                    self.requests.remove(&key);
                    return self.enqueue(Input::ApplyCommitResult { frame });
                }
                local::ApplyHeader::Err { tick_count, error } => {
                    let tick_count = tick_count.ok_or_else(|| {
                        Error::new(Code::RpcIllegal, "Apply error tickCount missing")
                    })?;
                    if tick_count != expected {
                        return Err(Error::new(
                            Code::MonsterIllegal,
                            "Apply completion tickCount is illegal",
                        ));
                    }
                    self.requests.remove(&key);
                    if error.code == Some(Code::RepairCorrupt) {
                        self.view.borrow_mut().repair_reason = Some(error.clone());
                    }
                    return Err(error);
                }
            }
        }
        if let Purpose::ApplyRollback(request) = &pending.purpose {
            let expected = request.tick_count;
            let header: local::ApplyHeader = wire::decode_payload(payload)?;
            match header {
                local::ApplyHeader::Ack { tick_count } => {
                    if tick_count != Some(expected) {
                        return Err(Error::new(
                            Code::MonsterIllegal,
                            "Apply completion tickCount is illegal",
                        ));
                    }
                    self.requests.remove(&key);
                    return self.enqueue(Input::ApplyRollbackResult { frame });
                }
                local::ApplyHeader::Err { tick_count, error } => {
                    let tick_count = tick_count.ok_or_else(|| {
                        Error::new(Code::RpcIllegal, "Apply error tickCount missing")
                    })?;
                    if tick_count != expected {
                        return Err(Error::new(
                            Code::MonsterIllegal,
                            "Apply completion tickCount is illegal",
                        ));
                    }
                    self.requests.remove(&key);
                    if error.code == Some(Code::RepairCorrupt) {
                        self.view.borrow_mut().repair_reason = Some(error.clone());
                    }
                    return Err(error);
                }
            }
        }
        let purpose = pending.purpose.clone();
        let reply: LocalReply = wire::decode_payload(payload)?;
        if let LocalReply::Ack {
            tick_count,
            outputs,
            ..
        } = &reply
            && let Purpose::Input(expected) = &purpose
            && (*tick_count != Some(*expected)
                || outputs.is_none()
                || from != "procA" && outputs.as_ref().unwrap().iter().any(|p| p.len() != 8))
        {
            return Err(Error::new(
                Code::MonsterIllegal,
                "Proc completion is illegal",
            ));
        }
        self.requests.remove(&key);
        match reply {
            LocalReply::Err { error, .. } => {
                if matches!(purpose, Purpose::Close) {
                    self.close_error.get_or_insert(error);
                    self.finish_close();
                    Ok(())
                } else {
                    if error.code == Some(Code::RepairCorrupt)
                        && self.stage == Stage::Running
                        && component.is_proc()
                    {
                        self.view.borrow_mut().local_repair_candidate = true;
                    }
                    Err(error)
                }
            }
            LocalReply::Ack {
                outputs,
                selection,
                state,
                page_count,
                append_timeout,
                repair,
                ..
            } => match purpose {
                Purpose::Hello => {
                    if PROCS.contains(&from.as_str()) {
                        let timeout = append_timeout.ok_or_else(|| {
                            Error::new(Code::RpcIllegal, "Proc hello appendTimeout missing")
                        })?;
                        self.hello_settings.insert(from.clone(), (timeout, repair));
                    }
                    self.hello_done.insert(from);
                    if self.hello_done.len() == 4 {
                        let settings = self.hello_settings.get("procA").unwrap().clone();
                        if self.hello_settings.values().any(|other| other != &settings) {
                            return Err(Error::new(
                                Code::LocalDisagree,
                                "local startup settings disagree",
                            ));
                        }
                        self.append_timeout = Duration::from_millis(settings.0);
                        let apply_timeout = *self
                            .options
                            .apply_timeout
                            .get_or_insert(self.append_timeout.saturating_mul(2));
                        self.options
                            .startup_timeout
                            .get_or_insert(apply_timeout.saturating_mul(10));
                        self.view.borrow_mut().repair_settings = settings.1.clone();
                        if let Some(settings) = settings.1 {
                            match pages::read_repair_marker(&settings.database_path) {
                                Ok(None) => {}
                                Ok(Some(_)) => {
                                    let error = Error::new(
                                        Code::RepairOutside,
                                        "incomplete repair requires retry",
                                    );
                                    self.view.borrow_mut().repair_reason = Some(error.clone());
                                    return Err(error);
                                }
                                Err(error) => {
                                    self.view.borrow_mut().repair_reason = Some(error.clone());
                                    return Err(error);
                                }
                            }
                            let existing = count_database_files(&settings.database_path)?;
                            let first_ever = self.view.borrow().first_ever;
                            if existing == 0 && !first_ever {
                                let error = Error::new(
                                    Code::RepairOutside,
                                    "blank disk requires online repair",
                                );
                                self.view.borrow_mut().repair_reason = Some(error.clone());
                                return Err(error);
                            }
                            if existing == COMPONENTS.len() && first_ever {
                                return Err(Error::new(
                                    Code::MonsterIllegal,
                                    "FT_FIRST_EVER=1 cannot be set when database files already exist",
                                ));
                            }
                        }
                        self.startup(Stage::Open(0), &[COMPONENTS[0]])?;
                    }
                    Ok(())
                }
                Purpose::Startup(_) => {
                    self.startup_reply(&from, selection, state, page_count, frame)
                }
                Purpose::Input(_) => self.input_reply(&from, outputs.unwrap()),
                Purpose::Apply(_)
                | Purpose::ApplyCommit(_)
                | Purpose::ApplyRollback(_)
                | Purpose::RepairApply(_) => unreachable!(),
                Purpose::RepairPrepare => Ok(()),
                Purpose::Close => {
                    self.finish_close();
                    Ok(())
                }
            },
        }
    }
    fn input_reply(&mut self, from: &str, outputs: Vec<Bytes>) -> Result<()> {
        let Some(flight) = &mut self.current else {
            return Err(Error::new(
                Code::MonsterIllegal,
                "unexpected Proc completion",
            ));
        };
        let index = PROCS.iter().position(|p| *p == from).unwrap();
        flight.outputs[index] = Some(outputs);
        if flight.outputs.iter().any(Option::is_none) {
            return Ok(());
        }
        let flight = self.current.take().unwrap();
        let [a, b, c] = flight.outputs.map(Option::unwrap);
        if a.len() != b.len() || a.len() != c.len() {
            return Err(Error::new(Code::LocalDisagree, "Proc outputs disagree"));
        }
        let mut hashes = Vec::with_capacity(a.len());
        for ((payload, b), c) in a.iter().zip(&b).zip(&c) {
            let mut hash = [0; 16];
            hash[..8].copy_from_slice(b);
            hash[8..].copy_from_slice(c);
            if wire::checksum(payload) != hash {
                return Err(Error::new(Code::LocalDisagree, "Proc outputs disagree"));
            }
            hashes.push(hash);
        }
        for (payload, hash) in a.into_iter().zip(hashes) {
            if self.stopped() {
                break;
            }
            self.release(payload, hash)?;
        }
        if matches!(flight.input.input, Input::Start { .. }) && !self.stopped() {
            self.stage = Stage::Running;
            if let Some(session) = self.repair_session.take()
                && let Some(settings) = self.view.borrow().repair_settings.clone()
            {
                let mut installed =
                    RepairInstalled::new(self.id.clone(), self.nodes.clone(), session, settings)?;
                installed.change(&self.view.borrow().status);
                self.repair_installed = Some(installed);
            }
            self.next_tick = Some(Instant::now() + self.options.tick_interval);
            settle(&mut self.open_waiters, Ok(()));
        }
        if self.drain_ready {
            self.drain_ready = false;
            self.begin_close()?;
        }
        Ok(())
    }
    fn release(&mut self, payload: Bytes, hash: [u8; 16]) -> Result<()> {
        let envelope: Envelope<Value> = wire::decode_payload(&payload)?;
        let kind = local::kind(&envelope.message)?.to_owned();
        if envelope.to == "apply" {
            if kind.starts_with("repair_") {
                let request: RepairApplyRequest = local::decode_value(envelope.message)?;
                request.validate()?;
                if let RepairApplyRequest::RepairDb2Release { session, .. } = &request {
                    self.db1_prepare
                        .retain(|_, (work, _)| !work.session.same_attempt(session));
                }
                let cid = request.identity().cid;
                return self.request(
                    Component::Apply,
                    cid,
                    Purpose::RepairApply(request),
                    wire::frame_payload(&payload, &hash)?,
                );
            }
            if kind == "commit" || kind == "rollback" {
                let tx: ApplyTx = local::decode_value(envelope.message)?;
                tx.validate()?;
                let cid = tx.cid;
                let purpose = if kind == "commit" {
                    Purpose::ApplyCommit(tx)
                } else {
                    Purpose::ApplyRollback(tx)
                };
                return self.request(
                    Component::Apply,
                    cid,
                    purpose,
                    wire::frame_payload(&payload, &hash)?,
                );
            }
            if kind != "execute" {
                return Err(Error::new(Code::RpcIllegal, "Apply request is not execute"));
            }
            let request: Execute = local::decode_value(envelope.message)?;
            request.validate()?;
            if request.seq > 0 && request.match_index.as_ref().unwrap().len() != self.nodes.len() {
                return Err(Error::new(
                    Code::RpcIllegal,
                    "Apply matchIndex has illegal length",
                ));
            }
            self.request(
                Component::Apply,
                request.cid,
                Purpose::Apply(request),
                wire::frame_payload(&payload, &hash)?,
            )
        } else if envelope.to == "gate" {
            if kind == "repair_db1_prepare" {
                let identity: RepairIdentity = local::decode_value(envelope.message.clone())?;
                identity.session.validate(true)?;
                self.db1_prepare
                    .insert(identity.cid, (identity.clone(), BTreeSet::new()));
                let frame = wire::encode_frame(&envelope.message)?;
                for role in [Component::ProcA, Component::ProcB, Component::ProcC] {
                    self.request(role, identity.cid, Purpose::RepairPrepare, frame.clone())?;
                }
                Ok(())
            } else if kind == "fence" {
                let GateNotice::Fence { code } = local::decode_value(envelope.message)?;
                if !matches!(
                    code,
                    Code::RepairNoQuorum | Code::RepairOutside | Code::RepairNoRepl
                ) {
                    return Err(Error::new(Code::RpcIllegal, "repair fence code is illegal"));
                }
                Err(Error::new(code, "repair required"))
            } else if kind == "ack" || kind == "err" {
                self.client_result(envelope.message)
            } else {
                let event: Event = local::decode_value(envelope.message)?;
                event.validate(&self.nodes, &self.id)?;
                self.view.borrow_mut().status = event.status().clone();
                if let Some(installed) = self.repair_installed.as_mut() {
                    installed.change(event.status());
                }
                let event = match event {
                    Event::Change { status } => GateEvent::Change(status),
                    Event::Commit { seq, .. } => GateEvent::Commit(seq),
                    Event::Cmd {
                        cmd_seq, cmd_count, ..
                    } => GateEvent::Cmd { cmd_seq, cmd_count },
                    Event::Sync {
                        cmd_seq,
                        sync_seq,
                        quorum,
                        agree,
                        disagree,
                        outcomes,
                        ..
                    } => GateEvent::Sync {
                        cmd_seq,
                        sync_seq,
                        quorum,
                        agree,
                        disagree,
                        outcomes,
                    },
                };
                let is_change = matches!(event, GateEvent::Change(_));
                self.emit(event)?;
                if !is_change {
                    return Ok(());
                }
                let status = self.view.borrow().status.clone();
                let waiters = std::mem::take(&mut self.leader_waiters);
                for (commit, reply) in waiters {
                    if leader_ready(&status, commit) {
                        let _ = reply.send(Ok(()));
                    } else {
                        self.leader_waiters.push((commit, reply));
                    }
                }
                Ok(())
            }
        } else if envelope.to != self.id && self.nodes.contains(&envelope.to) {
            let frame = wire::frame_payload(&payload, &hash)?;
            match catch_unwind(AssertUnwindSafe(|| (self.send)(&envelope.to, frame))) {
                Ok(Ok(())) => (),
                Ok(Err(error)) => {
                    self.warning(error.with_code(Code::SendError).context("send "))?
                }
                Err(panic) => return Err(panic_error(panic).with_code(Code::SendError)),
            }
            Ok(())
        } else {
            Err(Error::new(
                Code::RpcIllegal,
                "output has invalid destination",
            ))
        }
    }
    fn client_result(&mut self, value: Value) -> Result<()> {
        let client_id = local::field(&value, "clientId")
            .and_then(Value::as_u64)
            .filter(|id| *id >= 1)
            .ok_or_else(|| Error::new(Code::RpcIllegal, "client ack_err clientId is illegal"))?;
        let Some(mut client) = self.clients.remove(&client_id) else {
            return Ok(());
        };
        let result = if local::kind(&value)? == "err" {
            Err(local::decode_value::<Error>(value)?)
        } else if client.drain {
            self.drain_ready = true;
            Ok(None)
        } else {
            local::decode_value::<CommandResult>(value).and_then(|r| {
                if r.cmd_seq < 0 || r.results.len() != client.items {
                    Err(Error::new(
                        Code::MonsterIllegal,
                        "command result is illegal",
                    ))
                } else {
                    Ok(Some(r))
                }
            })
        };
        if client.drain {
            if let Err(error) = result {
                self.drain_result = Some(Err(error.clone()));
                settle(&mut self.drain_waiters, Err(error));
            }
        } else if let Some(reply) = client.reply.take() {
            let _ = reply.send(result.and_then(|r| {
                r.ok_or_else(|| Error::new(Code::MonsterIllegal, "command result missing"))
            }));
        }
        Ok(())
    }
    fn resolve_waiters(&mut self, event: &GateEvent) {
        let waits = std::mem::take(&mut *self.waiters.borrow_mut());
        for wait in waits {
            if wait.reply.is_closed() {
                continue;
            }
            if wait.kind != EventKind::Close && self.stopped() {
                let _ = wait.reply.send(Err(self.error()));
                continue;
            }
            if wait.kind != event.kind() {
                self.waiters.borrow_mut().push(wait);
                continue;
            }
            if let Some(wait) = self.resolve_waiter(wait, event) {
                self.waiters.borrow_mut().push(wait);
            }
        }
    }
    fn resolve_waiter(&mut self, mut wait: EventWait, event: &GateEvent) -> Option<EventWait> {
        if wait.reply.is_closed() {
            return None;
        }
        let result = guarded(|| (wait.condition)(event));
        self.observe_stop();
        if wait.kind != EventKind::Close && self.stopped() {
            let _ = wait.reply.send(Err(self.error()));
            return None;
        }
        match result {
            Ok(true) => {
                let _ = wait.reply.send(Ok(event.clone()));
                None
            }
            Err(error) => {
                let _ = wait.reply.send(Err(error));
                None
            }
            Ok(false) => Some(wait),
        }
    }
    fn emit(&mut self, event: GateEvent) -> Result<()> {
        self.listeners.clone().emit(|(kind, listener)| {
            if *kind != event.kind() {
                return ControlFlow::Continue(());
            }
            let result = catch_unwind(AssertUnwindSafe(|| listener(&event)));
            self.observe_stop();
            if let Err(panic) = result {
                let error = panic_error(panic);
                if self.stopped() {
                    emit_error(&self.errors, &error);
                } else {
                    self.fatal(error);
                }
            }
            ControlFlow::Continue(())
        });
        self.resolve_waiters(&event);
        Ok(())
    }
}
fn guarded<T>(action: impl FnOnce() -> Result<T>) -> Result<T> {
    catch_unwind(AssertUnwindSafe(action)).unwrap_or_else(|panic| Err(panic_error(panic)))
}
fn closed() -> Error {
    Error::new(Code::NodeNotOpen, "node not open")
}
fn settle<T: Clone>(waiters: &mut Vec<Reply<T>>, result: Result<T>) {
    for waiter in waiters.drain(..) {
        let _ = waiter.send(result.clone());
    }
}
fn leader_ready(status: &Status, commit: bool) -> bool {
    (status.state == State::Leader || (status.state == State::Follower && status.leader.is_some()))
        && (!commit || status.commit_term == status.term)
}
pub(crate) fn random_id() -> Result<String> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(|e| Error::new(Code::FsError, e.to_string()))?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}
pub(crate) fn random_u64() -> Result<u64> {
    let mut bytes = [0; 8];
    getrandom::fill(&mut bytes).map_err(|e| Error::new(Code::FsError, e.to_string()))?;
    let value = u64::from_le_bytes(bytes);
    Ok(if value == 0 { 1 } else { value })
}

impl Drop for GateRunner {
    fn drop(&mut self) {
        // An aborted owner task must not leave its public handle looking alive.
        self.stop_with(closed());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn next_timems_rejects_regression_and_oversized_step() {
        let (_gate, mut runner) = Gate::new(
            "a",
            vec!["a".into(), "b".into(), "c".into()],
            Box::new(|_, _| Ok(())),
            Box::new(|_, _| Ok(())),
            GateOptions {
                local_timeout: Duration::from_millis(200),
                ..GateOptions::default()
            },
        )
        .unwrap();
        runner.append_timeout = Duration::from_millis(100);
        let start = Instant::now();
        runner.tick_count = 1;
        assert_eq!(runner.next_timems_at(start).unwrap(), 0);
        runner.tick_count = 2;
        assert_eq!(
            runner
                .next_timems_at(start + Duration::from_millis(50))
                .unwrap(),
            50
        );

        // Upper-bit SEU in timems must fail immediately on the next input rather than sticking.
        runner.timems |= 1u64 << 40;
        runner.tick_count = 3;
        let err = runner
            .next_timems_at(start + Duration::from_millis(60))
            .unwrap_err();
        assert_eq!(err.code, Some(Code::MonsterIllegal));

        // Corrupt clock_start ahead of now must fail via checked_duration_since.
        runner.timems = 50;
        runner.clock_start = Some(start + Duration::from_millis(100));
        runner.tick_count = 4;
        let err = runner.next_timems_at(start).unwrap_err();
        assert_eq!(err.code, Some(Code::MonsterIllegal));

        // Oversized forward step (> max(10 * append_timeout, 2 * local_timeout) = 1000ms) fails.
        runner.clock_start = Some(start);
        runner.timems = 50;
        runner.tick_count = 5;
        let err = runner
            .next_timems_at(start + Duration::from_millis(1051))
            .unwrap_err();
        assert_eq!(err.code, Some(Code::MonsterIllegal));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn await_event_enforces_max_waiters_for_non_close_events() {
        let (mut gate, _runner) = Gate::new(
            "a",
            vec!["a".into(), "b".into(), "c".into()],
            Box::new(|_, _| Ok(())),
            Box::new(|_, _| Ok(())),
            GateOptions::default(),
        )
        .unwrap();
        gate.max_waiters = 2;
        gate.view.borrow_mut().open = true;
        let first = gate.await_event(EventKind::Change, |_| Ok(false));
        let _second = gate.await_event(EventKind::Commit, |_| Ok(false));
        let err = gate
            .await_event(EventKind::Cmd, |_| Ok(false))
            .await
            .unwrap_err();
        assert_eq!(err.code, Some(Code::SendError));
        assert_eq!(err.message, "Gate waiter capacity is exhausted");
        drop(first);
        let _replacement = gate.await_event(EventKind::Sync, |_| Ok(false));
        assert_eq!(gate.waiters.borrow().len(), 2);
    }
}
