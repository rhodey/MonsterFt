//! Fixed-membership TCP routing with one listener per node and one outgoing stream per peer.
use super::tcp::{self, FrameOptions, FrameReader};
pub use crate::diagnostics::ListenerId;
use crate::diagnostics::Listeners;
use bytes::Bytes;
use futures_util::FutureExt;
use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    future::Future,
    io,
    net::IpAddr,
    ops::ControlFlow,
    panic::{AssertUnwindSafe, catch_unwind},
    rc::Rc,
    time::Duration,
};
use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
    sync::{Notify, mpsc, watch},
    task::JoinHandle,
};

#[derive(Clone, Debug)]
pub struct TcpPeer {
    pub host: String,
    pub port: u16,
}
#[derive(Clone, Debug)]
pub struct TcpOptions {
    pub bind_host: IpAddr,
    pub reconnect_delay: Duration,
    pub connect_timeout: Duration,
    pub frames: FrameOptions,
    pub inbound_bytes: usize,
    pub inbound_messages: usize,
}
impl Default for TcpOptions {
    fn default() -> Self {
        let frames = FrameOptions::default();
        Self {
            bind_host: IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED),
            reconnect_delay: Duration::from_millis(250),
            connect_timeout: Duration::from_secs(5),
            inbound_bytes: frames.max_queued_bytes,
            frames,
            inbound_messages: tcp::default_max_queued_messages(),
        }
    }
}

#[derive(Clone)]
struct Failure {
    kind: io::ErrorKind,
    message: String,
}
impl Failure {
    fn from(error: &io::Error) -> Self {
        Self {
            kind: error.kind(),
            message: error.to_string(),
        }
    }
    fn error(&self) -> io::Error {
        io::Error::new(self.kind, self.message.clone())
    }
}
type IoListener = Box<dyn FnMut(&io::Error)>;

struct Budget {
    bytes: Cell<usize>,
    limit: usize,
    available: Notify,
}
impl Budget {
    fn reserve(self: &Rc<Self>, bytes: usize) -> Option<Charge> {
        if bytes > self.limit.saturating_sub(self.bytes.get()) {
            return None;
        }
        self.bytes.set(self.bytes.get() + bytes);
        Some(Charge {
            budget: self.clone(),
            bytes,
        })
    }
}
struct Charge {
    budget: Rc<Budget>,
    bytes: usize,
}
impl Drop for Charge {
    fn drop(&mut self) {
        self.budget.bytes.set(self.budget.bytes.get() - self.bytes);
        self.budget.available.notify_waiters();
    }
}
struct QueuedFrame {
    frame: Bytes,
    _charge: Charge,
}
struct Outgoing {
    sender: mpsc::Sender<QueuedFrame>,
    budget: Rc<Budget>,
}
struct Shared {
    id: String,
    peers: BTreeMap<String, TcpPeer>,
    options: TcpOptions,
    open: Cell<bool>,
    stopped: Cell<bool>,
    failure: watch::Sender<Option<Failure>>,
    stopped_signal: watch::Sender<bool>,
    outgoing: RefCell<BTreeMap<String, Outgoing>>,
    tasks: RefCell<Vec<JoinHandle<()>>>,
    warnings: Listeners<IoListener>,
    errors: Listeners<IoListener>,
    mailbox: mpsc::Sender<QueuedFrame>,
    inbound: Rc<Budget>,
    inbound_connections: Cell<usize>,
    max_connections: usize,
    body_timeout: Duration,
}
impl Shared {
    fn stopped_error(&self) -> io::Error {
        self.failure
            .borrow()
            .as_ref()
            .map(Failure::error)
            .unwrap_or_else(|| {
                io::Error::new(io::ErrorKind::NotConnected, "TCP transport is stopped")
            })
    }
    fn stop(&self) {
        if self.stopped.replace(true) {
            return;
        }
        self.open.set(false);
        self.stopped_signal.send_replace(true);
        self.outgoing.borrow_mut().clear();
        for task in self.tasks.borrow().iter() {
            task.abort();
        }
        self.inbound.available.notify_waiters();
    }
    fn fatal(&self, error: io::Error) {
        if self.stopped.get() {
            return;
        }
        self.failure.send_replace(Some(Failure::from(&error)));
        self.stop();
        self.errors.emit(|listener| {
            let _ = catch_unwind(AssertUnwindSafe(|| listener(&error)));
            ControlFlow::Continue(())
        });
    }
    fn warn(&self, error: io::Error) {
        if self.stopped.get() {
            return;
        }
        self.warnings.emit(|listener| {
            let result = catch_unwind(AssertUnwindSafe(|| listener(&error)));
            if result.is_err() {
                self.fatal(io::Error::other("TCP warning listener panicked"));
                return ControlFlow::Break(());
            }
            if self.stopped.get() {
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        });
    }
    fn spawn(self: &Rc<Self>, future: impl Future<Output = ()> + 'static) {
        let state = self.clone();
        let task = tokio::task::spawn_local(async move {
            if AssertUnwindSafe(future).catch_unwind().await.is_err() {
                state.fatal(io::Error::other("TCP transport task panicked"));
            }
        });
        let mut tasks = self.tasks.borrow_mut();
        tasks.retain(|task| !task.is_finished());
        tasks.push(task);
    }
}

/// Cloneable, owner-thread synchronous transport handle.
#[derive(Clone)]
pub struct TcpSender(Rc<Shared>);
impl TcpSender {
    /// `false` means a lossy remote drop, never an RPC acknowledgment.
    pub fn send(&self, to: &str, frame: Bytes) -> io::Result<bool> {
        let state = &self.0;
        if state.stopped.get() || !state.open.get() {
            return Err(state.stopped_error());
        }
        if to == state.id || !state.peers.contains_key(to) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "TCP destination is illegal",
            ));
        }
        if frame.len() > state.options.frames.max_frame_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "TCP frame is too large",
            ));
        }
        let outgoing = state.outgoing.borrow();
        let Some(connection) = outgoing.get(to) else {
            return Ok(false);
        };
        if connection.sender.is_closed() {
            return Ok(false);
        }
        let Some(charge) = connection.budget.reserve(frame.len() + tcp::HEADER_BYTES) else {
            drop(outgoing);
            state.warn(io::Error::other(format!("TCP peer {to} queue is full")));
            return Ok(false);
        };
        let result = connection.sender.try_send(QueuedFrame {
            frame,
            _charge: charge,
        });
        drop(outgoing);
        match result {
            Ok(()) => Ok(true),
            Err(mpsc::error::TrySendError::Closed(_)) => Ok(false),
            Err(mpsc::error::TrySendError::Full(_)) => {
                state.warn(io::Error::other(format!("TCP peer {to} queue is full")));
                Ok(false)
            }
        }
    }
    pub fn is_open(&self) -> bool {
        self.0.open.get()
    }
    pub fn is_stopped(&self) -> bool {
        self.0.stopped.get()
    }
    pub fn stop(&self) {
        self.0.stop();
    }
    pub fn on_warn(&self, listener: impl FnMut(&io::Error) + 'static) -> ListenerId {
        self.0.warnings.add(Box::new(listener))
    }
    pub fn on_error(&self, listener: impl FnMut(&io::Error) + 'static) -> ListenerId {
        self.0.errors.add(Box::new(listener))
    }
    pub fn off(&self, id: ListenerId) -> bool {
        self.0.warnings.remove(id) || self.0.errors.remove(id)
    }
    pub fn connected(&self, peer: &str) -> bool {
        self.0
            .outgoing
            .borrow()
            .get(peer)
            .is_some_and(|value| !value.sender.is_closed())
    }
    pub fn queued_bytes(&self, peer: &str) -> usize {
        self.0
            .outgoing
            .borrow()
            .get(peer)
            .map_or(0, |value| value.budget.bytes.get())
    }
    /// Normal shutdown leaves this future pending. Terminal helper failures resolve it.
    pub fn failure(&self) -> impl Future<Output = io::Error> + 'static {
        let state = self.0.clone();
        let mut receiver = state.failure.subscribe();
        async move {
            loop {
                if let Some(error) = receiver.borrow().as_ref() {
                    return error.error();
                }
                if receiver.changed().await.is_err() {
                    std::future::pending::<()>().await;
                }
            }
        }
    }
}

pub struct TcpCluster {
    sender: TcpSender,
    receiver: mpsc::Receiver<QueuedFrame>,
    close_result: Option<Option<Failure>>,
    close_task: Option<JoinHandle<Option<Failure>>>,
}
impl TcpCluster {
    /// Requires a current-thread runtime with LocalSet. Open waits only for the local listener to bind.
    pub async fn open(
        id: impl Into<String>,
        peers: BTreeMap<String, TcpPeer>,
        options: TcpOptions,
    ) -> io::Result<Self> {
        let id = id.into();
        validate(&id, &peers, &options)?;
        let max_connections = tcp::default_max_connections()?;
        let body_timeout = tcp::default_body_timeout()?;
        let ids: Vec<_> = peers.keys().cloned().collect();
        let listener = TcpListener::bind((options.bind_host, peers[&id].port)).await?;
        let (mailbox, receiver) = mpsc::channel(options.inbound_messages);
        let (failure, _) = watch::channel(None);
        let (stopped_signal, _) = watch::channel(false);
        let state = Rc::new(Shared {
            id,
            peers,
            inbound: Rc::new(Budget {
                bytes: Cell::new(0),
                limit: options.inbound_bytes,
                available: Notify::new(),
            }),
            options,
            open: Cell::new(true),
            stopped: Cell::new(false),
            failure,
            stopped_signal,
            outgoing: RefCell::new(BTreeMap::new()),
            tasks: RefCell::new(Vec::new()),
            warnings: Listeners::default(),
            errors: Listeners::default(),
            mailbox,
            inbound_connections: Cell::new(0),
            max_connections,
            body_timeout,
        });
        state.spawn(accept_loop(state.clone(), listener));
        for peer in ids {
            if peer != state.id {
                let own = state.clone();
                state.spawn(async move {
                    connect_loop(own, peer).await;
                });
            }
        }
        Ok(Self {
            sender: TcpSender(state),
            receiver,
            close_result: None,
            close_task: None,
        })
    }
    pub fn sender(&self) -> TcpSender {
        self.sender.clone()
    }
    pub fn send(&self, to: &str, frame: Bytes) -> io::Result<bool> {
        self.sender.send(to, frame)
    }
    pub fn on_warn(&self, listener: impl FnMut(&io::Error) + 'static) -> ListenerId {
        self.sender.on_warn(listener)
    }
    pub fn on_error(&self, listener: impl FnMut(&io::Error) + 'static) -> ListenerId {
        self.sender.on_error(listener)
    }
    pub fn off(&self, id: ListenerId) -> bool {
        self.sender.off(id)
    }
    pub fn is_open(&self) -> bool {
        self.sender.is_open()
    }
    pub fn is_stopped(&self) -> bool {
        self.sender.is_stopped()
    }
    pub fn stop(&self) {
        self.sender.stop();
    }
    pub fn failure(&self) -> impl Future<Output = io::Error> + 'static {
        self.sender.failure()
    }
    pub async fn recv(&mut self) -> io::Result<Option<Bytes>> {
        let state = &self.sender.0;
        let mut stopped = state.stopped_signal.subscribe();
        loop {
            if state.stopped.get() {
                return match state.failure.borrow().as_ref() {
                    Some(error) => Err(error.error()),
                    None => Ok(None),
                };
            }
            let message = tokio::select! {
                biased;
                _ = stopped.changed() => continue,
                message = self.receiver.recv() => message,
            };
            if state.stopped.get() {
                continue;
            }
            return Ok(message.map(|value| value.frame));
        }
    }
    /// Optional callback driver. A listener panic terminates the transport.
    pub async fn run(&mut self, mut listener: impl FnMut(Bytes)) -> io::Result<()> {
        while let Some(frame) = self.recv().await? {
            if catch_unwind(AssertUnwindSafe(|| listener(frame))).is_err() {
                self.sender
                    .0
                    .fatal(io::Error::other("TCP message listener panicked"));
                return Err(self.sender.0.stopped_error());
            }
        }
        Ok(())
    }
    /// Cleanup starts immediately; dropping the waiter does not cancel it.
    pub fn close(&mut self) -> impl Future<Output = io::Result<()>> + '_ {
        self.stop();
        if self.close_result.is_none() && self.close_task.is_none() {
            let tasks = std::mem::take(&mut *self.sender.0.tasks.borrow_mut());
            self.close_task = Some(tokio::task::spawn_local(async move {
                let mut error = None;
                for task in tasks {
                    if let Err(join) = task.await
                        && !join.is_cancelled()
                    {
                        error.get_or_insert_with(|| {
                            Failure::from(&io::Error::other(join.to_string()))
                        });
                    }
                }
                error
            }));
        }
        async move {
            if let Some(result) = &self.close_result {
                return match result {
                    Some(error) => Err(error.error()),
                    None => Ok(()),
                };
            }
            // Await by reference so cancellation leaves the owned cleanup task available.
            let error = match self.close_task.as_mut().unwrap().await {
                Ok(error) => error,
                Err(error) => Some(Failure::from(&io::Error::other(error.to_string()))),
            };
            self.close_task = None;
            self.receiver.close();
            while self.receiver.try_recv().is_ok() {}
            self.sender.0.warnings.clear();
            self.sender.0.errors.clear();
            self.close_result = Some(error.clone());
            match error {
                Some(error) => Err(error.error()),
                None => Ok(()),
            }
        }
    }
}
impl Drop for TcpCluster {
    fn drop(&mut self) {
        self.stop();
        self.sender.0.warnings.clear();
        self.sender.0.errors.clear();
    }
}

fn validate(id: &str, peers: &BTreeMap<String, TcpPeer>, options: &TcpOptions) -> io::Result<()> {
    options.frames.validate()?;
    if id.is_empty() || !peers.contains_key(id) || peers.keys().any(String::is_empty) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "TCP node id is illegal",
        ));
    }
    if options.connect_timeout.is_zero()
        || options.inbound_messages == 0
        || options.inbound_bytes
            < options
                .frames
                .max_frame_bytes
                .saturating_add(tcp::HEADER_BYTES)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "TCP options are illegal",
        ));
    }
    for (node, peer) in peers {
        if peer.host.is_empty() || peer.port == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("TCP peer {node} endpoint is illegal"),
            ));
        }
    }
    Ok(())
}

async fn connect_loop(state: Rc<Shared>, peer: String) {
    let endpoint = &state.peers[&peer];
    let address = (endpoint.host.clone(), endpoint.port);
    loop {
        if state.stopped.get() {
            return;
        }
        let result = tcp::connect(
            (address.0.as_str(), address.1),
            state.options.connect_timeout,
        )
        .await;
        match result {
            Ok(stream) => {
                let (tx, mut rx) =
                    mpsc::channel::<QueuedFrame>(state.options.frames.max_queued_messages);
                let budget = Rc::new(Budget {
                    bytes: Cell::new(0),
                    limit: state.options.frames.max_queued_bytes,
                    available: Notify::new(),
                });
                state
                    .outgoing
                    .borrow_mut()
                    .insert(peer.clone(), Outgoing { sender: tx, budget });
                let (mut reader, mut writer) = stream.into_split();
                let writing = async {
                    while let Some(frame) = rx.recv().await {
                        tcp::write_frame(
                            &mut writer,
                            &frame.frame,
                            state.options.frames.max_frame_bytes,
                        )
                        .await?;
                    }
                    Ok::<(), io::Error>(())
                };
                let unexpected = async {
                    let mut byte = [0u8; 1];
                    match reader.read(&mut byte).await? {
                        0 => Err(io::Error::new(io::ErrorKind::UnexpectedEof, "disconnected")),
                        _ => Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "peer sent on an outgoing connection",
                        )),
                    }
                };
                let result = tokio::select! {result=writing=>result,result=unexpected=>result};
                state.outgoing.borrow_mut().remove(&peer);
                if let Err(error) = result {
                    state.warn(io::Error::new(
                        error.kind(),
                        format!("TCP peer {peer} {error}"),
                    ));
                }
            }
            Err(error) => state.warn(io::Error::new(
                error.kind(),
                format!("TCP peer {peer} {error}"),
            )),
        }
        if state.stopped.get() {
            return;
        }
        tokio::time::sleep(state.options.reconnect_delay).await;
    }
}

fn accept_error_backoff(error: &io::Error) -> Option<Duration> {
    match error.kind() {
        io::ErrorKind::ConnectionAborted
        | io::ErrorKind::ConnectionReset
        | io::ErrorKind::Interrupted
        | io::ErrorKind::WouldBlock
        | io::ErrorKind::NetworkDown
        | io::ErrorKind::NetworkUnreachable
        | io::ErrorKind::HostUnreachable => Some(Duration::ZERO),
        _ if matches!(error.raw_os_error(), Some(libc::EMFILE | libc::ENFILE)) => {
            Some(Duration::from_millis(50))
        }
        _ => None,
    }
}

async fn accept_loop(state: Rc<Shared>, listener: TcpListener) {
    loop {
        match listener.accept().await {
            Err(error) => {
                if let Some(backoff) = accept_error_backoff(&error) {
                    state.warn(error);
                    if !backoff.is_zero() {
                        tokio::time::sleep(backoff).await;
                    }
                    continue;
                }
                state.fatal(error);
                return;
            }
            Ok((stream, _)) => {
                if state.stopped.get() {
                    return;
                }
                if let Err(error) = tcp::configure_socket(&stream) {
                    state.warn(error);
                    continue;
                }
                if state.inbound_connections.get() >= state.max_connections {
                    drop(stream);
                    state.warn(io::Error::other("TCP incoming connection limit reached"));
                    continue;
                }
                state
                    .inbound_connections
                    .set(state.inbound_connections.get() + 1);
                let guard = InboundGuard(state.clone());
                state.spawn(receive_loop(state.clone(), stream, guard));
            }
        }
    }
}

struct InboundGuard(Rc<Shared>);
impl Drop for InboundGuard {
    fn drop(&mut self) {
        self.0
            .inbound_connections
            .set(self.0.inbound_connections.get().saturating_sub(1));
        if let Ok(mut tasks) = self.0.tasks.try_borrow_mut() {
            tasks.retain(|task| !task.is_finished());
        }
    }
}

async fn receive_loop(state: Rc<Shared>, stream: TcpStream, _guard: InboundGuard) {
    let mut reader = FrameReader::new(stream, state.options.frames.max_frame_bytes).unwrap();
    let result: io::Result<()> = async {
        loop {
            let Some(len) = reader.recv_header().await? else {
                return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "disconnected"));
            };
            let size = len + tcp::HEADER_BYTES;
            let charge = loop {
                let available = state.inbound.available.notified();
                tokio::pin!(available);
                available.as_mut().enable();
                if let Some(charge) = state.inbound.reserve(size) {
                    break charge;
                }
                available.await;
            };
            let frame = reader.recv_body_timeout(len, state.body_timeout).await?;
            state
                .mailbox
                .send(QueuedFrame {
                    frame,
                    _charge: charge,
                })
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "TCP receiver is closed"))?;
        }
    }
    .await;
    if let Err(error) = result {
        state.warn(io::Error::new(
            error.kind(),
            format!("TCP incoming connection {error}"),
        ));
    }
}
