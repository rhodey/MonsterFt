//! Bounded, one-publisher/one-subscriber shared-memory byte channels.
//!
//! A channel streams length-prefixed frames across fixed-size chunks so shared
//! memory usage stays constant regardless of `max_frame_bytes`. Notifications
//! only wake the owner's event loop; no frame bytes travel through the
//! notification socket.

use bytes::Bytes;
use iceoryx2::{
    node::{DeadNodeView, NodeCleanupFailure, NodeView},
    port::{
        listener::{Listener, ListenerWaitError},
        notifier::Notifier,
        publisher::Publisher,
        subscriber::Subscriber,
    },
    prelude::*,
    service::port_factory::{event, publish_subscribe},
};
use std::{
    cell::RefCell,
    collections::VecDeque,
    io,
    os::fd::{AsRawFd, RawFd},
    rc::Rc,
    time::Duration,
};
use tokio::{io::unix::AsyncFd, sync::Notify};

const CHUNK_BYTES: usize = 64 * 1024;
const RING_SLOTS: usize = 32;
// macOS sockaddr_un.sun_path is 104 bytes (103 usable + NUL). iceoryx2-bb-posix
// checks against Linux's 108-byte limit, so bound `<dir>/<prefix><u128>.event`
// here (1 '/' + 39 max u128 decimal digits + 6 ".event" = 46 bytes).
const MAX_NAMESPACE_PATH_AND_PREFIX_BYTES: usize = 57;
// Layout of iceoryx2-pal-posix's macOS shm trampoline files under `/tmp/`.
const SHM_STATE_DIR: &str = "/tmp";
const SHM_STATE_SUFFIX: &str = ".shm_state";
const SHM_MAX_NAME_LEN: usize = 33;

type DataService = publish_subscribe::PortFactory<ipc::Service, [u8], ()>;
type EventService = event::PortFactory<ipc::Service>;

pub use super::ipc::{IpcNamespace, IpcOptions};

struct Queue {
    frames: VecDeque<Bytes>,
    bytes: usize,
    sent: usize,
    stopped: bool,
}

struct Outbound {
    options: IpcOptions,
    queue: RefCell<Queue>,
    wake: Notify,
}

/// Cloneable owner-thread handle. Enqueueing never waits for publication or ACK.
#[derive(Clone)]
pub struct IpcSender(Rc<Outbound>);

impl IpcSender {
    pub fn send(&self, frame: Bytes) -> io::Result<()> {
        let mut q = self.0.queue.borrow_mut();
        if q.stopped {
            return Err(io::Error::new(io::ErrorKind::BrokenPipe, "IPC is stopped"));
        }
        if frame.len() > self.0.options.max_frame_bytes {
            drop(q);
            self.stop();
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "IPC frame is too large",
            ));
        }
        if q.frames.len() >= self.0.options.max_queued_messages
            || frame.len() > self.0.options.max_queued_bytes.saturating_sub(q.bytes)
        {
            drop(q);
            self.stop();
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "IPC outbound queue is full",
            ));
        }
        q.bytes += frame.len();
        q.frames.push_back(frame);
        drop(q);
        self.0.wake.notify_one();
        Ok(())
    }

    pub fn stop(&self) {
        let mut q = self.0.queue.borrow_mut();
        q.stopped = true;
        q.frames.clear();
        q.bytes = 0;
        q.sent = 0;
        drop(q);
        self.0.wake.notify_one();
    }

    pub fn is_stopped(&self) -> bool {
        self.0.queue.borrow().stopped
    }
    pub fn queued_bytes(&self) -> usize {
        self.0.queue.borrow().bytes
    }
}

// Own the listener inside AsyncFd: its descriptor cannot close before deregistration.
struct Notification(Listener<ipc::Service>);
impl AsRawFd for Notification {
    fn as_raw_fd(&self) -> RawFd {
        // SAFETY: AsyncFd borrows this descriptor only while its owning listener lives.
        unsafe { self.0.file_descriptor().native_handle() }
    }
}

/// Drive `recv()` continuously on the component's current-thread runtime.
/// Dropping it closes only this endpoint; resource names must be unique per attempt.
pub struct IpcEndpoint {
    sender: IpcSender,
    publisher: Option<Publisher<ipc::Service, [u8], ()>>,
    subscriber: Option<Subscriber<ipc::Service, [u8], ()>>,
    notifier: Notifier<ipc::Service>,
    notification: AsyncFd<Notification>,
    outgoing: DataService,
    incoming: DataService,
    outgoing_event: EventService,
    incoming_event: EventService,
    _node: Node<ipc::Service>,
    chunk_bytes: usize,
    header: [u8; 4],
    header_len: usize,
    payload: Vec<u8>,
    ready: bool,
}

fn other(error: impl std::fmt::Display) -> io::Error {
    io::Error::other(error.to_string())
}

fn configuration(namespace: Option<&IpcNamespace>) -> io::Result<Config> {
    let mut config = Config::default();
    // Never discover external configuration or clean another application's resources.
    config.global.node.cleanup_dead_nodes_on_creation = false;
    config.global.node.cleanup_dead_nodes_on_destruction = false;
    config.global.service.cleanup_dead_nodes_on_open = false;
    if let Some(namespace) = namespace {
        if !namespace.directory.is_absolute() || namespace.prefix.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "IPC namespace is illegal",
            ));
        }
        let path = namespace.directory.to_str().ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "IPC directory must be UTF-8")
        })?;
        let dir_len = path.trim_end_matches('/').len().max(1);
        if dir_len.saturating_add(namespace.prefix.len()) > MAX_NAMESPACE_PATH_AND_PREFIX_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "IPC namespace path and prefix are too long for macOS Unix domain sockets",
            ));
        }
        config
            .global
            .set_root_path(&path.try_into().map_err(other)?);
        config.global.prefix = namespace.prefix.as_str().try_into().map_err(other)?;
    }
    Ok(config)
}

/// Remove crashed owners' resources only after all owners of this namespace exit.
/// The caller still owns removal of its temporary directory.
pub fn cleanup_namespace(namespace: &IpcNamespace) -> io::Result<()> {
    let config = configuration(Some(namespace))?;
    let mut dead: Vec<DeadNodeView<ipc::Service>> = Vec::new();
    let mut error = None;
    Node::<ipc::Service>::list(&config, |state| match state {
        NodeState::Dead(view) => {
            dead.push(view);
            CallbackProgression::Continue
        }
        NodeState::Alive(_) => {
            error = Some(io::Error::new(
                io::ErrorKind::WouldBlock,
                "IPC namespace still has a live owner",
            ));
            CallbackProgression::Stop
        }
        _ => {
            error = Some(io::Error::other("IPC owner state is unavailable"));
            CallbackProgression::Stop
        }
    })
    .map_err(other)?;
    if let Some(error) = error {
        return Err(error);
    }

    let mut needs_dir_sweep = false;
    let mut fatal_err: Option<io::Error> = None;
    for view in dead {
        if view.details().is_none() {
            // Skip iceoryx2 cleanup when node details are absent so it cannot
            // fall back to Config::global_config() outside this namespace.
            needs_dir_sweep = true;
            continue;
        }
        match view.blocking_remove_stale_resources(Duration::from_secs(5)) {
            Ok(()) | Err(NodeCleanupFailure::ResourcesAlreadyCleanedUp) => {}
            Err(NodeCleanupFailure::InternalError) => {
                needs_dir_sweep = true;
            }
            Err(e) => {
                fatal_err.get_or_insert_with(|| other(e));
            }
        }
    }
    if let Some(error) = fatal_err {
        return Err(error);
    }

    cleanup_stale_shm_state(&namespace.prefix)?;
    if needs_dir_sweep {
        cleanup_stale_namespace_dir(namespace)?;
    }
    Ok(())
}

/// Sweep macOS iceoryx2 `/tmp/<prefix>*.shm_state` trampolines and unlink their
/// underlying POSIX shared-memory objects once no live owners remain.
fn cleanup_stale_shm_state(prefix: &str) -> io::Result<()> {
    let entries = match std::fs::read_dir(SHM_STATE_DIR) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    let mut first_error = None;
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(e) => {
                first_error.get_or_insert(e);
                continue;
            }
        };
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };
        if !name.starts_with(prefix) || !name.ends_with(SHM_STATE_SUFFIX) {
            continue;
        }
        let path = entry.path();
        let mut file = match std::fs::File::open(&path) {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => {
                first_error.get_or_insert(e);
                continue;
            }
        };
        let mut buf = [0u8; SHM_MAX_NAME_LEN];
        let mut n = 0;
        let mut read_err = None;
        while n < buf.len() {
            match io::Read::read(&mut file, &mut buf[n..]) {
                Ok(0) => break,
                Ok(k) => n += k,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => {
                    read_err = Some(e);
                    break;
                }
            }
        }
        if let Some(e) = read_err {
            first_error.get_or_insert(e);
            continue;
        }
        let len = buf[..n]
            .iter()
            .position(|&b| b == 0)
            .unwrap_or(n.min(SHM_MAX_NAME_LEN - 1));
        if len > 0 {
            buf[len] = 0;
            // SAFETY: `buf` is NUL-terminated at `len < SHM_MAX_NAME_LEN`.
            let rc = unsafe { libc::shm_unlink(buf.as_ptr().cast()) };
            if rc == -1 {
                let err = io::Error::last_os_error();
                if err.raw_os_error() != Some(libc::ENOENT) {
                    first_error.get_or_insert(err);
                    continue;
                }
            }
        }
        if let Err(e) = std::fs::remove_file(&path)
            && e.kind() != io::ErrorKind::NotFound
        {
            first_error.get_or_insert(e);
        }
    }
    match first_error {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

/// Remove leftover iceoryx2 namespace state directories after every owner is dead.
fn cleanup_stale_namespace_dir(namespace: &IpcNamespace) -> io::Result<()> {
    let mut first_error = None;
    for sub in ["nodes", "services"] {
        if let Err(e) = std::fs::remove_dir_all(namespace.directory.join(sub))
            && e.kind() != io::ErrorKind::NotFound
        {
            first_error.get_or_insert(e);
        }
    }
    let entries = match std::fs::read_dir(&namespace.directory) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return first_error.map_or(Ok(()), Err);
        }
        Err(e) => {
            first_error.get_or_insert(e);
            return Err(first_error.unwrap());
        }
    };
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(e) => {
                first_error.get_or_insert(e);
                continue;
            }
        };
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if !name.starts_with(&namespace.prefix) {
            continue;
        }
        let path = entry.path();
        match entry.file_type() {
            Ok(ft) if ft.is_dir() => {
                if let Err(e) = std::fs::remove_dir_all(&path)
                    && e.kind() != io::ErrorKind::NotFound
                {
                    first_error.get_or_insert(e);
                }
            }
            Ok(_) => {
                if let Err(e) = std::fs::remove_file(&path)
                    && e.kind() != io::ErrorKind::NotFound
                {
                    first_error.get_or_insert(e);
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => {
                first_error.get_or_insert(e);
            }
        }
    }
    first_error.map_or(Ok(()), Err)
}

fn data_service(node: &Node<ipc::Service>, name: &str) -> io::Result<DataService> {
    node.service_builder(&name.try_into().map_err(other)?)
        .publish_subscribe::<[u8]>()
        .max_publishers(1)
        .max_subscribers(1)
        .max_nodes(2)
        .history_size(0)
        .enable_safe_overflow(false)
        .subscriber_max_buffer_size(RING_SLOTS)
        .subscriber_max_borrowed_samples(1)
        .open_or_create()
        .map_err(other)
}

fn event_service(node: &Node<ipc::Service>, name: &str) -> io::Result<EventService> {
    node.service_builder(&format!("{name}/wake").as_str().try_into().map_err(other)?)
        .event()
        .max_notifiers(1)
        .max_listeners(1)
        .max_nodes(2)
        .open_or_create()
        .map_err(other)
}

impl IpcEndpoint {
    pub fn open(outgoing_name: &str, incoming_name: &str, options: IpcOptions) -> io::Result<Self> {
        if outgoing_name == incoming_name
            || options.max_frame_bytes == 0
            || options.max_frame_bytes > u32::MAX as usize
            || options.max_queued_bytes < options.max_frame_bytes
            || options.max_queued_messages == 0
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "IPC options are illegal",
            ));
        }
        let chunk_bytes = CHUNK_BYTES.min(options.max_frame_bytes.saturating_add(4));
        let config = configuration(options.namespace.as_ref())?;
        let node = NodeBuilder::new()
            .config(&config)
            .signal_handling_mode(SignalHandlingMode::Disabled)
            .create::<ipc::Service>()
            .map_err(other)?;
        let outgoing = data_service(&node, outgoing_name)?;
        let incoming = data_service(&node, incoming_name)?;
        let outgoing_event = event_service(&node, outgoing_name)?;
        let incoming_event = event_service(&node, incoming_name)?;
        let publisher = outgoing
            .publisher_builder()
            .initial_max_slice_len(chunk_bytes)
            .allocation_strategy(AllocationStrategy::Static)
            .max_loaned_samples(1)
            .backpressure_strategy(BackpressureStrategy::DiscardData)
            .create()
            .map_err(other)?;
        let subscriber = incoming.subscriber_builder().create().map_err(other)?;
        let notifier = outgoing_event.notifier_builder().create().map_err(other)?;
        let listener = incoming_event.listener_builder().create().map_err(other)?;
        // SAFETY: Notification owns its stable descriptor until AsyncFd deregisters it.
        let notification = unsafe {
            AsyncFd::register_with_interest(Notification(listener), tokio::io::Interest::READABLE)
        }
        .map_err(other)?;
        let sender = IpcSender(Rc::new(Outbound {
            options,
            queue: RefCell::new(Queue {
                frames: VecDeque::new(),
                bytes: 0,
                sent: 0,
                stopped: false,
            }),
            wake: Notify::new(),
        }));
        Ok(Self {
            sender,
            publisher: Some(publisher),
            subscriber: Some(subscriber),
            notifier,
            notification,
            outgoing,
            incoming,
            outgoing_event,
            incoming_event,
            _node: node,
            chunk_bytes,
            header: [0; 4],
            header_len: 0,
            payload: Vec::new(),
            ready: false,
        })
    }

    pub fn sender(&self) -> IpcSender {
        self.sender.clone()
    }

    /// Gate startup must wait for both directions and their notifications.
    pub async fn ready(&mut self) -> io::Result<()> {
        if self.sender.is_stopped() {
            return Err(io::Error::new(io::ErrorKind::BrokenPipe, "IPC is stopped"));
        }
        while !self.ready {
            if self.sender.is_stopped() {
                return Err(io::Error::new(io::ErrorKind::BrokenPipe, "IPC is stopped"));
            }
            self.ready = self.outgoing.dynamic_config().number_of_subscribers() == 1
                && self.incoming.dynamic_config().number_of_publishers() == 1
                && self.outgoing_event.dynamic_config().number_of_listeners() == 1
                && self.incoming_event.dynamic_config().number_of_notifiers() == 1;
            if !self.ready {
                tokio::select! { _ = tokio::time::sleep(Duration::from_millis(1)) => {}, _ = self.sender.0.wake.notified() => {} }
            }
        }
        Ok(())
    }

    fn peer_disconnected(&self) -> bool {
        self.outgoing.dynamic_config().number_of_subscribers() == 0
            || self.incoming.dynamic_config().number_of_publishers() == 0
    }

    fn notify_peer(&self) -> io::Result<()> {
        // iceoryx2's Notifier::notify swallows EINTR with a warning and returns Ok(0).
        // Retry briefly while the peer listener is still registered.
        for _ in 0..8 {
            if self.notifier.notify().map_err(other)? == 1 {
                return Ok(());
            }
            if self.outgoing_event.dynamic_config().number_of_listeners() == 0 {
                break;
            }
        }
        Err(io::Error::new(
            io::ErrorKind::BrokenPipe,
            "IPC notification was not delivered",
        ))
    }

    fn publish(&self) -> io::Result<bool> {
        let publisher = self
            .publisher
            .as_ref()
            .ok_or_else(|| io::Error::new(io::ErrorKind::BrokenPipe, "IPC is stopped"))?;
        let mut published = false;
        loop {
            let (frame, sent) = {
                let q = self.sender.0.queue.borrow();
                if q.stopped {
                    return Err(io::Error::new(io::ErrorKind::BrokenPipe, "IPC is stopped"));
                }
                match q.frames.front() {
                    Some(frame) => (frame.clone(), q.sent),
                    None => break,
                }
            };
            let total = 4 + frame.len();
            let chunk_len = (total - sent).min(self.chunk_bytes);
            let mut uninit = publisher.loan_slice_uninit(chunk_len).map_err(other)?;
            let sample = if sent == 0 {
                let header = (frame.len() as u32).to_be_bytes();
                let body_len = chunk_len - 4;
                let dst = uninit.payload_mut();
                dst[..4].write_copy_of_slice(&header);
                dst[4..].write_copy_of_slice(&frame[..body_len]);
                // SAFETY: Both [..4] and [4..] were initialized above, covering all `chunk_len` bytes.
                unsafe { uninit.assume_init() }
            } else {
                let offset = sent - 4;
                uninit.write_from_slice(&frame[offset..offset + chunk_len])
            };
            if sample.send().map_err(other)? != 1 {
                if self.outgoing.dynamic_config().number_of_subscribers() == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::BrokenPipe,
                        "IPC frame was not delivered",
                    ));
                }
                self.notify_peer()?;
                return Ok(true);
            }
            published = true;
            let mut q = self.sender.0.queue.borrow_mut();
            q.sent += chunk_len;
            if q.sent == total {
                q.frames.pop_front();
                q.bytes -= frame.len();
                q.sent = 0;
            }
        }
        if published {
            self.notify_peer()?;
        }
        Ok(false)
    }

    fn read_frame(&mut self) -> io::Result<Option<Bytes>> {
        let subscriber = self
            .subscriber
            .as_ref()
            .ok_or_else(|| io::Error::new(io::ErrorKind::BrokenPipe, "IPC is stopped"))?;
        let mut drained = 0usize;
        while let Some(sample) = subscriber.receive().map_err(other)? {
            drained += 1;
            let mut rest = sample.payload();
            if rest.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "IPC received empty chunk",
                ));
            }
            if self.header_len < 4 {
                let take = (4 - self.header_len).min(rest.len());
                self.header[self.header_len..self.header_len + take].copy_from_slice(&rest[..take]);
                self.header_len += take;
                rest = &rest[take..];
                if self.header_len == 4
                    && u32::from_be_bytes(self.header) as usize
                        > self.sender.0.options.max_frame_bytes
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "IPC received oversized frame",
                    ));
                }
            }
            if self.header_len == 4 {
                let expected = u32::from_be_bytes(self.header) as usize;
                let needed = expected - self.payload.len();
                if rest.len() > needed {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "IPC received malformed chunk",
                    ));
                }
                if self.payload.capacity() - self.payload.len() < rest.len() {
                    let grow = self.payload.len().max(rest.len()).min(needed);
                    self.payload.reserve_exact(grow);
                }
                self.payload.extend_from_slice(rest);
                if self.payload.len() == expected {
                    self.header_len = 0;
                    let frame = Bytes::from(std::mem::take(&mut self.payload));
                    if drained > 1 || subscriber.has_samples().unwrap_or(false) {
                        let _ = self.notifier.notify();
                    }
                    return Ok(Some(frame));
                }
            }
        }
        if drained > 0 {
            let _ = self.notifier.notify();
        }
        Ok(None)
    }

    async fn receive(&mut self) -> io::Result<Bytes> {
        if !self.ready {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "IPC is not ready",
            ));
        }
        loop {
            let backpressured = self.publish()?;
            if let Some(frame) = self.read_frame()? {
                return Ok(frame);
            }
            if self.peer_disconnected() {
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "IPC peer disconnected",
                ));
            }
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(1)), if backpressured => {},
                _ = self.sender.0.wake.notified() => {},
                ready = self.notification.readable() => {
                    let mut ready = ready?;
                    let result = ready.try_io(|fd| {
                        loop {
                            match fd.get_ref().0.try_wait(|_| {}) {
                                Ok(0) => return Err(io::ErrorKind::WouldBlock.into()),
                                Ok(_) => return Ok(()),
                                Err(ListenerWaitError::InterruptSignal) => continue,
                                Err(error) => return Err(other(error)),
                            }
                        }
                    });
                    if let Ok(result) = result { result?; }
                },
            }
        }
    }

    pub async fn recv(&mut self) -> io::Result<Bytes> {
        let result = self.receive().await;
        if result.is_err() {
            self.sender.stop();
        }
        result
    }
}

impl Drop for IpcEndpoint {
    fn drop(&mut self) {
        self.sender.stop();
        self.publisher.take();
        self.subscriber.take();
        let _ = self.notifier.notify();
    }
}
