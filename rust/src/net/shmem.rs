//! Linux SPSC byte rings. Only readiness/lifetime bytes use a socket;
//! complete MonsterFt frames travel through the rings, without re-encoding.
//! Set `FT_IPC_POLL_US` to poll cooperatively for a reply for that many microseconds
//! after sending. The default of zero waits for readiness notifications.
use bytes::Bytes;
use shmem_ipc::sharedring;
use std::{
    cell::RefCell,
    collections::VecDeque,
    fs::File,
    io::{self, Read, Write},
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
        unix::net::UnixStream,
    },
    rc::{Rc, Weak},
    time::{Duration, Instant},
};
use tokio::{io::unix::AsyncFd, sync::Notify};

pub const DEFAULT_RING_BYTES: usize = 64 * 1024;

#[derive(Clone, Debug)]
pub struct ShmemOptions {
    pub ring_bytes: usize,
    pub max_frame_bytes: usize,
    pub max_queued_bytes: usize,
    pub max_queued_messages: usize,
}
impl Default for ShmemOptions {
    fn default() -> Self {
        let max_frame_bytes = super::tcp::default_max_frame_bytes();
        Self {
            ring_bytes: DEFAULT_RING_BYTES,
            max_frame_bytes,
            max_queued_bytes: super::tcp::default_max_queued_bytes(max_frame_bytes),
            max_queued_messages: super::tcp::default_max_queued_messages(),
        }
    }
}
impl ShmemOptions {
    fn validate(&self) -> io::Result<()> {
        if !(4096..=16 * 1024 * 1024).contains(&self.ring_bytes)
            || self.max_frame_bytes == 0
            || self.max_frame_bytes > u32::MAX as usize
            || self.max_queued_bytes < self.max_frame_bytes
            || self.max_queued_messages == 0
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "shmem options are illegal",
            ));
        }
        Ok(())
    }
}
fn poll_window() -> io::Result<Duration> {
    match std::env::var("FT_IPC_POLL_US") {
        Err(std::env::VarError::NotPresent) => return Ok(Duration::ZERO),
        Ok(value) => {
            if let Ok(us) = value.parse::<u64>() {
                return Ok(Duration::from_micros(us));
            }
        }
        Err(_) => {}
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        "FT_IPC_POLL_US must be a nonnegative integer in microseconds",
    ))
}

fn other(error: impl std::fmt::Display) -> io::Error {
    io::Error::other(error.to_string())
}
fn stopped() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "shmem is stopped")
}
fn flags(fd: RawFd) -> io::Result<()> {
    // SAFETY: All callers retain an owner for this descriptor. Preserve other flags.
    for (get, set, flag) in [
        (libc::F_GETFL, libc::F_SETFL, libc::O_NONBLOCK),
        (libc::F_GETFD, libc::F_SETFD, libc::FD_CLOEXEC),
    ] {
        let old = unsafe { libc::fcntl(fd, get) };
        if old < 0 || unsafe { libc::fcntl(fd, set, old | flag) } < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}
fn register<T: AsRawFd>(fd: T) -> io::Result<AsyncFd<T>> {
    flags(fd.as_raw_fd())?;
    // SAFETY: AsyncFd owns the stable descriptor until deregistration.
    unsafe { AsyncFd::register_with_interest(fd, tokio::io::Interest::READABLE) }.map_err(other)
}
async fn signal(fd: &AsyncFd<File>) -> io::Result<()> {
    loop {
        let mut ready = fd.readable().await?;
        let result = ready.try_io(|fd| {
            let mut bytes = [0; 8];
            let count = fd.get_ref().read(&mut bytes)?;
            if count != 8 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "short eventfd read",
                ));
            }
            Ok(())
        });
        match result {
            Ok(Err(e)) if e.kind() == io::ErrorKind::Interrupted => {}
            Ok(r) => return r,
            Err(_) => {}
        }
    }
}
async fn control_byte(fd: &AsyncFd<UnixStream>) -> io::Result<u8> {
    loop {
        let mut ready = fd.readable().await?;
        match ready.try_io(|fd| {
            let mut byte = [0];
            if fd.get_ref().read(&mut byte)? == 0 {
                return Err(stopped());
            }
            Ok(byte[0])
        }) {
            Ok(Err(e)) if e.kind() == io::ErrorKind::Interrupted => {}
            Ok(r) => return r,
            Err(_) => {}
        }
    }
}

/// Transfer exactly once to the other process. No named files or stale namespace.
/// Layout: outgoing memfd/empty/full, incoming memfd/empty/full, lifetime socket.
pub struct ShmemHandles(pub [OwnedFd; 7]);
impl ShmemHandles {
    /// Claim descriptors mapped by the parent before opening any other resources.
    ///
    /// # Safety
    /// All seven descriptors must be distinct, live, otherwise unowned descriptors
    /// supplied by `ShmemEndpoint::pair`, with directions and ring capacity unchanged.
    /// There must be exactly one sender and receiver per ring, without reattachment.
    pub unsafe fn from_inherited(fds: [RawFd; 7]) -> io::Result<Self> {
        if fds.iter().any(|fd| *fd < 3)
            || fds.iter().enumerate().any(|(i, fd)| fds[..i].contains(fd))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "illegal shmem descriptors",
            ));
        }
        // SAFETY: The caller transfers unique ownership under the contract above.
        let owned = fds.map(|fd| unsafe { OwnedFd::from_raw_fd(fd) });
        for fd in &owned {
            flags(fd.as_raw_fd())?;
        }
        Ok(Self(owned))
    }
    pub fn open(self, options: ShmemOptions) -> io::Result<ShmemEndpoint> {
        options.validate()?;
        let [sm, se, sf, rm, re, rf, control] = self.0;
        let sm = File::from(sm);
        let rm = File::from(rm);
        // The crate maps the requested size. Reject a capacity/configuration mistake
        // before mapping past a memfd's EOF, which would otherwise cause SIGBUS.
        // SAFETY: sysconf has no pointer arguments and cannot modify our memory.
        let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        if page_size <= 0 {
            return Err(io::Error::other("OS page size is unavailable"));
        }
        let bytes = shmem_ipc::ringbuf::channel_bufsize::<u8>(options.ring_bytes)
            .div_ceil(page_size as usize)
            * page_size as usize;
        if sm.metadata()?.len() != bytes as u64 || rm.metadata()?.len() != bytes as u64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "shmem ring capacity differs",
            ));
        }
        let tx = sharedring::Sender::open(options.ring_bytes, sm, File::from(se), File::from(sf))
            .map_err(other)?;
        let rx = sharedring::Receiver::open(options.ring_bytes, rm, File::from(re), File::from(rf))
            .map_err(other)?;
        ShmemEndpoint::new(tx, rx, UnixStream::from(control), options)
    }
}
struct Queue {
    poll_until: Option<Instant>,
    tx: sharedring::Sender<u8>,
    ready: bool,
    sent: usize,
    frames: VecDeque<Bytes>,
    bytes: usize,
    stopped: bool,
}
impl Queue {
    fn publish(&mut self, mut budget: usize) -> io::Result<()> {
        // Bound each turn even if the consumer continuously frees ring space.
        while budget > 0 {
            if self.stopped {
                return Err(stopped());
            }
            let Some(frame) = self.frames.front() else {
                return Ok(());
            };
            let header = (frame.len() as u32).to_be_bytes();
            let mut written = 0;
            let offset = self.sent;
            self.tx
                .send_raw(|ptr, available| {
                    let mut count = available.min(budget).min(4 + frame.len() - offset);
                    let first = if offset < 4 {
                        (4 - offset).min(count)
                    } else {
                        0
                    };
                    // SAFETY: The ring grants this contiguous writable region. Our source
                    // slices are owned, disjoint, and copies are bounded by that region.
                    unsafe {
                        if first > 0 {
                            std::ptr::copy_nonoverlapping(header.as_ptr().add(offset), ptr, first);
                        }
                        count -= first;
                        if count > 0 {
                            std::ptr::copy_nonoverlapping(
                                frame.as_ptr().add(offset + first - 4),
                                ptr.add(first),
                                count,
                            );
                        }
                    }
                    written = first + count;
                    written
                })
                .map_err(other)?;
            if written == 0 {
                break;
            }
            budget -= written;
            self.sent += written;
            if self.sent == 4 + frame.len() {
                self.bytes -= frame.len();
                self.frames.pop_front();
                self.sent = 0;
            }
        }
        Ok(())
    }
}
struct Outbound {
    poll_window: Duration,
    queue: RefCell<Queue>,
    options: ShmemOptions,
    wake: Notify,
}
impl Outbound {
    fn stop(&self) {
        let mut q = self.queue.borrow_mut();
        q.stopped = true;
        q.frames.clear();
        q.bytes = 0;
        q.sent = 0;
        drop(q);
        self.wake.notify_one();
    }
}
#[derive(Clone)]
pub struct ShmemSender(Weak<Outbound>);
impl ShmemSender {
    pub fn send(&self, frame: Bytes) -> io::Result<()> {
        let outbound = self.0.upgrade().ok_or_else(stopped)?;
        let mut q = outbound.queue.borrow_mut();
        if q.stopped {
            return Err(stopped());
        }
        let error = if frame.len() > outbound.options.max_frame_bytes {
            Some(io::Error::new(
                io::ErrorKind::InvalidInput,
                "shmem frame is too large",
            ))
        } else if q.frames.len() >= outbound.options.max_queued_messages
            || frame.len() > outbound.options.max_queued_bytes.saturating_sub(q.bytes)
        {
            Some(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "shmem outbound queue is full",
            ))
        } else {
            None
        };
        if let Some(error) = error {
            drop(q);
            outbound.stop();
            return Err(error);
        }
        // Give an immediately writable frame to the peer in this turn. The
        // receive loop drains partial frames and the queue in FIFO order.
        let publish =
            q.ready && q.frames.is_empty() && frame.len() + 4 <= outbound.options.ring_bytes;
        if !outbound.poll_window.is_zero() {
            q.poll_until = Some(Instant::now() + outbound.poll_window);
        }
        q.bytes += frame.len();
        q.frames.push_back(frame);
        if publish {
            if let Err(error) = q.publish(outbound.options.ring_bytes) {
                drop(q);
                outbound.stop();
                return Err(error);
            }
            if q.frames.is_empty() && outbound.poll_window.is_zero() {
                return Ok(());
            }
        }
        drop(q);
        outbound.wake.notify_one();
        Ok(())
    }
    pub fn stop(&self) {
        if let Some(outbound) = self.0.upgrade() {
            outbound.stop();
        }
    }
    pub fn is_stopped(&self) -> bool {
        self.0
            .upgrade()
            .is_none_or(|outbound| outbound.queue.borrow().stopped)
    }
    pub fn queued_bytes(&self) -> usize {
        self.0
            .upgrade()
            .map_or(0, |outbound| outbound.queue.borrow().bytes)
    }
}

/// Drive recv continuously on the owner thread. Partial ring reads/writes survive
/// future cancellation. A large frame can span many wraps of the bounded ring.
pub struct ShmemEndpoint {
    outbound: Rc<Outbound>,
    rx: sharedring::Receiver<u8>,
    writable: AsyncFd<File>,
    readable: AsyncFd<File>,
    control: AsyncFd<UnixStream>,
    header: [u8; 4],
    header_len: usize,
    payload: Vec<u8>,
}
impl ShmemEndpoint {
    pub fn pair(options: ShmemOptions) -> io::Result<(Self, ShmemHandles)> {
        options.validate()?;
        let tx = sharedring::Sender::<u8>::new(options.ring_bytes).map_err(other)?;
        let rx = sharedring::Receiver::<u8>::new(options.ring_bytes).map_err(other)?;
        let (a, b) = UnixStream::pair()?;
        let handles = ShmemHandles([
            rx.memfd().as_file().try_clone()?.into(),
            rx.empty_signal().try_clone()?.into(),
            rx.full_signal().try_clone()?.into(),
            tx.memfd().as_file().try_clone()?.into(),
            tx.empty_signal().try_clone()?.into(),
            tx.full_signal().try_clone()?.into(),
            b.into(),
        ]);
        Ok((Self::new(tx, rx, a, options)?, handles))
    }
    fn new(
        tx: sharedring::Sender<u8>,
        rx: sharedring::Receiver<u8>,
        control: UnixStream,
        options: ShmemOptions,
    ) -> io::Result<Self> {
        let poll_window = poll_window()?;
        for fd in [
            tx.empty_signal(),
            tx.full_signal(),
            rx.empty_signal(),
            rx.full_signal(),
        ] {
            flags(fd.as_raw_fd())?;
        }
        let writable = register(tx.full_signal().try_clone()?)?;
        let readable = register(rx.empty_signal().try_clone()?)?;
        let control = register(control)?;
        // Fresh socket: one byte cannot fill it. This confirms successful attachment.
        control.get_ref().write_all(&[1])?;
        Ok(Self {
            rx,
            writable,
            readable,
            control,
            header: [0; 4],
            header_len: 0,
            payload: Vec::new(),
            outbound: Rc::new(Outbound {
                poll_window,
                options,
                queue: RefCell::new(Queue {
                    poll_until: None,
                    tx,
                    ready: false,
                    sent: 0,
                    frames: VecDeque::new(),
                    bytes: 0,
                    stopped: false,
                }),
                wake: Notify::new(),
            }),
        })
    }
    pub fn sender(&self) -> ShmemSender {
        ShmemSender(Rc::downgrade(&self.outbound))
    }
    pub async fn ready(&mut self) -> io::Result<()> {
        if self.outbound.queue.borrow().stopped {
            return Err(stopped());
        }
        while !self.outbound.queue.borrow().ready {
            if self.outbound.queue.borrow().stopped {
                return Err(stopped());
            }
            tokio::select! {
                byte = control_byte(&self.control) => {
                    match byte {
                        Ok(1) => self.outbound.queue.borrow_mut().ready = true,
                        Ok(_) => {
                            self.outbound.stop();
                            return Err(io::Error::new(io::ErrorKind::InvalidData, "illegal shmem handshake"));
                        }
                        Err(error) => { self.outbound.stop(); return Err(error); }
                    }
                },
                _ = self.outbound.wake.notified() => {},
            }
        }
        Ok(())
    }
    fn read_frame(&mut self) -> io::Result<Option<Bytes>> {
        let mut budget = self.outbound.options.ring_bytes;
        while budget > 0 {
            let mut consumed = 0;
            let header_needed = self.header_len < 4;
            let limit = if header_needed {
                4 - self.header_len
            } else {
                u32::from_be_bytes(self.header) as usize - self.payload.len()
            };
            if limit == 0 {
                return Ok(Some(self.take_frame()));
            }
            self.rx
                .receive_raw(|ptr, available| {
                    let count = available.min(limit).min(budget);
                    // SAFETY: The ring supplies readable bytes until this callback returns.
                    // Copy into owned storage before consuming; never retain shared references.
                    unsafe {
                        if header_needed {
                            std::ptr::copy_nonoverlapping(
                                ptr,
                                self.header.as_mut_ptr().add(self.header_len),
                                count,
                            );
                        } else {
                            let len = self.payload.len();
                            if self.payload.capacity() - len < count {
                                let grow = len.max(count).min(limit);
                                self.payload.reserve_exact(grow);
                            }
                            std::ptr::copy_nonoverlapping(
                                ptr,
                                self.payload.as_mut_ptr().add(len),
                                count,
                            );
                            self.payload.set_len(len + count);
                        }
                    }
                    consumed = count;
                    count
                })
                .map_err(other)?;
            if consumed == 0 {
                break;
            }
            budget -= consumed;
            if header_needed {
                self.header_len += consumed;
                if self.header_len == 4
                    && u32::from_be_bytes(self.header) as usize
                        > self.outbound.options.max_frame_bytes
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "shmem received oversized frame",
                    ));
                }
            }
            if self.header_len == 4
                && self.payload.len() == u32::from_be_bytes(self.header) as usize
            {
                return Ok(Some(self.take_frame()));
            }
        }
        Ok(None)
    }
    fn take_frame(&mut self) -> Bytes {
        self.header_len = 0;
        std::mem::take(&mut self.payload).into()
    }
    async fn receive(&mut self) -> io::Result<Bytes> {
        if !self.outbound.queue.borrow().ready {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "shmem is not ready",
            ));
        }
        loop {
            self.outbound
                .queue
                .borrow_mut()
                .publish(self.outbound.options.ring_bytes)?;
            if let Some(frame) = self.read_frame()? {
                return Ok(frame);
            }
            let (pending, writable, polling) = {
                let mut q = self.outbound.queue.borrow_mut();
                let pending = !q.frames.is_empty();
                let writable = pending && q.tx.sender_mut().write_count().map_err(other)? > 0;
                let polling = q.poll_until.is_some_and(|end| Instant::now() < end);
                if !polling {
                    q.poll_until = None;
                }
                (pending, writable, polling)
            };
            // A budget, not readiness, may have ended the turn. Recheck the rings
            // before sleeping; counters and eventfds cover concurrent transitions.
            if writable || self.rx.receiver_mut().read_count().map_err(other)? > 0 {
                tokio::task::yield_now().await;
                continue;
            }
            tokio::select! {
                _=tokio::task::yield_now(),if polling=>{},
                _=self.outbound.wake.notified()=>{},
                result=signal(&self.readable)=>result?,
                result=signal(&self.writable),if pending=>result?,
                result = control_byte(&self.control) => {
                    result?;
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "unexpected shmem control byte"));
                },
            }
        }
    }
    pub async fn recv(&mut self) -> io::Result<Bytes> {
        let result = self.receive().await;
        if result.is_err() {
            self.outbound.stop();
        }
        result
    }
}
impl Drop for ShmemEndpoint {
    fn drop(&mut self) {
        self.outbound.stop();
    }
}
