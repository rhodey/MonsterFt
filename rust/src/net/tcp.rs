//! Eight-byte checksummed big-endian framing over ordinary plaintext TCP.
use bytes::{Buf, Bytes, BytesMut};
use std::{
    io::{self, IoSlice},
    os::fd::AsRawFd,
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpStream, ToSocketAddrs},
};

pub const HEADER_BYTES: usize = 8;
const FRAME_HEADER_MAGIC: u32 = 0x4d4e_5354;
pub const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_QUEUED_BYTES: usize = 128 * 1024 * 1024;
pub const MAX_QUEUED_MESSAGES: usize = 64;
pub const MAX_CONNECTIONS: usize = 64;
pub const BODY_TIMEOUT_MS: u64 = 10_000;
const READ_BUF_BYTES: usize = 64 * 1024;
const MIN_READ_SPACE: usize = 8 * 1024;
const READ_CHUNK_BYTES: usize = 64 * 1024;
const KEEPALIVE_IDLE_SECS: libc::c_int = 5;
const KEEPALIVE_INTERVAL_SECS: libc::c_int = 2;
const KEEPALIVE_PROBES: libc::c_int = 3;
#[cfg(target_os = "linux")]
const TCP_USER_TIMEOUT_MS: libc::c_int = 10_000;

pub fn frame_header_check(length: u32) -> u32 {
    let mut x = length ^ FRAME_HEADER_MAGIC;
    x = (x ^ (x >> 16)).wrapping_mul(0x85eb_ca6b);
    x = (x ^ (x >> 13)).wrapping_mul(0xc2b2_ae35);
    x ^ (x >> 16)
}

pub fn encode_header(length: u32) -> [u8; HEADER_BYTES] {
    let mut header = [0u8; HEADER_BYTES];
    header[..4].copy_from_slice(&length.to_be_bytes());
    header[4..].copy_from_slice(&frame_header_check(length).to_be_bytes());
    header
}

pub(crate) fn default_max_frame_bytes() -> usize {
    crate::wire::max_frame_bytes().unwrap_or(usize::MAX)
}
pub(crate) fn default_max_queued_bytes(max_frame_bytes: usize) -> usize {
    MAX_QUEUED_BYTES.max(max_frame_bytes.saturating_mul(2))
}
pub(crate) fn default_max_queued_messages() -> usize {
    MAX_QUEUED_MESSAGES
}
pub(crate) fn default_max_connections() -> io::Result<usize> {
    crate::protocol::env_positive_usize("FT_NET_MAX_CONNECTIONS", MAX_CONNECTIONS)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error.message))
}
pub(crate) fn default_body_timeout() -> io::Result<Duration> {
    crate::protocol::env_positive_usize("FT_NET_BODY_TIMEOUT_MS", BODY_TIMEOUT_MS as usize)
        .map(|ms| Duration::from_millis(ms as u64))
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error.message))
}

#[derive(Clone, Debug)]
pub struct FrameOptions {
    pub max_frame_bytes: usize,
    pub max_queued_bytes: usize,
    pub max_queued_messages: usize,
}
impl Default for FrameOptions {
    fn default() -> Self {
        let max_frame_bytes = default_max_frame_bytes();
        Self {
            max_frame_bytes,
            max_queued_bytes: default_max_queued_bytes(max_frame_bytes),
            max_queued_messages: default_max_queued_messages(),
        }
    }
}
impl FrameOptions {
    pub fn validate(&self) -> io::Result<()> {
        if self.max_frame_bytes > u32::MAX as usize
            || self.max_queued_bytes < HEADER_BYTES
            || self.max_queued_messages == 0
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "TCP frame limits are illegal",
            ));
        }
        Ok(())
    }
}

/// Stateful incremental framing: buffers small frames in a bounded reusable
/// slab without pre-allocating huge buffers from an untrusted 4-byte length
/// prefix, releases all large payload capacity on frame completion, and keeps
/// partial input intact when a receive future is cancelled.
pub struct FrameReader<R> {
    reader: R,
    max_frame_bytes: usize,
    buf: BytesMut,
    expected: Option<usize>,
    payload: Vec<u8>,
}
impl<R: AsyncRead + Unpin> FrameReader<R> {
    pub fn new(reader: R, max_frame_bytes: usize) -> io::Result<Self> {
        if max_frame_bytes > u32::MAX as usize {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "TCP maximum frame length is illegal",
            ));
        }
        Ok(Self {
            reader,
            max_frame_bytes,
            buf: BytesMut::new(),
            expected: None,
            payload: Vec::new(),
        })
    }
    pub async fn recv_header(&mut self) -> io::Result<Option<usize>> {
        if let Some(len) = self.expected {
            return Ok(Some(len));
        }
        while self.buf.len() < HEADER_BYTES {
            if self.buf.capacity() - self.buf.len() < MIN_READ_SPACE {
                self.buf.reserve(READ_BUF_BYTES);
            }
            let count = self.reader.read_buf(&mut self.buf).await?;
            if count == 0 {
                if self.buf.is_empty() {
                    return Ok(None);
                }
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "frame is incomplete",
                ));
            }
        }
        let header: [u8; HEADER_BYTES] = self.buf[..HEADER_BYTES].try_into().unwrap();
        self.buf.advance(HEADER_BYTES);
        let length = u32::from_be_bytes(header[..4].try_into().unwrap());
        let check = u32::from_be_bytes(header[4..].try_into().unwrap());
        if check != frame_header_check(length) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "frame header checksum differs",
            ));
        }
        let len = length as usize;
        if len > self.max_frame_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "frame exceeds max_frame_bytes",
            ));
        }
        self.expected = Some(len);
        Ok(Some(len))
    }
    pub async fn recv_body(&mut self, len: usize) -> io::Result<Bytes> {
        self.recv_body_inner(len, None).await
    }
    pub async fn recv_body_timeout(
        &mut self,
        len: usize,
        idle_timeout: Duration,
    ) -> io::Result<Bytes> {
        self.recv_body_inner(len, Some(idle_timeout)).await
    }
    async fn recv_body_inner(
        &mut self,
        len: usize,
        idle_timeout: Option<Duration>,
    ) -> io::Result<Bytes> {
        if self.expected != Some(len) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "TCP frame body length mismatch",
            ));
        }
        if len == 0 {
            self.expected = None;
            return Ok(Bytes::new());
        }
        if self.payload.is_empty() && len <= READ_BUF_BYTES {
            if self.buf.len() >= len {
                self.expected = None;
                return Ok(self.buf.split_to(len).freeze());
            }
            while self.buf.len() < len {
                let remaining = len - self.buf.len();
                if self.buf.capacity() - self.buf.len() < remaining {
                    self.buf.reserve(remaining.max(MIN_READ_SPACE));
                }
                let read = self.reader.read_buf(&mut self.buf);
                let count = match idle_timeout {
                    Some(limit) => tokio::time::timeout(limit, read).await.map_err(|_| {
                        io::Error::new(io::ErrorKind::TimedOut, "frame body read timed out")
                    })??,
                    None => read.await?,
                };
                if count == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "frame is incomplete",
                    ));
                }
            }
            self.expected = None;
            return Ok(self.buf.split_to(len).freeze());
        }
        if !self.buf.is_empty() && self.payload.len() < len {
            let take = self.buf.len().min(len - self.payload.len());
            if self.payload.capacity() - self.payload.len() < take {
                let grow = self.payload.len().max(take).min(len - self.payload.len());
                self.payload.reserve_exact(grow);
            }
            self.payload.extend_from_slice(&self.buf[..take]);
            self.buf.advance(take);
        }
        while self.payload.len() < len {
            let remaining = len - self.payload.len();
            if self.payload.capacity() == self.payload.len() {
                let grow = self.payload.len().max(READ_CHUNK_BYTES).min(remaining);
                self.payload.reserve_exact(grow);
            }
            let mut limited = (&mut self.reader).take(remaining as u64);
            let read = limited.read_buf(&mut self.payload);
            let count = match idle_timeout {
                Some(limit) => tokio::time::timeout(limit, read).await.map_err(|_| {
                    io::Error::new(io::ErrorKind::TimedOut, "frame body read timed out")
                })??,
                None => read.await?,
            };
            if count == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "frame is incomplete",
                ));
            }
        }
        self.expected = None;
        Ok(Bytes::from(std::mem::take(&mut self.payload)))
    }
    pub async fn recv(&mut self) -> io::Result<Option<Bytes>> {
        let Some(len) = self.recv_header().await? else {
            return Ok(None);
        };
        self.recv_body(len).await.map(Some)
    }
}

/// Send one frame without concatenating its payload into a second allocation.
/// If this future is cancelled, discard the connection; its frame may be partial.
pub async fn write_frame(
    writer: &mut (impl AsyncWrite + Unpin),
    frame: &[u8],
    max_frame_bytes: usize,
) -> io::Result<()> {
    if frame.len() > max_frame_bytes || frame.len() > u32::MAX as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "TCP frame is too large",
        ));
    }
    let header = encode_header(frame.len() as u32);
    let mut header_offset = 0;
    let mut payload_offset = 0;
    while header_offset < header.len() || payload_offset < frame.len() {
        let count = if header_offset < header.len() {
            writer
                .write_vectored(&[
                    IoSlice::new(&header[header_offset..]),
                    IoSlice::new(&frame[payload_offset..]),
                ])
                .await?
        } else {
            writer.write(&frame[payload_offset..]).await?
        };
        if count == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        let header_count = count.min(header.len() - header_offset);
        header_offset += header_count;
        payload_offset += count - header_count;
    }
    Ok(())
}

fn set_sockopt(fd: libc::c_int, level: libc::c_int, name: libc::c_int, value: libc::c_int) {
    // SAFETY: `fd` is an open TCP socket owned by `TcpStream` and `value` is a valid `c_int`.
    unsafe {
        libc::setsockopt(
            fd,
            level,
            name,
            (&value as *const libc::c_int).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
    }
}

pub(crate) fn configure_socket(stream: &TcpStream) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let fd = stream.as_raw_fd();
    set_sockopt(fd, libc::SOL_SOCKET, libc::SO_KEEPALIVE, 1);
    #[cfg(target_os = "macos")]
    set_sockopt(
        fd,
        libc::IPPROTO_TCP,
        libc::TCP_KEEPALIVE,
        KEEPALIVE_IDLE_SECS,
    );
    #[cfg(target_os = "linux")]
    {
        set_sockopt(
            fd,
            libc::IPPROTO_TCP,
            libc::TCP_KEEPIDLE,
            KEEPALIVE_IDLE_SECS,
        );
        set_sockopt(
            fd,
            libc::IPPROTO_TCP,
            libc::TCP_USER_TIMEOUT,
            TCP_USER_TIMEOUT_MS,
        );
    }
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    {
        set_sockopt(
            fd,
            libc::IPPROTO_TCP,
            libc::TCP_KEEPINTVL,
            KEEPALIVE_INTERVAL_SECS,
        );
        set_sockopt(fd, libc::IPPROTO_TCP, libc::TCP_KEEPCNT, KEEPALIVE_PROBES);
    }
    Ok(())
}

pub async fn connect(address: impl ToSocketAddrs, timeout: Duration) -> io::Result<TcpStream> {
    let stream = tokio::time::timeout(timeout, TcpStream::connect(address))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "TCP connect timed out"))??;
    configure_socket(&stream)?;
    Ok(stream)
}
