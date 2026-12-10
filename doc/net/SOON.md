# Upcoming `net/` Memory & Bounds Review (`SOON.md`)

Temporary tracking list of `net/` memory/bounds findings queued for the upcoming `net/` review pass (covering both JS `src/net/` and Rust `rust/src/net/`).

## 1. Unbounded accepted TCP connections + 4-byte → 64 MiB pre-allocation bypass (`TcpCluster` & `listenFrames`)
- **Rust (`rust/src/net/tcpcluster.rs`, `rust/src/net/tcp.rs`):**
  - `accept_loop` accepts TCP connections in an infinite loop with no connection cap and spawns a `receive_loop` task per connection into `Shared.tasks` (pruned only on next `spawn`, never shrinks capacity).
  - `FrameReader` (`tokio_util::codec::LengthDelimitedCodec`) reserves `n` bytes (up to `MAX_FRAME_BYTES = 64 MiB` default, or `FT_MAX_FRAME_BYTES`) immediately on reading the 4-byte length prefix — before payload bytes arrive and before `state.inbound.reserve()` runs. Opening `K` connections and sending 4 bytes each pre-allocates `K × 64 MiB`, bypassing `inbound_bytes` and `inbound_messages`.
  - Outgoing peer sockets (`connect_loop`) also attach a `64 MiB` `FrameReader` just to reject any received frame (`"peer sent on an outgoing connection"`), allowing a peer to trigger a 64 MiB allocation with 4 bytes.
- **JS (`src/net/stream.js`, `src/net/transport.js`, `src/net/tcpcluster.js`):**
  - `listenFrames` sets no `server.maxConnections`, allowing unbounded accepted connections in `Transport._sockets` / `_socketWaits`.
  - `TcpCluster._start` delivers accepted frames in flowing mode with no transport-layer inbound byte or message budget (unlike Rust's `inbound_bytes = 128 MiB` / `inbound_messages = 64`).
  - Outgoing sockets also accept up to `64 MiB` in `FrameSocket.parts` before rejecting unexpected incoming data.

## 2. Permanent `BytesMut` high-water retention in Rust `FrameReader`
- **Rust (`rust/src/net/tcp.rs`, `rust/src/net/tcpcluster.rs`):**
  - `FramedRead<R, LengthDelimitedCodec>` never shrinks its internal `BytesMut`. After one large frame (e.g. 64–128 MiB), that connection retains ≥128 MiB capacity for its lifetime (or pins the full 128 MiB `Arc` slab whenever a small subsequent frame is still referenced downstream).
  - Compare JS `FrameSocket` (resets `this.parts = []` per frame) and Linux `ShmemEndpoint::take_frame` (`std::mem::take`).

## 4. macOS `iceoryx2` dynamic SHM pool amplification & buffer-size mismatch
- **Rust macOS (`rust/src/net/iceoryx.rs`, `rust/src/net/ipc.rs`):**
  - `subscriber_max_buffer_size(32)` + `AllocationStrategy::PowerOfTwo` creates `34` buckets and resizes SHM to `(frame_len + header).next_power_of_two() * 34` without ever shrinking (16 MiB frame → ~1.06 GiB per direction; 128 MiB frame → ~8.5 GiB per direction).
  - `IpcOptions.max_queued_messages` defaults to `64` while `subscriber_max_buffer_size` is `32` (`enable_safe_overflow(false)`), so >32 queued frames break the pipe instead of applying backpressure.
  - `iceoryx.rs` also omits the `<= u32::MAX` upper check on `max_frame_bytes` (present in `tcp.rs` and `shmem.rs`).

## 7. JS `FrameSocket` lacks `maxQueuedMessages` + 1 GiB readable `objectMode` buffer
- **JS (`src/net/stream.js`):**
  - `frameOptions` / `canSend` / `write` only enforce `maxQueuedBytes` (`128 MiB` default, or `FT_MAX_QUEUED_BYTES`) with no `maxQueuedMessages` cap (unlike Rust's `64`-message limit). Against a stalled peer, tiny frames can queue tens of millions of Node `WriteReq` closures (~5+ GiB V8 heap) before `queuedBytes` trips.
  - `FrameSocket` uses `objectMode: true` with Node's default `readableHighWaterMark = 16` objects, allowing up to `16 × 64 MiB = 1 GiB` of complete frames to buffer inside one paused socket.
