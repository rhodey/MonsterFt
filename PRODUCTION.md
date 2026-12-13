# MonsterFt Production Guide

## 1. Configuration

### Optimized for: 100 GB DB2 Cluster

Each node stores two SQLite database types: **DB1** (three copies, one per `Proc`, holding Raft logs and protocol metadata) and **DB2** (one copy in `Apply`, holding application state). This example assumes a 100 GiB DB2 (`26,214,400` 4 KiB pages), private AWS/NVMe networking (10–25 Gbps within an AZ, < 1 ms Multi-AZ RTT), and **10,000 CMD/s** (`100` batches/s × `100` CMDs/batch, generating up to `200` Raft log entries/s):

```rust
// Rust configuration (monsterft::{proc, engine, gate, repair, supervisor})
let mut proc_opts = monsterft::proc::Options::default();
proc_opts.protocol.election_timeout = 1_500; // 3_000 for higher-RTT Multi-AZ; rpc_timeout = 0.3x, retryms = 0.1x
proc_opts.protocol.append_timeout = 5_000;   // tolerate brief stalls without spurious client timeouts
proc_opts.protocol.keep = Some(monsterft::engine::Retention {
    target: 360_000,                         // 30-60 min of Raft log at 100-200 entries/s (~10.8 GiB across 3 Procs)
    trigger: 370_000,                        // prune 10,000 entries every ~50-100 s
});
proc_opts.protocol.scrub = Some(monsterft::engine::Scrub {
    pages: 2_048,                            // 8 MiB/scrub; 12,800 scrubs x 13 s ≈ 46.2 h full cycle (~630 KiB/s)
    interval_cmd: 0,                         // disable CMD trigger (at 100 batches/s, default 100 would scrub every 1 s)
    interval_ms: 13_000,
});
proc_opts.protocol.repair = monsterft::repair::types::RepairOptions {
    pages: 1_024,                            // 4 MiB/group -> 25,600 groups (400 KiB hash list); ~10-20 ms per RPC
    timeout: 900_000,                        // 15 min: full 100 GiB rebuild (~4-7 min xfer + hash + integrity_check)
};

let gate_opts = monsterft::gate::GateOptions {
    tick_interval: Duration::from_millis(10),
    local_timeout: Duration::from_millis(1_000),
    apply_timeout: Some(Duration::from_millis(10_000)), // 2 x append_timeout
    ..Default::default()
};

let supervisor_opts = monsterft::supervisor::SupervisorOptions {
    restart_delay: Duration::from_millis(1_000),
    startup_timeout: Duration::from_secs(10),
    ..Default::default()
};
```

Sizing notes for 100 GB DB2 at 10,000 CMD/s (`100` batches/s × `100` CMDs/batch):
- **Repair inventory & RPC budget:** `repair.pages = 1_024` yields `25,600` groups × 16 B (`400 KiB`), well below the `64 MiB` `FT_MAX_FRAME_BYTES` ceiling. Do not push `repair.pages` so high that a single group transfer approaches `rpc_timeout` (`0.3 × election_timeout`, default `450 ms`), or repair RPCs will time out and retry whole groups.
- **Scrub cycle:** Default `scrub.interval_cmd = 100` would trigger a scrub every second at `100` batches/s; setting `interval_cmd = 0` and `interval_ms = 13_000` with `pages = 2_048` decouples scrubbing from traffic bursts, keeps background reads at ≈ `630 KiB/s`, and finishes a full 100 GiB pass (`12,800` scrubs) in ≈ 46.2 hours.
- **WAL growth during repair:** Donors hold a read snapshot until repair finishes or `repair.timeout` expires, pausing WAL checkpointing. At `100` batches/s touching 50–100 dirty 4 KiB pages per batch, a 15-minute (`900 s`) repair pause accumulates ≈ `18–35 GiB` in donor `db2-wal`.
- **Total disk budget:** Each node holds 3 copies of DB1 (`procA`, `procB`, `procC`) + 1 copy of DB2 (`apply`), plus WAL files and repair headroom. At ≈ 200 B/CMD (≈ 20 KiB per 100-CMD batch; ≈ 10 KiB average entry with unpaired SYNCs), `keep.target = 360_000` is ≈ `10.8 GiB` across all three Procs, retains 30–60 minutes of Raft history before `Code::RepairOutside`, and puts per-node local NVMe sizing at **160–200 GiB** (`100 GiB` DB2 + `≈ 10.8 GiB` DB1 + up to `≈ 35 GiB` repair WAL + safety margin).

---

### Option Reference

#### `engine::Options`

| Option | Default | Notes |
| --- | --- | --- |
| `quorum` | Majority (`floor(N/2)+1`) | Custom quorum size. |
| `election_timeout` | `1,500` ms | Min `10` ms. Derives `rpc_timeout = 0.3 × election_timeout` and `retryms = max(2, 0.1 × election_timeout)`. Raise when cross-AZ RTT is high or GC/IO pauses cause spurious elections. |
| `append_timeout` | `1,500` ms | Total caller wait for `Gate::append()` / `Gate::append_batch()` and Raft replication. Timing out does **not** cancel in-flight execution, and retried forwarded commands can execute twice — make commands idempotent. |
| `keep.target` | `100,000` | Entries kept after pruning (`>= 2`, or `0` in `Some(Retention { target: 0, .. })` / `None` to disable retention and ignore `trigger`). |
| `keep.trigger` | `102,000` | Prune threshold; must be strictly greater than `target` when enabled. |
| `scrub.pages` | `1,024` | DB2 pages hashed per scrub step (`0` / `None` disables scrubbing and ignores both intervals). |
| `scrub.interval_cmd` | `100` | Application CMD batches between scrubs (`0` disables command trigger). |
| `scrub.interval_ms` | `30,000` ms | Milliseconds between scrubs (`0` disables timer trigger). At least one interval must be positive when `pages > 0`. |
| `repair.pages` | `256` | Pages per DB2 hash/transfer group and DB1 donation batch (`0` disables repair). |
| `repair.timeout` | `600,000` ms | Total wall-clock budget per repair attempt; retries do not extend it (`0` disables repair). Both `pages` and `timeout` must be positive or both `0`. |
| `rpc_max` | `FT_RPL_MAX` (`1,024`) | Max log entries per `append` replication RPC. Explicit value overrides `FT_RPL_MAX`. |
| `rpc_max_bytes` | `FT_RPL_MAX_BYTES` (`32 MiB`) | Max entry payload bytes per `append` RPC. Explicit value overrides `FT_RPL_MAX_BYTES`. |

#### `proc::Options`

| Option | Default | Notes |
| --- | --- | --- |
| `protocol` | `engine::Options::default()` | Raft, replication, retention, scrub, and repair options. |
| `local_timeout` | `1,000` ms | Local IPC/ack timeout between `Gate` and `proc*`. |
| `iter_step` | `1,024` | Max SQLite entries read per replication scan step. |

#### `gate::GateOptions`

| Option | Default | Notes |
| --- | --- | --- |
| `tick_interval` | `10` ms | Protocol clock cadence. |
| `local_timeout` | `1,000` ms | Handshake/local RPC deadline to workers (`procA`/`B`/`C`, `apply`). |
| `apply_timeout` | `None` (`2 × append_timeout`) | Local `apply` execution watchdog; defaults to twice Proc's resolved `append_timeout`. |
| `mailbox_capacity` | `FT_MAILBOX_CAPACITY` (`1,024`) | Pending message queue bound on `Gate`. Explicit value overrides `FT_MAILBOX_CAPACITY`. |
| `before_repair` | `None` (`true`) | Hook running after old DB owners exit; return `Ok(false)` to block automatic repair and keep the node stopped (useful for alerting or rate-limiting large rebuilds). |

#### `supervisor::SupervisorOptions`

| Option | Default | Notes |
| --- | --- | --- |
| `restart_delay` | `1,000` ms | Backoff between supervision restart attempts. |
| `startup_timeout` | `5,000` ms | Maximum wait for `Gate` + all 4 workers to open cleanly; raise if opening large DBs or cold caches takes > 5 s. |

#### `net::tcpcluster::TcpOptions`

| Option | Default | Notes |
| --- | --- | --- |
| `bind_host` | `0.0.0.0` | Listen address for incoming peer connections. |
| `reconnect_delay` | `250` ms | Delay before reconnecting a closed outgoing peer socket. |
| `connect_timeout` | `5,000` ms | Outbound TCP connect timeout per attempt. |
| `frames.max_frame_bytes` | `FT_MAX_FRAME_BYTES` (`64 MiB`) | Maximum single encoded frame size. |
| `frames.max_queued_bytes` | `FT_MAX_QUEUED_BYTES` (`128 MiB`) | Outbound queued byte limit per peer connection (worst-case total `(N - 1) × limit`). |
| `frames.max_queued_messages` | `FT_NET_MAX_QUEUED_MESSAGES` (`64`) | Outbound queued frame count limit per peer connection. |
| `inbound_bytes` | `128 MiB` (`FT_MAX_QUEUED_BYTES`) | Shared inbound byte budget across all accepted peer sockets waiting for `recv()` (must be `>= max_frame_bytes + 4`). |
| `inbound_messages` | `64` (`FT_NET_MAX_QUEUED_MESSAGES`) | Shared inbound channel capacity for decoded frames waiting for `recv()`. |

#### `net::ipc::IpcOptions`

| Option | Default | Notes |
| --- | --- | --- |
| `namespace` | `None` | Named IPC directory and prefix (macOS `iceoryx2` only; unused on Linux `shmem-ipc`). |
| `max_frame_bytes` | `FT_MAX_FRAME_BYTES` (`64 MiB`) | Maximum single encoded IPC frame size. |
| `max_queued_bytes` | `FT_MAX_QUEUED_BYTES` (`128 MiB`) | Queued byte limit per IPC endpoint. |
| `max_queued_messages` | `FT_NET_MAX_QUEUED_MESSAGES` (`64`) | Queued frame count limit per IPC endpoint. |

---

## 2. Environment Variables

All `FT_*` integer variables must be positive integers (`>= 1`), except `FT_IPC_POLL_US` which accepts `>= 0`.

| Variable | Default | Scope | Description |
| --- | --- | --- | --- |
| `FT_MAX_FRAME_BYTES` | `67,108,864` (`64 MiB`) | Runtime | Maximum wire/IPC frame size in bytes (must exceed hash trailer and stay `<= u32::MAX`). |
| `FT_MAX_QUEUED_BYTES` | `max(128 MiB, 2 × FT_MAX_FRAME_BYTES)` | Runtime | Per-peer outbound TCP queue byte limit (`FrameOptions` / `TcpOptions` / `IpcOptions`). Total worst-case buffering across `N` peers is `(N - 1) × limit`. |
| `FT_NET_MAX_QUEUED_MESSAGES` | `64` | Runtime | Per-peer outbound queued message limit. |
| `FT_NET_MAX_CONNECTIONS` | `64` | Runtime | Maximum concurrent inbound TCP connections accepted per node. |
| `FT_NET_BODY_TIMEOUT_MS` | `10,000` | Runtime | Maximum milliseconds to receive a frame body once its 4-byte length header has started arriving. |
| `FT_MAILBOX_CAPACITY` | `1,024` | Runtime | Default `Gate` mailbox capacity (overridden by explicit `GateOptions::mailbox_capacity`). |
| `FT_MAX_WAITERS` | `1,024` | Runtime | Maximum concurrent `await_event()` / `await_leader()` waiters on `Gate`. |
| `FT_MAX_COMMANDS` | `1,024` | Runtime | Maximum queued pending commands in `Engine` (`Code::RepairBusy` / capacity rejection above limit). |
| `FT_MAX_REQUESTS` | `1,024` | Runtime | Maximum concurrent in-flight Raft/replication requests tracked by `Engine`. |
| `FT_RPL_MAX` | `1,024` | Runtime | Default `engine::Options::rpc_max` (overridden by explicit `engine::Options`). |
| `FT_RPL_MAX_BYTES` | `33,554,432` (`32 MiB`) | Runtime | Default `engine::Options::rpc_max_bytes` (overridden by explicit `engine::Options`). |
| `FT_IPC_POLL_US` | `0` | Linux `shmem-ipc` | Cooperative reply poll window in microseconds before sleeping (set e.g. `FT_IPC_POLL_US=60` for low-latency Linux runs). |
| `LIBSQLITE3_FLAGS` | `"SQLITE_ENABLE_DBPAGE_VTAB SQLITE_DEFAULT_DEFENSIVE"` | Build (`.cargo/config.toml`) | Required compile-time flags for `libsqlite3-sys` so SQLite exposes the `sqlite_dbpage` virtual table for online repair. |

---

## 3. Events

Wire diagnostics and protocol events across every running component:

```rust
let _ = supervisor.on_open(|gate| {
    let _ = gate.on(EventKind::Change, |ev| { /* inspect leader, term, followers */ });
    let _ = gate.on_warn(|err| eprintln!("gate warn: {err:?}"));
    let _ = gate.on_error(|err| eprintln!("gate error: {err:?}"));
})?;
let _ = supervisor.on_error(|err| eprintln!("supervisor error: {err:?}"));

// Listener methods return a ListenerId; pass it to `.off(id)` to unsubscribe.
```

| Emitter | Event / Hook | Payload / Meaning |
| --- | --- | --- |
| `Gate` | `GateEvent::Change(Status)` | Emitted on role/leader/term/follower changes: `Status { state, leader, term, seq, commit_seq, commit_term, followers }`. |
| `Gate` | `GateEvent::Commit(Seq)` | Committed Raft log index advanced (`Seq`). |
| `Gate` | `GateEvent::Cmd { cmd_seq, cmd_count }` | Application batch committed (`cmd_count == 0` marks an internal protocol command such as scrub/repair). |
| `Gate` | `GateEvent::Sync { ... }` | Result of command/scrub quorum verification: `cmd_seq`, `sync_seq`, `quorum`, `agree`, `disagree`, and `outcomes` (`Some(Vec<Outcome>)` when quorum agrees with this node; `None` otherwise). |
| `Gate` | `on_warn`, `on_error`, `GateEvent::Close` | Non-fatal transport/protocol warnings, fatal node errors (`Error::code`), and `Gate` shutdown. |
| `Proc` / `Apply` (`diagnostics`) | `on_warn`, `on_error`, `on_close` | Per-worker diagnostics (`proc.diagnostics` / `apply.diagnostics`), e.g., local SQLite errors or generation conflicts. |
| `TcpCluster` | `on_warn`, `on_error` | Connection/framing drops (`io::Error` via `on_warn`) and socket/listener failures (`io::Error` via `on_error`). |
| `Supervisor` | `on_open`, `on_error`, `on_close` | New supervised `&Gate` ready, supervision/repair failure, and permanent stop. |

---

## 4. Final Notes

- **End-to-end application checksums:** Because `Gate` and callers sit outside 3-`Proc` redundancy, attach a checksum to commands before `Gate::append()` / `Gate::append_batch()`, verify it in `Apply` before writing DB2, and checksum `Apply` return values so callers can detect bit-flips across the `Gate`/client boundary.
- **Allocator (`tikv-jemallocator`):** On Linux, the `monsterft` library crate stays allocator-agnostic, while production binaries benefit from using `tikv-jemallocator` instead of the default system allocator. See [rust/bench/README.md](rust/bench/README.md) for the exact allocator flags and benchmark details.
