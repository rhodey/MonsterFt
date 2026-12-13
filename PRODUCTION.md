# MonsterFt Production Guide

## 1. Configuration

### Example: 100 GB DB2 Cluster

Assumes 4 KiB SQLite pages (`26,214,400` pages for 100 GiB), private AWS/NVMe networking (10–25 Gbps within an AZ, < 1 ms Multi-AZ RTT), and **10,000 CMD/s** (`100` batches/s × `100` CMDs/batch, generating up to `200` Raft log entries/s):

```rust
// Rust configuration (monsterft::{proc, engine, gate, repair, supervisor})
let mut proc_opts = monsterft::proc::Options::default();
proc_opts.protocol.election_timeout = 1_500; // 3_000 for higher-RTT Multi-AZ; rpcTimeout = 0.3x, retry = 0.1x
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
- **Repair inventory & RPC budget:** `repair.pages = 1_024` yields `25,600` groups × 16 B (`400 KiB`), well below the `64 MiB` `FT_MAX_FRAME_BYTES` ceiling. Do not push `repair.pages` so high that a single group transfer approaches `rpcTimeout` (`0.3 × election_timeout`, default `450 ms`), or repair RPCs will time out and retry whole groups.
- **Scrub cycle:** Default `scrub.interval_cmd = 100` would trigger a scrub every second at `100` batches/s; setting `interval_cmd = 0` and `interval_ms = 13_000` with `pages = 2_048` decouples scrubbing from traffic bursts, keeps background reads at ≈ `630 KiB/s`, and finishes a full 100 GiB pass (`12,800` scrubs) in ≈ 46.2 hours.
- **WAL growth during repair:** Donors hold a read snapshot until repair finishes or `repair.timeout` expires, pausing WAL checkpointing. At `100` batches/s touching 50–100 dirty 4 KiB pages per batch, a 15-minute (`900 s`) repair pause accumulates ≈ `18–35 GiB` in donor `db2-wal`.
- **Total disk budget:** Each node holds 3 copies of DB1 (`procA`, `procB`, `procC`) + 1 copy of DB2 (`apply`), plus WAL files and repair headroom. At ≈ 200 B/CMD (≈ 20 KiB per 100-CMD batch; ≈ 10 KiB average entry with unpaired SYNCs), `keep.target = 360_000` is ≈ `10.8 GiB` across all three Procs, retains 30–60 minutes of Raft history before `REPAIR_OUTSIDE`, and puts per-node local NVMe sizing at **160–200 GiB** (`100 GiB` DB2 + `≈ 10.8 GiB` DB1 + up to `≈ 35 GiB` repair WAL + safety margin).

---

### Option Reference

#### `MonsterProc` / `proc::Options` + `engine::Options`

| Option (JS / Rust) | Default | Notes |
| --- | --- | --- |
| `electionTimeout` / `protocol.election_timeout` | `1,500` ms | Min `10` ms. Derives `rpcTimeout = 0.3 × electionTimeout` and `retryms = max(2, 0.1 × electionTimeout)`. Raise when cross-AZ RTT is high or GC/IO pauses cause spurious elections. |
| `appendTimeout` / `protocol.append_timeout` | `1,500` ms | Total caller wait for `append()` / `appendBatch()` and Raft replication. Timing out does **not** cancel in-flight execution, and retried forwarded commands can execute twice — make commands idempotent. |
| `localTimeout` / `local_timeout` | `1,000` ms | Local IPC/ack timeout between Gate and `proc*`. |
| `quorum` / `protocol.quorum` | Majority (`floor(N/2)+1`) | Custom quorum size. |
| `rpcMax` / `protocol.rpc_max` | `FT_RPL_MAX` (`1,024`) | Max log entries per `append` replication RPC. Explicit option overrides `FT_RPL_MAX`. |
| `rpcMaxBytes` / `protocol.rpc_max_bytes` | `FT_RPL_MAX_BYTES` (`32 MiB`) | Max entry payload bytes per `append` RPC. Explicit option overrides `FT_RPL_MAX_BYTES`. |
| `iterStepSize` / `iter_step` | `1,024` | Max SQLite entries read per replication scan step. |
| `keepTarget` / `protocol.keep.target` | `100,000` | Entries kept after pruning (`>= 2`, or `0` to disable retention and ignore `keepTrigger`). |
| `keepTrigger` / `protocol.keep.trigger` | `102,000` | Prune threshold; must be strictly greater than `keepTarget` when enabled. |
| `scrubPages` / `protocol.scrub.pages` | `1,024` | DB2 pages hashed per scrub step (`0` disables scrubbing and ignores both intervals). |
| `scrubIntervalCmd` / `protocol.scrub.interval_cmd` | `100` | Application CMD batches between scrubs (`0` disables command trigger). |
| `scrubIntervalMs` / `protocol.scrub.interval_ms` | `30,000` ms | Milliseconds between scrubs (`0` disables timer trigger). At least one interval must be positive when `scrubPages > 0`. |
| `repairPages` / `protocol.repair.pages` | `256` | Pages per DB2 hash/transfer group and DB1 donation batch (`0` disables repair). |
| `repairTimeout` / `protocol.repair.timeout` | `600,000` ms | Total wall-clock budget per repair attempt; retries do not extend it (`0` disables repair). Both repair fields must be positive or both `0`. |

#### `Gate` / `GateOptions`

| Option (JS / Rust) | Default | Notes |
| --- | --- | --- |
| `tickInterval` / `tick_interval` | `10` ms | Protocol clock cadence. |
| `localTimeout` / `local_timeout` | `1,000` ms | Handshake/local RPC deadline to workers (`procA`/`B`/`C`, `apply`). |
| `applyTimeout` / `apply_timeout` | `2 × appendTimeout` | Local `apply` execution watchdog; defaults to twice Proc's resolved `appendTimeout`. |
| `mailboxCapacity` / `mailbox_capacity` | `FT_MAILBOX_CAPACITY` (`1,024`) | Pending message queue bound on Gate. Explicit option overrides `FT_MAILBOX_CAPACITY`. |
| `beforeRepair` / `before_repair` | `None` (`true`) | Runs after old DB owners exit; return `false` to block automatic repair and keep the node stopped (useful for alerting or rate-limiting large rebuilds). |

#### `Supervisor` / `SupervisorOptions`

| Option (JS / Rust) | Default | Notes |
| --- | --- | --- |
| `restartDelay` / `restart_delay` | `1,000` ms | Backoff between supervision restart attempts. |
| `startupTimeout` / `startup_timeout` | `5,000` ms | Maximum wait for `Gate` + all 4 workers to open cleanly; raise if opening large DBs or cold caches takes > 5 s. |

#### `TcpCluster` (`TcpOptions`) & Rust `IpcOptions`

| Option (JS / Rust) | Default | Notes |
| --- | --- | --- |
| `bindHost` / `bind_host` | `0.0.0.0` | Listen address for incoming peer connections. |
| `reconnectDelay` / `reconnect_delay` | `250` ms | Delay before reconnecting a closed outgoing peer socket. |
| `connectTimeout` / `connect_timeout` | `5,000` ms | Outbound TCP connect timeout per attempt. |
| `maxFrameBytes` / `frames.max_frame_bytes` | `FT_MAX_FRAME_BYTES` (`64 MiB`) | Maximum single encoded frame size. |
| `maxQueuedBytes` / `frames.max_queued_bytes` | `FT_MAX_QUEUED_BYTES` (`128 MiB`) | Outbound queued byte limit per peer connection (worst-case total `(N - 1) × limit`). |
| `maxQueuedMessages` / `frames.max_queued_messages` | `FT_NET_MAX_QUEUED_MESSAGES` (`64`) | Outbound queued frame count limit per peer connection. |
| `inbound_bytes` (Rust) | `128 MiB` (`FT_MAX_QUEUED_BYTES`) | Shared inbound byte budget across all accepted peer sockets waiting for `recv()` (must be `>= max_frame_bytes + 4`). |
| `inbound_messages` (Rust) | `64` (`FT_NET_MAX_QUEUED_MESSAGES`) | Shared inbound channel capacity for decoded frames waiting for `recv()`. |
| `IpcOptions` (Rust `net::ipc`) | inherits `TcpOptions` frame limits | `namespace` (macOS iceoryx2 dir/prefix), `max_frame_bytes`, `max_queued_bytes`, `max_queued_messages`. |

---

## 2. Environment Variables

All `FT_*` integer variables must be positive integers (`>= 1`), except `FT_IPC_POLL_US` which accepts `>= 0`.

| Variable | Default | Applies To | Description |
| --- | --- | --- | --- |
| `FT_MAX_FRAME_BYTES` | `67,108,864` (`64 MiB`) | JS & Rust | Maximum wire/IPC frame size in bytes (must exceed hash trailer and stay `<= u32::MAX`). |
| `FT_MAX_QUEUED_BYTES` | `max(128 MiB, 2 × FT_MAX_FRAME_BYTES)` | JS & Rust | Per-peer outbound TCP queue byte limit (`FrameSocket` / `TcpCluster` / `IpcOptions`). Total worst-case buffering across `N` peers is `(N - 1) × limit`. |
| `FT_NET_MAX_QUEUED_MESSAGES` | `64` | JS & Rust | Per-peer outbound queued message limit. |
| `FT_NET_MAX_CONNECTIONS` | `64` | JS & Rust | Maximum concurrent inbound TCP connections accepted per node. |
| `FT_NET_BODY_TIMEOUT_MS` | `10,000` | JS & Rust | Maximum milliseconds to receive a frame body once its 4-byte length header has started arriving. |
| `FT_MAILBOX_CAPACITY` | `1,024` | JS & Rust | Default Gate mailbox capacity (overridden by explicit `Gate` `mailboxCapacity` / `mailbox_capacity`). |
| `FT_MAX_WAITERS` | `1,024` | JS & Rust | Maximum concurrent `awaitEvent()` / `awaitLeader()` waiters on Gate. |
| `FT_MAX_COMMANDS` | `1,024` | JS & Rust | Maximum queued pending commands in MonsterEngine (`REPAIR_BUSY` / capacity rejection above limit). |
| `FT_MAX_REQUESTS` | `1,024` | JS & Rust | Maximum concurrent in-flight Raft/replication requests tracked by MonsterEngine. |
| `FT_RPL_MAX` | `1,024` | JS & Rust | Default `rpcMax` (overridden by explicit `Proc` option). |
| `FT_RPL_MAX_BYTES` | `33,554,432` (`32 MiB`) | JS & Rust | Default `rpcMaxBytes` (overridden by explicit `Proc` option). |
| `FT_IPC_POLL_US` | `0` | Rust (Linux `shmem-ipc`) | Cooperative reply poll window in microseconds before sleeping (set e.g. `FT_IPC_POLL_US=60` for low-latency Linux runs). |
| `LIBSQLITE3_FLAGS` | `"SQLITE_ENABLE_DBPAGE_VTAB SQLITE_DEFAULT_DEFENSIVE"` | Rust build (`.cargo/config.toml`) | Required compile-time flags for `libsqlite3-sys` so SQLite exposes the `sqlite_dbpage` virtual table for online repair. |

Example helper env vars (`example1`/`example2`/`example3` and `nix/run.sh`, not read by the library itself): `MONSTERFT_DATA`, `MONSTERFT_PORT`, `MONSTERFT_HTTP_PORT`, `MONSTERFT_FACT_URL`, `MONSTERFT_NIX_CORES`.

---

## 3. Events

Wire diagnostics and protocol events across every running component:

```rust
// Rust: listener helpers return ListenerId; remove with `.off(id)` before dropping state
let _open_id = supervisor.on_open(|gate| {
    let cid = gate.on(EventKind::Change, |ev| { /* inspect leader, term, followers */ });
    let sid = gate.on(EventKind::Sync, |ev| {
        if let GateEvent::Sync { quorum, disagree, .. } = ev {
            if !quorum || !disagree.is_empty() { /* alert */ }
        }
    });
    let wid = gate.on_warn(|err| eprintln!("gate warn: {err:?}"));
    let eid = gate.on_error(|err| eprintln!("gate error: {err:?}"));
    let _ = (cid, sid, wid, eid);
});
let _sup_err = supervisor.on_error(|err| eprintln!("supervisor error: {err:?}"));
```

| Emitter | Event (JS / Rust) | Payload / Meaning |
| --- | --- | --- |
| `Gate` | `change` / `GateEvent::Change(Status)` | Emitted on role/leader/term/follower changes: `{ state, leader, term, seq, commitSeq/commit_seq, commitTerm/commit_term, followers }`. |
| `Gate` | `commit` / `GateEvent::Commit(Seq)` | Committed Raft log index advanced (`seq`). |
| `Gate` | `cmd` / `GateEvent::Cmd { cmd_seq, cmd_count }` | Application batch committed (`cmdCount === 0` marks an internal protocol command such as scrub/repair). |
| `Gate` | `sync` / `GateEvent::Sync { ... }` | Result of command/scrub quorum verification: `cmdSeq`, `syncSeq`, `quorum`, `agree`, `disagree`, and `outcomes` (verified outcomes when quorum agrees with this node; `null` otherwise). |
| `Gate` | `warn`, `error`, `close` | Non-fatal transport/protocol warnings, fatal node errors (including `Error.code`), and Gate shutdown (`GateEvent::Close`). |
| `Supervisor` | `open`, `error`, `close` | New supervised `Gate` ready (`on_open`), supervision/repair failure (`on_error`), permanent stop (`on_close`). |
| `MonsterProc` / `MonsterApply` | `warn`, `error`, `close` | Per-worker diagnostics (`proc.diagnostics` / `apply.diagnostics` in Rust), e.g., local SQLite errors or generation conflicts. |
| `TcpCluster` / `Transport` | `message` (JS), `warn`, `error` | Inbound cluster frames (`message` in JS transport), connection/framing drops (`warn` — `on_warn`), and socket/listener failures (`error` — `on_error`). |

High-priority alerts to monitor in production:
- `sync` where `quorum` is `false` or `disagree` is non-empty (bit flip, corrupt disk read, or non-deterministic `apply`).
- Unexpected `change` leader transitions or `followers.length < N - 1`.
- Error codes indicating repair activity or failure: `REPAIR_OUTSIDE`, `REPAIR_NO_QUORUM`, `REPAIR_NO_REPL`, `REPAIR_CORRUPT`, `REPAIR_TIMEOUT`, `REPAIR_FAILED`, `REPAIR_BUSY`.

---

## 4. Storage & Rust Performance

- **Filesystem:** Place DB1 and DB2 on local NVMe formatted with `ext4` mounted `noatime`. Avoid network filesystems (such as NFS or EFS) for SQLite WAL/SHM databases.
- **Rust tuning:** On Linux, the `monsterft` library stays allocator-agnostic, while production binaries benefit from `tikv-jemallocator` configured as in [rust/bench/README.md](rust/bench/README.md) (`unprefixed_malloc_on_supported_platforms`, `narenas:1,background_thread:false,dirty_decay_ms:30000,muzzy_decay_ms:30000,tcache_max:262144`), combined with `FT_IPC_POLL_US=60`, `Gate::append_batch`, and multiple outstanding windows.
