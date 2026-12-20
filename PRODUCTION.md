# MonsterFt Production Guide

## 1. Configuration

### How to Optimize: 100 GB DB2

Each node stores two SQLite database types: **DB1** (three copies, one per `Proc`, holding Raft logs and protocol metadata) and **DB2** (one copy in `Apply`, holding application state). The library defaults are already tuned for a **7-node cluster** (recommended for 1 in 100 billion years even across whole-server hardware swaps on unmirrored NVMe; **5-node** clears 1 in 100 billion against transient soft errors & disk bit-rot; see [MODEL.md](MODEL.md)), a 100 GiB DB2 (`26,214,400` 4 KiB pages), private AWS/NVMe networking (10–25 Gbps within an AZ, < 1 ms Multi-AZ RTT), and **10,000 CMD/s** (`100` batches/s × `100` CMDs/batch, generating up to `200` Raft log entries/s):

```rust
// Rust configuration (monsterft::{proc, engine, gate, repair, supervisor})
// All values below match the library defaults for a 100 GiB DB2 baseline.
let mut proc_opts = monsterft::proc::Options::default();
proc_opts.protocol.election_timeout = 1_500; // rpc_timeout = 0.3x, retryms = 0.1x
proc_opts.protocol.append_timeout = 3_000;   // tolerate brief failovers/stalls without spurious client timeouts
proc_opts.protocol.keep = Some(monsterft::engine::Retention {
    target: 400_000,                         // 33.3 min of Raft log at 200 entries/s (~11.2 GiB across 3 Procs)
    trigger: 410_000,                        // prune 10,000 entries every ~50 s (0.02% of batches — outside p99)
});
proc_opts.protocol.scrub = Some(monsterft::engine::Scrub {
    pages: 4_096,                            // 16 MiB/scrub; 6,400 scrubs x 4 s ≈ 7.14 h full cycle (4.0 MiB/s)
    interval_cmd: 0,                         // time-driven only, decoupled from write bursts
    interval_ms: 4_000,
});
proc_opts.protocol.repair = monsterft::repair::types::RepairOptions {
    pages: 1_024,                            // 4 MiB/group -> 25,600 groups (400 KiB hash list); ~16-69 ms per RPC
    timeout: 3_600_000,                      // 60 min: covers idle/active-localized (~3-5 min), idle-full (~11-20 min), and active-uniform-full (~36.3 min)
};

let gate_opts = monsterft::gate::GateOptions {
    tick_interval: Duration::from_millis(10),
    local_timeout: Duration::from_millis(1_000),
    apply_timeout: Some(Duration::from_millis(6_000)),   // default: 2 x append_timeout
    startup_timeout: Some(Duration::from_secs(60)),      // default: 10 x apply_timeout
    ..Default::default()
};

let supervisor_opts = monsterft::supervisor::SupervisorOptions {
    restart_delay: Duration::from_millis(1_000),
    startup_timeout: Duration::from_secs(60),
};
```

Sizing notes for 100 GB DB2 at 10,000 CMD/s (`100` batches/s × `100` CMDs/batch):
- **Repair inventory & RPC budget:** `repair.pages = 1_024` yields `25,600` groups × 16 B (`400 KiB`), well below the `64 MiB` `FT_MAX_FRAME_BYTES` ceiling. Do not push `repair.pages` so high that a single group transfer approaches `rpc_timeout` (`0.3 × election_timeout`, default `450 ms`), or repair RPCs will time out and retry whole groups.
- **Scrub cycle:** The library defaults (`pages = 4_096`, `interval_cmd = 0`, `interval_ms = 4_000`) are already tuned for a 100 GiB DB2 — keeping background reads at a steady `4.0 MiB/s` decoupled from traffic bursts and completing a full 100 GiB pass (`6,400` scrubs) in ≈ `7.14` hours (with `PRAGMA shrink_memory` and Linux `posix_fadvise(POSIX_FADV_DONTNEED)` forcing media readback). For smaller 10 GiB DBs you can dial this down (e.g., `2_048` pages every `10_000` ms = `0.8 MiB/s`); for 1 TiB DBs, raise it (e.g., `16_384` pages every `5_000` ms = `12.8 MiB/s`, ≈ 23 h cycle, or `16_384` pages every `1_000` ms = `64 MiB/s` for 1 in 100B cluster-years). See [MODEL.md](MODEL.md) for the exact 3-node and 5-node numbers.
- **WAL growth during repair:** Donors hold a read snapshot on `DB2` (followers do not pin `DB1`) until repair finishes or `repair.timeout` expires, pausing WAL checkpointing. Measured peak donor `db2-wal` is ≈ `7 GiB` under `active-localized` (`~3.4 min`, `9,238 CMD/s`), ≈ `1.5–16 GiB` under `active-uniform` (`8.1–19.7 min`), and ≈ `12.5 GiB` under `active-uniform-full` (`36.3 min`, `3,128 CMD/s`), with worst-case full rebuilds at high sustained write rates budgeting up to ≈ `35–70 GiB`. Once the repair snapshot closes, the dedicated background `PASSIVE` checkpointer (`FT_WAL_CHECKPOINT_MS`) drains the donor WAL concurrently without blocking `Apply` or `Proc`, and `FT_WAL_JOURNAL_BYTES` (`64 MiB`) truncates the `-wal` file back down after WAL reset.
- **Total disk budget:** Each node holds 3 copies of DB1 (`procA`, `procB`, `procC`) + 1 copy of DB2 (`apply`), plus WAL files and repair headroom. At ≈ 200 B/CMD (≈ 20 KiB per 100-CMD batch; ≈ 10 KiB average entry with SYNCs), `keep.target = 400_000` is ≈ `11.2 GiB` across all three Procs, retains `33.3` minutes of Raft history at `200` entries/s (covering a full 100 GiB rebuild before `Code::RepairNoRepl`), and puts per-node local NVMe sizing at **≈ 200 GiB** (`100 GiB` DB2 + `≈ 11.2 GiB` DB1 + up to `≈ 70 GiB` worst-case full-rebuild WAL + safety margin). A **7-node** cluster clears 11-nines durability directly on single unmirrored NVMe drives without RAID-1; **5-node** deployments needing 11-nines through manual drive swaps should pair with RAID-1 NVMe or replicated cloud volumes.

---

### Option Reference

#### `engine::Options`

| Option | Default | Notes |
| --- | --- | --- |
| `election_timeout` | `1,500` ms | Min `10` ms. Derives `rpc_timeout = 0.3 × election_timeout` and `retryms = max(2, 0.1 × election_timeout)`. |
| `append_timeout` | `3,000` ms | Total caller wait for `Gate::append()` / `Gate::append_batch()` and Raft replication. Timing out does **not** cancel in-flight execution. |
| `keep.target` | `400,000` | Entries kept after pruning. `None` to disable retention. |
| `keep.trigger` | `410,000` | Prune threshold; must be strictly greater than `target` when enabled. |
| `scrub.pages` | `4,096` | DB2 pages hashed per scrub step (`0` / `None` disables scrubbing and ignores both intervals). |
| `scrub.interval_cmd` | `0` | Application CMD batches between scrubs (`0` disables command trigger; default is time-driven only). |
| `scrub.interval_ms` | `4,000` ms | Milliseconds between scrubs (`0` disables timer trigger). |
| `repair.pages` | `1,024` | Pages per DB2 hash/transfer group and DB1 donation batch (`0` disables repair). |
| `repair.timeout` | `3,600,000` ms | Total wall-clock budget per repair attempt (`0` disables repair). |
| `rpc_max` | `1,024` | Max log entries per replication RPC. |
| `rpc_max_bytes` | `32 MiB` | Max bytes per replication RPC. |

#### `proc::Options`

| Option | Default | Notes |
| --- | --- | --- |
| `protocol` | `engine::Options::default()` | From the above table. |
| `local_timeout` | `1,000` ms | Local IPC/ack timeout between `Gate` and `Proc*`. |
| `iter_step` | `1,024` | Max SQLite entries read per replication scan step. |

#### `gate::GateOptions`

| Option | Default | Notes |
| --- | --- | --- |
| `tick_interval` | `10` ms | Protocol clock cadence. Drives timers. Not throughput. |
| `local_timeout` | `1,000` ms | Handshake/local RPC deadline to workers (`procA`/`B`/`C`, `apply`). |
| `apply_timeout` | `None` (`2 × append_timeout`) | Local `apply` execution watchdog; defaults to twice Proc's resolved `append_timeout`. |
| `startup_timeout` | `None` (`10 × apply_timeout`) | Local DB startup deadline (`open`, `capture`, `adopt`, `reconcile`, `close`). |
| `before_repair` | `None` (`true`) | Return `Ok(false)` to block automatic repair and keep the node stopped. |

#### `net::tcpcluster::TcpOptions`

| Option | Default | Notes |
| --- | --- | --- |
| `bind_host` | `0.0.0.0` | Listen address for incoming peer connections. |
| `reconnect_delay` | `250` ms | Delay before reconnecting a closed outgoing peer socket. |
| `connect_timeout` | `5,000` ms | Outbound TCP connect timeout per attempt. |
| `frames.max_frame_bytes` | `FT_MAX_FRAME_BYTES` (`64 MiB`) | Maximum single encoded frame size. |
| `frames.max_queued_bytes` | `max(128 MiB, 2 × max_frame_bytes)` | Outbound queued byte limit per peer connection (worst-case total `(N - 1) × limit`). |
| `frames.max_queued_messages` | `64` | Outbound queued frame count limit per peer connection. |
| `inbound_bytes` | `max(128 MiB, 2 × max_frame_bytes)` | Shared inbound byte budget across all accepted peer sockets waiting for `recv()` (must be `>= max_frame_bytes + 8`). |
| `inbound_messages` | `64` | Shared inbound channel capacity for decoded frames waiting for `recv()`. |

#### `net::ipc::IpcOptions`

| Option | Default | Notes |
| --- | --- | --- |
| `namespace` | `None` | Named IPC directory and prefix (macOS `iceoryx2` only; unused on Linux `shmem-ipc`). |
| `max_frame_bytes` | `FT_MAX_FRAME_BYTES` (`64 MiB`) | Maximum single encoded IPC frame size. |
| `max_queued_bytes` | `max(128 MiB, 2 × max_frame_bytes)` | Queued byte limit per IPC endpoint. |
| `max_queued_messages` | `64` | Queued frame count limit per IPC endpoint. |

#### `supervisor::SupervisorOptions`

| Option | Default | Notes |
| --- | --- | --- |
| `restart_delay` | `1,000` ms | Backoff between supervision restart attempts. |
| `startup_timeout` | `60,000` ms | Maximum wait for `Gate` + all 4 workers to open cleanly. |

---

## 2. Environment Variables

Environment variables cover defaults kept out of the main option structs.

| Variable | Default | Scope | Description |
| --- | --- | --- | --- |
| `FT_FIRST_EVER` | `0` | `Gate` | Set to `1` only on first-ever node boot. then `0` even when all node-local DB1 and DB2 are gone. |
| `FT_MAX_FRAME_BYTES` | `67,108,864` (`64 MiB`) | Wire | Maximum wire/IPC frame size in bytes. |
| `FT_NET_MAX_CONNECTIONS` | `64` | `TcpCluster` | Maximum concurrent inbound TCP connections accepted per node. |
| `FT_NET_BODY_TIMEOUT_MS` | `10,000` | `TcpCluster` | Per-read idle timeout in milliseconds while receiving a TCP frame body after its 8-byte checksummed header has been read. |
| `FT_MAX_INBOX` | `1,024` | `Gate` | Maximum pending messages and client operations queued on `Gate`. |
| `FT_MAX_WAITERS` | `1,024` | `Gate` | Maximum concurrent `await_event()` / `await_leader()` waiters on `Gate`. |
| `FT_MAX_COMMANDS` | `1,024` | `Engine` | Maximum queued pending commands in `Engine` (`Code::SendError` capacity rejection above limit). |
| `FT_MAX_REQUESTS` | `1,024` | `Engine` | Maximum concurrent in-flight Raft/replication requests tracked by `Engine`. |
| `FT_IPC_POLL_US` | `0` | Linux `shmem-ipc` | Cooperative reply poll window in microseconds before sleeping (set e.g. `FT_IPC_POLL_US=60` for low-latency Linux). |
| `FT_WAL_CHECKPOINT_MS` | `1,000` | `Proc` / `Apply` | Background `PRAGMA wal_checkpoint(PASSIVE)` cadence in milliseconds. |
| `FT_WAL_JOURNAL_BYTES` | `67,108,864` (`64 MiB`) | `Proc` / `Apply` | SQLite `PRAGMA journal_size_limit` in bytes; allows `-wal` to grow freely during pinned repair snapshots and truncates it back after checkpoint reset. |

---

## 3. Events

| Emitter | Event / Hook | Payload / Meaning |
| --- | --- | --- |
| `Gate` | `GateEvent::Change(Status)` | Emitted on role/leader/term/follower changes: `Status { state, leader, term, seq, commit_seq, commit_term, followers }`. |
| `Gate` | `GateEvent::Commit(Seq)` | Committed Raft log index advanced (`Seq`). |
| `Gate` | `GateEvent::Cmd { cmd_seq, cmd_count }` | Application batch committed (`cmd_count == 0` marks an internal protocol command such as scrub/repair). |
| `Gate` | `GateEvent::Sync { ... }` | Result of command/scrub quorum verification: `cmd_seq`, `sync_seq`, `quorum`, `agree`, `disagree`, and `outcomes` (`Some(Vec<Outcome>)` when quorum agrees with this node; `None` otherwise). |
| `Gate` | `on_warn`, `on_error`, `GateEvent::Close` | Non-fatal transport/protocol warnings, fatal node errors (`Error::code`), and `Gate` shutdown. |
| `Proc` / `Apply` | `on_warn`, `on_error`, `on_close` | Per-worker warnings and errors (see [rust/example2/](rust/example2/)). |
| `TcpCluster` | `on_warn`, `on_error` | Connection/framing drops (`io::Error` via `on_warn`) and socket/listener failures (`io::Error` via `on_error`). |
| `Supervisor` | `on_open`, `on_error`, `on_close` | New supervised `&Gate` ready, supervision/repair failure, and permanent stop. |

---

## 4. Final Notes

- **Application checksums:** If you're really serious you'll choose to checksum your commands before they're sent from their source to `Gate` where they are appended, and have your `Apply` callback verify the input checksum and add a checksum to return values too. This library protects commands once appended, but what happens before `Gate`, and on return values handed back to your caller, is outside our control.
- **Application errors:** If your `apply()` function catches errors instead of letting them reject commands: check for `db.isTransaction === true` (JS) and `db.is_autocommit() == false` (Rust) in the catch code path and don't try to use the SQLite connection further within that apply step if the condition is not met. This is something you'd return an HTTP 500 for, for example, and MonsterFt will handle it at a higher level.
- **4-physical-core CPU pinning (Linux):** To isolate `procA`, `procB`, `procC`, and `Gate` against deterministic single-core CPU ("mercurial core") defects, pin each of those four processes to a distinct physical core (never SMT/Hyper-Threading siblings of the same core), and keep the Hardened User Contract's output-CRC consumer off `Gate`'s core (on a remote client, sharing a `Proc` core, or on a separate core). See [MODEL.md](MODEL.md) for details.
- **Allocator (`tikv-jemallocator`):** On Linux the `monsterft` library stays allocator-agnostic. We've found that production binaries benefit with `tikv-jemallocator`. See [rust/bench/README.md](rust/bench/README.md) for exact allocator flags and details.
