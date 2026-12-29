# Working on MonsterFt Rust

See [README.md](README.md) for running examples. The [JS implementation](../src/)
is the behavioral reference; read its [review notes](../doc/) before reporting
findings. Preserve its simplifications and accepted limitations; avoid extra
guards or protocol machinery without a concrete need. Rust supports Linux and
macOS; mixed JS/Rust clusters, migration, and MonsterVfs integration are out of scope.

## Architecture

Components own their state on current-thread Tokio loops; listeners need neither
`Send` nor `Sync`. `example1/` uses owner threads; `example2/` and `example3/`
use four children with Gate and Supervisor in the parent.

- `gate` orders inputs, supplies a shared protocol clock, checks two-Proc
  agreement, and exposes command results and events.
- `proc` owns one DB1 copy. `engine`, `raft`, `monster`, and `executor` run the
  synchronous protocol; `startup`, `storage`, `log`, `generation`, and
  `repair/scrub_db1` handle durable state, generation guards, logical local
  reconciliation, and background DB1 scrubbing.
- `apply` owns normal DB2 writes and its scrub/repair snapshot reads. Application
  callbacks may be sync or async; changes commit with their receipt.
- `repair/` contains committed DB2 scrub scheduling, background local DB1
  scrubbing, donor coordination, logical DB1 / physical DB2 readers, and target
  installation.
- `supervisor` cleans up and reaps old owners before restart or an approved repair
  attempt. A lifetime pipe signals parent loss; blocked children still need
  termination. The protocol handles command replay.
- `net` carries unchanged frames: TCP between nodes, shmem-ipc on Linux and
  iceoryx2 on macOS locally. Send callbacks synchronously enqueue; they must not
  block or recursively invoke receivers. Cluster transport may drop frames;
  local transport failure stops the attempt.

## Rules to preserve

- Each Proc processes an ordered input, continuations, and timers in one guarded
  DB1 transaction, bumping `monsterft_meta.rev` and committing before
  publication. A supplies payloads; B supplies the full 16-byte checksum. Gate
  verifies the entire output list before releasing it or dispatching the next
  input.
- Keep time, randomness, iteration, encoding, and application execution
  deterministic. Preserve checked sequence arithmetic and captured event values;
  compare final state once per input for `change`.
- DB1 reconciliation uses `raft_log` hash chaining (`prev_hash`, `entry_hash`),
  metadata row hashes (`raft_election.row_hash`, `monsterft_meta.row_hash`),
  monotonic `monsterft_meta.rev`, and logical 2-Proc selection (same-`rev`
  match, adjacent `|revA - revB| == 1` roll-forward, or single-survivor atomic
  heal). Preserve generation guards, WAL/FULL, and receipt recovery without
  replaying already committed application work.
- Background local DB1 scrubbing (`Db1Scrubber`) uses a dedicated read-only
  connection with `busy_timeout = 0` and `PRAGMA shrink_memory` (no
  `PRAGMA integrity_check`, no new user config options). On corruption it writes
  a `.corrupt` hint file, sends `db1_scrub_error` to Gate, and triggers full
  logical verification on restart so a single corrupt DB1 heals locally.
- Keep one unresolved CMD at a time. Pair SYNC with the next queued CMD as separate
  log entries in one append transaction; apply SYNC first and preserve drain,
  retention, and repair fences.
- Apply callbacks stay inside the library transaction. If SQLite ends it,
  propagate the error without further SQL. Ordinary item errors roll back their
  savepoint, while corruption-class SQLite errors promote to `REPAIR_CORRUPT`.
  Patchsets are hashed, never applied; local backtraces stay out of digests.
- Repair fences commit before notification. Procs report repair errors and remain
  inert with watchdogs and cleanup available; Gate coordinates shutdown after
  both agree. Startup or runtime storage corruption (`LOG_CORRUPT`,
  `MONSTER_CORRUPT`, `FS_ERROR`, corruption-class `SQLITE_ERROR`, and non-busy/
  locked startup `SQLITE_ERROR`, including donor self-read corruption) promotes
  to `REPAIR_CORRUPT` without a stored fence; startup BUSY/LOCKED errors use
  ordinary restart, not repair.
- Repair writes affect only the offline target. Pin snapshots at committed
  `repair_begin`, validate installed DB1/DB2 before activation (reporting
  `REPAIR_FAILED` on format or verification mismatches), and retain the durable
  marker until validation succeeds. Preserve session/term checks, echoed vote
  coordinates, and total deadlines that retries cannot extend.
- Preserve error-code boundaries (`ARGUMENT_ILLEGAL` for public APIs, constructors,
  and env vars; `RPC_ILLEGAL` at receive boundaries; `RAFT_ILLEGAL` and
  `MONSTER_ILLEGAL` for internal invariants) and best-effort fatal `ERR` replies
  from owners (after closing storage and before local error listeners run). Keep
  queues, mailboxes, buffers, and retries strictly bounded (`FT_*` / `FT_NET_*`
  env overrides); Gate rejects or fatals on saturation rather than exceeding
  mailbox capacity.
- Gate admits operations when called. Dropping a result future stops waiting,
  not execution. Timeouts do not undo effects or make retries safe. Preserve the
  JS limitations around duplicate forwarding and retention/backtracking.

## Development

Keep tests under `test/`, registered in `Cargo.toml`. Use focused regressions,
then formatting, Clippy, the full suite, all three examples, and supervised
failure tests (`test/supervised_fault_smoke.py --no-build`) for runtime changes.
[CI](../.github/workflows/rust.yml) lists the full checks. Run the JS reference
suite via `npm run testnix` (using [../nix/run.sh](../nix/run.sh)) so SQLite
`sqlite_dbpage` is enabled. Isolate test databases and IPC resources; prefer
deterministic fault injection over timing thresholds. See
[README.md](README.md#tests) and [bench/README.md](bench/README.md) for commands.
Keep dependencies pinned, README introductory, and review notes focused on what
functions do and their accepted or deferred findings.
