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

- `gate` orders inputs, supplies a shared protocol clock, checks three-Proc
  agreement, and exposes command results and events.
- `proc` owns one DB1 copy. `engine`, `raft`, `monster`, and `executor` run the
  synchronous protocol; `startup`, `storage`, `log`, `generation`, and `dbpage`
  handle durable state, generation guards, and local reconciliation.
- `apply` owns normal DB2 writes and its scrub/repair snapshot reads. Application
  callbacks may be sync or async; changes commit with their receipt.
- `repair/` contains committed scrub scheduling, donor coordination, DB1/DB2
  readers, and target installation.
- `supervisor` cleans up and reaps old owners before restart or an approved repair
  attempt. A lifetime pipe signals parent loss; blocked children still need
  termination. The protocol handles command replay.
- `net` carries unchanged frames: TCP between nodes, shmem-ipc on Linux and
  iceoryx2 on macOS locally. Send callbacks synchronously enqueue; they must not
  block or recursively invoke receivers. Cluster transport may drop frames;
  local transport failure stops the attempt.

## Rules to preserve

- Each Proc processes an ordered input, continuations, and timers in one guarded
  DB1 transaction, committing before publication. A supplies payloads; B/C supply
  complementary checksum halves. Gate verifies the entire output list before
  releasing it or dispatching the next input.
- Keep time, randomness, iteration, encoding, and application execution
  deterministic. Preserve checked sequence arithmetic and captured event values;
  compare final state once per input for `change`.
- DB1 reconciliation uses each Proc's independent page selection and captured
  donor snapshot. Preserve canonical DBPAGE views, generation guards, WAL/FULL,
  and receipt recovery without replaying already committed application work.
- Keep one unresolved CMD at a time. Pair SYNC with the next queued CMD as separate
  log entries in one append transaction; apply SYNC first and preserve drain,
  retention, and repair fences.
- Apply callbacks stay inside the library transaction. If SQLite ends it,
  propagate the error without further SQL. Ordinary item errors roll back their
  savepoint. Patchsets are hashed, never applied; local backtraces stay out of digests.
- Repair fences commit before notification. Procs report repair errors and remain
  inert with watchdogs and cleanup available; Gate coordinates shutdown after
  all three agree. Startup BUSY/LOCKED errors use ordinary restart, not repair.
- Repair writes affect only the offline target. Pin snapshots at committed
  `repair_begin`, validate installed DB1/DB2 before activation, and retain the
  durable marker until validation succeeds. Preserve session/term checks,
  echoed vote coordinates, and total deadlines that retries cannot extend.
- Gate admits operations when called. Dropping a result future stops waiting,
  not execution. Timeouts do not undo effects or make retries safe. Preserve the
  JS limitations around duplicate forwarding and retention/backtracking.

## Development

Keep tests under `test/`, registered in `Cargo.toml`. Use focused regressions,
then formatting, Clippy, the full suite, and all three examples for runtime changes.
[CI](../.github/workflows/rust.yml) lists the full checks. Isolate test databases
and IPC resources; prefer deterministic fault injection over timing thresholds.
See [test/README.md](test/README.md) and [bench/README.md](bench/README.md) for commands.
Keep dependencies pinned, README introductory, and review notes focused on what
functions do and their accepted or deferred findings.
