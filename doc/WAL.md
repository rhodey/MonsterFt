# WAL Checkpointer

Function notes for [src/wal/checkpoint.js](../src/wal/checkpoint.js) and [src/wal/worker.js](../src/wal/worker.js), in source order.

## `walCheckpointIntervalMs`

Reads and validates `FT_WAL_CHECKPOINT_MS` (default `1_000` ms).

### findings

no findings

## `walJournalBytes`

Reads and validates `FT_WAL_JOURNAL_BYTES` (default `67_108_864` bytes).

### findings

no findings

## `configureManagedWal`

Disables synchronous SQLite autocheckpointing (`PRAGMA wal_autocheckpoint = 0`) and sets `PRAGMA journal_size_limit` so managed WALs truncate after reset.

### findings

no findings

## `WalCheckpointer`

Runs periodic `PRAGMA wal_checkpoint(PASSIVE)` on a dedicated background worker/thread and reports any worker failure or unexpected exit into the parent owner's fatal path.

### findings

no findings
