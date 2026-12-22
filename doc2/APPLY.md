# MonsterApply

Function notes for [src2/apply.js](../src2/apply.js), in source order.

## `ApplyRunner.execute`

Executes genesis `seq === 0n` DDL setup, user commands, or DB2 scrub steps in DB2
inside a `BEGIN IMMEDIATE` transaction (staged until `SyncQC` commit) and records
the durable apply receipt and deterministic outcomes digest.

### findings

- **Accepted (`seq === 0n` uses `localDigest = ZERO_HASH` without `sqlite_schema` hashing):**
  Genesis setup (`seq === 0n`) runs without a SQLite Session and sets
  `patchsetHash = ZERO_HASH` and `localDigest = ZERO_HASH` (documented as DDL-only in
  `PLAN.md`). Adding dedicated `sqlite_schema` hashing at `seq === 0n` is unnecessary
  complexity: any single-host schema corruption on `seq === 0n` is caught immediately on
  subsequent commands (`seq >= 1n` `patchsetHash`/error divergence) and by background
  `DB2` page scrubbing. Keep `seq === 0n` simple.
