# Db1Scrubber

Function notes for [src/repair/scrub-db1.js](../../src/repair/scrub-db1.js),
in source order. Trivial helpers are omitted.

## `constructor`

Configures a local read-only DB1 scrubber bound to the expected generation.

### findings

no findings

## `step`

Verifies generation, `raft_election.row_hash`, `monsterft_meta.row_hash`,
cross-table invariants, the uncommitted tail, and a bounded slice of the
backward `raft_log` hash chain anchored at `applied_seq`. No
`PRAGMA integrity_check` is run.

### findings

- **Accepted:** uses existing DB2 scrub config and `rpcMax`/`rpcMaxBytes` to
  derive per-step bounds without adding new configuration options.
- **Accepted:** interior corruption notifies Gate via `db1_scrub_error`
  (without deleting DB1), so Supervisor retries with `verifyDb1` to run
  `verifyDb1Full` and heal locally from a verified sibling or escalate if both
  are corrupt.

## `close`

Closes the scrubber's dedicated read-only connection.

### findings

no findings
