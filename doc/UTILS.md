# SQL helpers

Function notes for [src/utils.js](../src/utils.js), in source order.
Trivial helpers and direct delegation functions are omitted.

## Metadata and receipt schemas

Define valid stored generations, DB1 metadata, and Apply receipts, including
their initial states.

### findings

no findings

## `validateReceipt`

Validates an Apply receipt's sequence and hashes, including its initial state.

### findings

no findings

## `checkGeneration`

Rejects a corrupt generation or one belonging to a different startup.

### findings

no findings

## `claimGeneration`

Sets a database's current startup generation.

### findings

no findings

## `verifyEntry`

Verifies that a stored log entry matches an expected hash.

### findings

no findings

## `createApply`

Initializes DB2's dedicated generation table and Apply receipt metadata.

### findings

no findings

## `createMeta`

Initializes DB1's protocol, repair-fence, and scrub-progress metadata.

### findings

no findings

## `readApply`

Reads and validates the singleton Apply receipt in DB2.

### findings

no findings

## `readMeta`

Reads and validates the singleton protocol metadata in DB1.

### findings

no findings

## `copyApplyInto`

Records a completed Apply receipt in DB1's protocol metadata.

### findings

no findings

## `reconcileReceipt`

Reconciles DB1's protocol progress with a completed Apply receipt, matching
`receipt.seq`, `receipt.entry_hash`, and `receipt.local_digest` against the
persisted receipt fields in `monsterft_meta` (`receipt_seq`,
`receipt_entry_hash`, `applied_local_digest`) even after log retention has
pruned the receipt's entry, and also re-verifying the retained `raft_log` row
whenever `receipt.seq >= first.seq`.

### findings

- **Accepted: reconciliation checks entry identity, not entry type.** A
  retained entry must match the receipt's sequence and hash, but need not
  decode as CMD or sequence-zero setup, and a matching receipt alone does not
  detect a manually cleared `pending_cmd_seq`. Accepted because ordinary
  protocol application validates entry types and only manual DB tampering can
  violate these invariants.
- **Accepted: initial metadata and an initial receipt are accepted even if
  retention has removed sequence zero.** Accepted because normal retention
  (`keepTarget >= 2`) never prunes an unapplied entry, and ordinary apply still
  rejects the missing entry as `MONSTER_CORRUPT`.
