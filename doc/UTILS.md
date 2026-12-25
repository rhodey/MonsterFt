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

Verifies a stored log entry's `prev_hash`, `entry_hash`, and expected hash.

### findings

no findings

## `createApply`

Initializes DB2's dedicated generation table and Apply receipt metadata.

### findings

no findings

## `createMeta`

Initializes DB1's protocol, `rev`, repair-fence, scrub-progress, and `row_hash`
metadata.

### findings

no findings

## `readApply`

Reads and validates the singleton Apply receipt in DB2.

### findings

no findings

## `readMeta`

Reads, validates, and checks `row_hash` on the singleton protocol metadata in DB1.

### findings

no findings

## `updateMeta` / `bumpRev`

Updates DB1 metadata fields or increments `rev`, recomputing `row_hash`.

### findings

no findings

### findings

no findings

## `copyApplyInto`

Records a completed Apply receipt in DB1's protocol metadata.

### findings

no findings

## `reconcileReceipt`

Reconciles DB1's protocol progress with a completed Apply receipt.

### findings

- **Accepted: initial metadata and an initial receipt are accepted even if
  retention has removed sequence zero.** Accepted because normal retention
  (`keepTarget >= 2`) never prunes an unapplied entry, and ordinary apply still
  rejects the missing entry as `MONSTER_CORRUPT`.
