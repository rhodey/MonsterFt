# Repair page images and installation

Function notes for [src/repair/repair-pages.js](../../src/repair/repair-pages.js),
in source order. Trivial helpers are omitted. Nested page-image and writer
methods are covered with their enclosing function.

## `active`

Rejects work whose repair operation has been cancelled or retired.

### findings

no findings

## `yieldWork`

Allows pending work to run while preserving repair cancellation checks.

### findings

no findings

## `repairPageFormat`

Reads supported SQLite page-size and auto-vacuum settings from page 1.

### findings

no findings

## `readRepairImage`

Exposes a pinned canonical page image, validated page classifications, and
grouped page inventories.

### findings

no findings

## `pinRepairImage`

Opens a read-only repair snapshot with an independent reader lifetime.

### findings

no findings

## `pageDigest`

Produces a digest of an ordered canonical page sequence, including page numbers,
normalization types, and the supplied image or group dimensions.

### findings

no findings

## `createRepairGroupDigest`

Creates a digest for a bounded DB2 repair group.

### findings

no findings

## `repairGroupDigest`

Hashes a complete DB2 repair group.

### findings

no findings

## `openDb1LogWriter`

Streams verified descending `raft_log` batches into a fresh DB1 SQLite file,
restoring `synchronous = FULL` and syncing the file and directory on finish.

### findings

no findings

## `openRepairWriter`

Opens a compatible recipient with journaling disabled (protected by the durable repair marker), installs pages directly, and restores WAL/FULL mode with an explicit `fsync` on completion.

### findings

no findings

## `syncDirectory`

Makes a repair-marker directory update durable.

### findings

no findings

## `writeRepairMarker`

Durably records an incomplete installation outside the databases being replaced.

### findings

no findings

## `readRepairMarker`

Reads the durable repair marker, distinguishing absence from an unreadable marker.

### findings

no findings

## `removeRepairMarker`

Durably clears the completed installation marker.

### findings

no findings

## `readPreservedElection`

Reads preserved local election state from a repair marker or surviving DB1
copies, advancing `term` with a null vote on same-term conflicting non-null
votes.

### findings

no findings

## `claim`

Durably assigns the installation's new local generation and restores any preserved
election row for DB1.

### findings

no findings

## `finalizeRepair`

Reconciles DB1 election/metadata (`rev = 0` and fresh `row_hash`), validates
DB2 groups and receipt compatibility, and assigns a fresh local generation.

### findings

- **Accepted: final validation rereads all installed DB2 pages.**
  Partial DB2 repair reduces writes and transfer size, not the scope of final
  validation. Every attempt still downloads the retained DB1 log chain.

