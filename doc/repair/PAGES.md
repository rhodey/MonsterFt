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

## `createDb1Digest`

Creates a digest for the complete canonical DB1 donation image.

### findings

no findings

## `openRepairWriter`

Opens a compatible recipient for page installation and commits its final
database size.

### findings

- **Accepted: recipient format must match the donation.** Full replacements
  recreate the recipient with the donated page size and auto-vacuum mode;
  partial replacement requires matching settings. Page-1 replacement alone
  cannot change a connection's cached auto-vacuum behavior. The accepted local
  reconciliation case remains documented under
  [writeDb1Image](../DBPAGE.md#writedb1image).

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

Reads a previously preserved `raft_election` from an existing `.repair` marker,
or otherwise requires strict 2-of-3 agreement across readable local DB1 files
(returning `null` when fewer than two agree).

### findings

no findings

## `integrity`

Requires a database to pass SQLite's integrity check.

### findings

- **Accepted limitation: application-defined SQL functions are
  connection-local.** Persisted CHECK constraints and index expressions can
  require registrations unavailable on a separate validation connection.
  Such databases are unsupported by repair validation; ordinary CHECK
  constraints and built-in functions are supported. See the original
  [DBPAGE finding](../DBPAGE.md#readimage).

## `db1Digest`

Hashes the complete canonical DB1 image with cancellation support.

### findings

no findings

## `claim`

Durably assigns the installation's new local generation to a database and,
when supplied for DB1, restores a preserved `raft_election` row in the same
transaction.

### findings

no findings

## `finalizeRepair`

Validates the committed DB1 and DB2 images against the donated boundary and
hashes, assigns a fresh local generation, restores any higher-term or
same-term-voted preserved `raft_election` identically across all three DB1s,
and verifies final 3-way DB1 agreement and DB2 receipt compatibility.

### findings

- **Accepted: final validation rereads all installed DB1 and DB2 pages.**
  Partial DB2 repair reduces writes and transfer size, not the scope of final
  validation. Every attempt still copies full DB1.

