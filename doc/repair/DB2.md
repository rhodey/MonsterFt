# RepairDb2

Function notes for [src/repair/repair-db2.js](../../src/repair/repair-db2.js),
in source order. Trivial helpers are omitted, and nested callbacks are covered
with their enclosing function.

## `close`

Retires the active DB2 snapshot and releases its reader.

### findings

no findings

## `find`

Returns the active reader for a repair session with matching boundary identity.

### findings

no findings

## `pin`

Captures DB2 at the requested repair boundary and returns its receipt and image
dimensions.

### findings

no findings

## `release`

Retires an attempt and releases its matching snapshot, including attempts whose
reader has not yet been created.

### findings

- **Accepted:** the `retired` set of attempt keys is append-only for the lifetime of Apply and is never evicted.

## `inventory`

Provides the snapshot's grouped canonical DB2 hashes.

### findings

- **Accepted: DB2 reads and hashing remain with one Apply worker.** A rare
  fault in that worker can produce an incorrect repair vote. In a three-member
  cluster this can prevent agreement for the attempt; local Proc duplication
  does not independently verify the DB2 read.

## `read`

Returns one requested DB2 page group from the pinned snapshot.

### findings

no findings

## `receive`

Handles DB2 snapshot, inventory, page-read, and release requests from Gate.

### findings

no findings

