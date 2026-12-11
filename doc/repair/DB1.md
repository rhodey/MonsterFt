# RepairDb1

Function notes for [src/repair/repair-db1.js](../../src/repair/repair-db1.js),
in source order. Trivial helpers are omitted, and nested callbacks are covered
with their enclosing function.

## `pin`

Captures this Proc's DB1 donation snapshot for an active repair session.

### findings

no findings

## `close`

Retires the active DB1 reader and its pending preparation.

### findings

no findings

## `release`

Retires a repair attempt and releases its matching DB1 snapshot.

### findings

- **Accepted:** the `retired` set of attempt keys is append-only for the lifetime of the Proc and is never evicted.

## `prepare`

Acknowledges DB1 preparation and reports when the snapshot is ready for donation
or has failed.

### findings

no findings

## `finishPrepare`

Supplies the completed preparation outcome to ordered Proc processing.

### findings

no findings

## `read`

Returns the next donation page group, supports retrying the last group, and
provides the complete DB1 digest with the final group.

### findings

no findings

