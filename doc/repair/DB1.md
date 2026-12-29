# RepairDb1

Function notes for [src/repair/repair-db1.js](../../src/repair/repair-db1.js),
in source order. Trivial helpers are omitted, and nested callbacks are covered
with their enclosing function.

## `pin`

Captures a pinned read-only logical DB1 snapshot for an active repair session.

### findings

no findings

## `close`

Retires the active DB1 reader.

### findings

no findings

## `release`

Retires a repair attempt and releases its matching DB1 snapshot.

### findings

- **Accepted:** the `retired` set of attempt keys is append-only for the lifetime of the Proc and is never evicted.

## `readLog`

Returns a verified descending slice of `raft_log` rows bounded by `toSeq`,
`maxEntries`, and `maxBytes`, along with `nextSeq`.

### findings

no findings
