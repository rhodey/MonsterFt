# SQLiteLog

Function notes for [src/log.js](../src/log.js), in source
order. Trivial helpers are omitted, and nested callbacks are covered with their
enclosing function.

## `computeElectionHash`

Computes the domain-separated hash for the singleton `raft_election` row.

### findings

no findings

## `constructor`

Prepares a file-backed log from the supplied configuration.

### findings

no findings

## `_assertOpen`

Rejects operations on a closed log.

### findings

no findings

## `_validateSeq`

Validates a sequence or term against the supported bigint range, optionally
allowing the empty-log sentinel.

### findings

no findings

## `_validateEntry`

Validates an append argument's term and Buffer payload.

### findings

no findings

## `_validateElection`

Validates an election term and vote supplied for storage.

### findings

no findings

## `_entryFromRow`

Validates a stored log record's schema, `prev_hash`, and `entry_hash` for the
expected sequence.

### findings

no findings

## `get`

Returns a verified stored log record for the requested sequence, or `null`.

### findings

no findings

## `pruneBefore`

Deletes log rows strictly before `minSeq` and updates `begin`.

### findings

no findings

## `sizes`

Returns payload sizes for a bounded log range.

### findings

no findings

## `readHead`

Restores the cached head, `headHash`, retained boundary, and verified election
row from storage.

### findings

- **Accepted:** the saved election term is not compared with the
  log head's term.
- **Accepted:** a saved vote is not checked against cluster
  membership. Any null or nonempty string vote is accepted.

## `iter`

Returns an iterator over validated records from the requested sequence through
the head captured when iteration was requested.

### findings

- **Accepted: a missing trailing range ends iteration without an error,**
  even before the captured head is reached. Callers requiring a particular
  entry must check that it was returned.

## `election`

Persists the election term, vote, and `row_hash`, marking the log dirty.

### findings

no findings

## `trim`

Deletes log entries after the supplied sequence.

### findings

no findings

## `append`

Appends one hash-chained log record, updates `headHash`, marks the log dirty,
and returns its sequence.

### findings

- **Accepted: the cached head aliases the supplied Buffer.** SQLite stores
  its own copy, but `log.head` retains the supplied payload. Modifying it later
  changes the cache without changing stored rows. Internal callers must leave
  that Buffer unchanged.

## `appendBatch`

Appends a batch in the caller's transaction and returns its first sequence.

### findings

- **Accepted: the cached head aliases the supplied Buffer,** as described
  under `append`.

## `close`

Closes the log database.

### findings

no findings

## `del`

Deletes the database files, requiring the log to be closed.

### findings

no findings

## `open`

Opens the log database, initializing a fresh log when needed.

### findings

no findings
