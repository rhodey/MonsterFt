# General utilities

Function notes for [src/util.js](../src/util.js), in source order.

Hashes use XXH3-128 with seed zero and canonical 16-byte big-endian output,
independently of Gate's generation.

## `isCid`

Checks that an RPC request identifier is a string of at least 32 characters.

### findings

no findings

## `isTerm`

Checks that a term is a bigint within the supported nonnegative range.

### findings

no findings

## `isSeq`

Checks that a sequence is a bigint within the supported range, including the
empty-log sentinel.

### findings

no findings

## `isRpc`

Checks the basic shape and type field of an RPC message.

### findings

no findings

## `schemas` / `logSchemas` / `raftSchemas`

Define shared fields and the accepted shapes of stored Raft rows, requests,
and replies. Member IDs and RPC correlation IDs have separate constraints.

### findings

no findings

## `normalizeRaftOptions`

Supplies defaults and validates Raft timing and replication limits.

### findings

- **Deferred: an explicit `undefined` does not select some defaults.**
  An explicitly undefined electionTimeout, appendTimeout, rpcMax, or rpcMaxBytes
  overrides its default and fails validation. Leave this behavior unchanged.

## `raftRetryMs` / `raftRpcTimeout`

Derive the retry delay and control-RPC response timeout from electionTimeout.

### findings

no findings

## `hashParts`

Computes one hash for a sequence of byte buffers.

### findings

no findings

## `oneShot`

Creates an externally settled promise that reports whether a resolve or reject
call won.

### findings

no findings

## `createSQLiteDirectory`

Ensures the database's parent directory exists, reporting filesystem failures.

### findings

no findings

## `deleteSQLiteFiles`

Removes a database and its SQLite sidecar files, reporting filesystem failures.

### findings

no findings

## `firstIssue` / `validate`

Validate a value and report an invalid field when validation fails.

### findings

no findings
