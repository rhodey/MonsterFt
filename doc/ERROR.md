# Error handling

Function notes for [src/error.js](../src/error.js), in source order.

`ARGUMENT_ILLEGAL` is reserved for caller mistakes on public APIs, public
constructors and options, and user-configured environment variables.
`FRAME_CORRUPT` covers transport, framing, checksum, size/depth, and MessagePack
codec errors below the RPC layer (stream read timeouts, header or frame checksum
mismatches, incomplete or oversize frames, and invalid MessagePack payloads).
`RPC_ILLEGAL` guards decoded RPC receive boundaries (invalid message formats,
unsupported types, inconsistent fields, and fixed routing contracts).
`RAFT_ILLEGAL` (v1) / `BFT_ILLEGAL` (v2) covers internal consensus state, log
operation, or transaction invariants. `MONSTER_ILLEGAL` covers internal startup,
execution order, pending work, or local coordination invariants, including the
Proc executor. These categories do not determine warn or fatal handling.

`RPC_TIMEOUT` covers individual peer request deadlines. Append waits and data
replication retain `APPEND_TIMEOUT`; heartbeats retain `HEARTBEAT_TIMEOUT`.
The complete repair attempt uses `REPAIR_TIMEOUT`.

`MONSTER_CORRUPT` covers invalid Monster records and protocol or Apply metadata.
`LOG_CORRUPT` covers invalid log rows, sequences, terms, and election fields.
`GENERATION_DIFF` stops an owner superseded by another startup.

Stored repair states are `REPAIR_NONE` (0), `REPAIR_OUTSIDE` (10019),
`REPAIR_NO_QUORUM` (10020), and `REPAIR_NO_REPL` (10021). Repair errors use the
same codes as their states. `REPAIR_CORRUPT` (10022) identifies startup or
runtime storage corruption (`LOG_CORRUPT`, `MONSTER_CORRUPT`, `FS_ERROR`, and
corruption-class `SQLITE_ERROR` such as `IOERR`/`CORRUPT`/`NOTADB`, plus
non-busy/locked startup `SQLITE_ERROR`) that requires online repair without a
stored fence. `REPAIR_BUSY`, `REPAIR_TIMEOUT`, and `REPAIR_FAILED` describe
repair-attempt failures.

## `ErrorWithCode.constructor`

Creates an error with library and SQLite error codes.

### findings

no findings

## `wrapError`

Normalizes thrown values into coded errors, preserving available stack traces.
Supports message prefixes and explicit code overrides.

### findings

- **Accepted limitation: exotic thrown values can make normalization throw.**
  `String(err)` throws for a null-prototype object, and modifying a frozen
  `ErrorWithCode` throws. Leave these JavaScript-specific cases unchanged.
