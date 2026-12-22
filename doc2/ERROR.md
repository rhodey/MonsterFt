# Error handling

Function notes for [src2/error.js](../src2/error.js), in source order.

`ARGUMENT_ILLEGAL` is reserved for caller mistakes on public APIs, public
constructors and options, and user-configured environment variables.
`FRAME_CORRUPT` covers transport, framing, checksum, size/depth, and MessagePack
codec errors below the RPC layer (stream read timeouts, header or frame checksum
mismatches, incomplete or oversize frames, and invalid MessagePack payloads).
`RPC_ILLEGAL` guards decoded RPC receive boundaries (invalid message formats,
unsupported types, inconsistent or out-of-order fields, and fixed routing
contracts). `SIG_INVALID` covers invalid Ed25519 signatures or unauthorized
signed callers on individual peer messages; `QC_INVALID` covers invalid or
forged Quorum Certificates (`PrepareQC`, `SyncQC`, `TimeoutQC`, `NoQuorumProof`,
`RepairManifestQC`) and verified hash-chain or certified-digest mismatches.
`BFT_ILLEGAL` covers internal BFT consensus state, log operation, or transaction
invariants. `MONSTER_ILLEGAL` covers internal startup, execution order, pending
work, or local coordination invariants, including the turn executor. These
categories do not determine warn or fatal handling.

`RPC_TIMEOUT` covers individual peer request deadlines (including repair RPCs).
Client append waits retain `APPEND_TIMEOUT`; DB2 apply execution retains
`APPLY_TIMEOUT`; the complete repair attempt uses `REPAIR_TIMEOUT`.
`VIEW_DIFF` rejects requests or aborts repair sessions bound to a stale view.

`MONSTER_CORRUPT` covers invalid Monster records, DB2 page images, and protocol
or Apply metadata. `LOG_CORRUPT` covers invalid `bft_log` rows, hash chains,
sequences, views, and `bft_state` fields. `GENERATION_DIFF` stops an owner
superseded by another startup claiming a fresh generation in `DB1` and `DB2`
without marking disk state as corrupted.

Stored repair states are `REPAIR_NONE` (0), `REPAIR_OUTSIDE` (10019),
`REPAIR_NO_QUORUM` (10020), `REPAIR_NO_REPL` (10021), and `REPAIR_CORRUPT`
(10022). Repair errors use the same codes as their states. `REPAIR_CORRUPT`
identifies startup or runtime storage corruption (`LOG_CORRUPT`,
`MONSTER_CORRUPT`, `FS_ERROR`, and corruption-class `SQLITE_ERROR` such as
`IOERR`/`CORRUPT`/`NOTADB`, plus non-busy/locked startup `SQLITE_ERROR`), and
is persisted best-effort when `DB1` remains writable (e.g. cold `bft_log` or
`DB2` donor corruption) so repair is still forced across restarts.
`REPAIR_BUSY`, `REPAIR_TIMEOUT`, and `REPAIR_FAILED` describe repair-attempt
failures.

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

## `isCorruptionError`

Classifies runtime storage corruption errors (`LOG_CORRUPT`, `MONSTER_CORRUPT`,
`FS_ERROR`, and SQLite `IOERR`/`CORRUPT`/`NOTADB`) that map to `REPAIR_CORRUPT`.

### findings

no findings

## `isStartupCorruptionError`

Extends runtime corruption classification during `open()` to include non-busy,
non-locked `SQLITE_ERROR` failures so startup storage faults trigger online
repair.

### findings

no findings
