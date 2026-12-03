# Protocol storage

Function notes for [src/storage.js](../src/storage.js), in source order.
Trivial helpers and getters are omitted, and nested callbacks are covered with
their enclosing function.

Each database belongs to a startup generation. DB1 stores it with protocol
metadata; DB2 uses its dedicated generation table. Local reconciliation selects
a canonical DB1 page image and reconciles protocol progress with DB2's receipt.
Existing databases require the current schema and hash format; there is no migration.

## `databasePaths`

Returns the database paths for the three Procs and Apply.

### findings

no findings

## `fileExists`

Checks whether a database file exists, rejecting paths that are not files.

### findings

no findings

## `receiptDigest`

Produces the digest used to compare captured Apply receipts.

### findings

no findings

## `stateDigest`

Produces the digest used to compare captured Proc states.

### findings

no findings

## `readDatabase`

Runs a reader against a consistent, read-only view of an existing database.

### findings

no findings

## `closeReaders`

Closes a set of temporary database readers, reporting a cleanup failure.

### findings

no findings

## `readState`

Reads and validates a Proc database's election state, protocol metadata, and
log head.

### findings

no findings

## `checkLocals`

Checks whether the local databases can be opened or initialized.

### findings

no findings

## `openApplyDatabase`

Opens or initializes the Apply database for the current startup generation.

### findings

no findings

## `copyDb1Into`

Replaces a Proc's stored protocol state with the selected donor's state.

### findings

no findings

## `ProtocolStore.constructor`

Prepares a Proc's database paths and log.

### findings

no findings

## `ProtocolStore.checkGeneration`

Rejects work when another startup has claimed this Proc's database.

### findings

no findings

## `ProtocolStore.close`

Closes the Proc database.

### findings

no findings

## `ProtocolStore.open`

Opens or initializes the Proc database for the current startup generation.

### findings

- **Accepted startup constraint:** claiming a generation can wait on an existing
  SQLite writer. Supervision must stop and reap old owners before replacement.

## `ProtocolStore.capture`

Selects the local majority DB1 page image and captures the Apply receipt.

### findings

no findings

## `ProtocolStore.adopt`

Installs the captured majority DB1 page image in an outlying Proc and verifies
the committed result.

### findings

no findings

## `ProtocolStore.pageDigest`

Returns the canonical DB1 page digest for the current startup generation.

### findings

no findings

## `ProtocolStore.reconcile`

Reconciles the adopted protocol state with the captured Apply receipt.

### findings

no findings
