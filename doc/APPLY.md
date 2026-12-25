# MonsterApply

Function notes for [src/apply.js](../src/apply.js), in source order.
Trivial getters, guards, and delegation helpers are omitted, and nested
callbacks are covered with their enclosing function.

## `constructor`

Prepares an Apply instance to run the user callback against DB2.

### findings

no findings

## `_emitSafe`

Delivers Apply events and treats non-error listener failures as fatal.

### findings

no findings

## `close`

Closes Apply and DB2 after active execution settles, rolling back any staged
transaction and retaining the result for repeated calls.

### findings

no findings

## `_fatal`

Reports an unrecoverable error and shuts down Apply.

### findings

no findings

## `_send`

Sends a reply to Gate and treats transport failure as fatal.

### findings

no findings

## `_writeReceipt`

Advances DB2's durable apply receipt and rejects a missing or nonadvancing update.

### findings

no findings

## `_execute`

Executes setup, user commands, or internal commands in DB2. When
`deferCommit` is set (default for `seq > 0`), holds the `BEGIN IMMEDIATE`
transaction open with its receipt written until commit or rollback.

### findings

- **Accepted (JS vs. Rust scrub cache bypass):** Both runtimes run
  `PRAGMA shrink_memory` before `readDb2Range` on scrub; Rust additionally
  calls Linux `posix_fadvise(POSIX_FADV_DONTNEED)` via startup-cached
  `/proc/self/fd` descriptors (verified by inode so SQLite POSIX `fcntl` locks
  are never dropped), while Node.js omits `posix_fadvise` to stay free of
  custom native addons.

## `_commit`

Commits the currently staged DB2 transaction matching the request coordinates
and entry hash.

### findings

no findings

## `_rollback`

Rolls back the currently staged DB2 transaction matching the request
coordinates and entry hash.

### findings

no findings

## `onReceive`

Handles Gate’s database startup, execution, commit, rollback, repair-read, and
shutdown requests. Startup SQLite locks remain ordinary failures eligible for
restart; they do not request database repair.

### findings

no findings
