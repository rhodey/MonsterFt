# MonsterProc

Function notes for [src/proc.js](../src/proc.js), in source order.
Trivial getters and delegation helpers are omitted, and nested callbacks are
covered with their enclosing function.

## `constructor`

Prepares a Proc instance to execute the cluster protocol.

### findings

no findings

## `_emitSafe`

Delivers Proc events and treats non-error listener failures as fatal.

### findings

no findings

## `_fatal`

Shuts down the Proc and reports an unrecoverable error.

### findings

no findings

## `_send`

Sends a local reply to Gate and treats transport failure as fatal.

### findings

no findings

## `_armWatchdog`

Restarts the watchdog that closes the Proc if Gate communication stops.

### findings

no findings

## `queueLocalEvent`

Queues local diagnostics for delivery after the active input commits.

### findings

no findings

## `output`

Records the active input's outgoing message (`procA`) or full 16-byte checksum
(`procB`) for Gate.

### findings

no findings

## `_close`

Shuts down the Proc and reports any fatal or cleanup errors.

### findings

no findings

## `_input`

Applies an ordered protocol input, validating sequence and monotonic clock
bounds, bumps `monsterft_meta.rev` when DB1 changed, and publishes committed
DB1 results.

### findings

no findings

## `onReceive`

Handles Gate’s startup, runtime, and shutdown requests, and manages background
`Db1Scrubber` lifecycle (writing a `.corrupt` hint and notifying Gate with
`db1_scrub_error` on interior corruption so restart heals locally). Startup
SQLite locks remain ordinary failures eligible for restart; they do not request
database repair.

### findings

no findings
