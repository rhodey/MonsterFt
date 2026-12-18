# Gate

Function notes for [src/gate.js](../src/gate.js), in source order.
Trivial getters and delegation helpers are omitted, and nested callbacks are
covered with their enclosing function.

## `constructor`

Prepares Gate for the cluster and its local components.

### findings

no findings

## `prepareAutoRepair`

Determines whether automatic repair is enabled and permitted by the caller,
and prepares its bounded attempt.

### findings

no findings

## `repair`

Installs a repaired database pair on a fresh Gate before normal startup.

### findings

no findings

## `_emitSafe`

Delivers Gate events and handles listener failures.

### findings

no findings

## `_emitEvent`

Publishes agreed protocol events with the corresponding public node status.

### findings

no findings

## `_clientResult`

Completes a pending public request with an agreed command result or error.

### findings

no findings

## `_clientApiCall`

Submits a public operation and bounds the caller’s wait for an append result.
An append timeout does not cancel the submitted work.

### findings

no findings

## `append`

Submits one command and returns its sequence and result, or rejects with the
command error.

### findings

- **Accepted input-ownership policy:** submission transfers ownership of the
  Buffer. An append timeout does not return ownership or cancel execution.

## `appendBatch`

Submits a nonempty command batch and returns its sequence and individual item
outcomes.

### findings

- **Accepted input-ownership policy:** submission transfers ownership of the
  array and its Buffers, including after an append timeout.

## `awaitEvent`

Waits for an event satisfying the caller's condition.

### findings

no findings

## `awaitLeader`

Waits until a leader is known, optionally requiring a committed entry from the
current term.

### findings

no findings

## `_stop`

Stops Gate's processing and cancels outstanding work, retaining cancelled
non-close local requests until `close()` so late `REPAIR_CORRUPT` replies
arriving after an external stop are still recorded for repair.

### findings

no findings

## `stop`

Stops Gate's local work without closing the other components.

### findings

no findings

## `_fatal`

Stops Gate and reports an unrecoverable local error, retaining repair reasons
for automatic recovery.

### findings

no findings

## `_request`

Sends a local request and waits for its reply or failure.

### findings

no findings

## `_hello`

Establishes contact with a local component for the current startup.

### findings

no findings

## `_closeComponents`

Closes the local components that participated in startup.

### findings

- **Accepted policy: only one close failure is returned to the caller.**
  Gate waits for every close request to settle and rejects with the first
  failure in its request list. Each database owner reports its own close error
  locally, so additional owner diagnostics remain available.

## `close`

Stops Gate and waits for coordinated local component shutdown.

### findings

no findings

## `drainCmd`

Drains outstanding commands and closes the node.

### findings

no findings

## `_scheduleTick`

Schedules periodic protocol clock inputs.

### findings

no findings

## `_release`

Delivers agreed outputs to their local or remote destinations.

### findings

- **Accepted: routing parses the complete output.** Gate
  decodes all of an agreed output to read its destination and message type,
  even when forwarding its original bytes to a remote node or Apply.
  Separately readable routing metadata could avoid that parse, but requires
  a framing change. Destination and request identity must remain covered by
  output agreement; preserve the current forwarding of exact agreed bytes.

## `_receiveRepairDb1Prepare`

Accepts completion of local DB1 snapshot preparation and schedules the agreed
protocol continuation once all three Procs are ready.

### findings

no findings

## `_runInput`

Coordinates three-Proc execution and output agreement for one input.

### findings

no findings

## `_nextTimems`

Computes monotonic elapsed milliseconds since the first ordered input (`start`)
using `process.hrtime.bigint()`, failing fatally with `MONSTER_ILLEGAL` if the
monotonic clock regresses, `timems` was corrupted upward, or a post-start step
exceeds `max(10 * appendTimeout, 2 * localTimeout)`.

### findings

no findings

## `_schedulePump`

Schedules ordered processing of queued inputs.

### findings

no findings

## `onReceive`

Routes incoming frames to local reply handling, active repair, or normal
cluster processing.

### findings

no findings

## `_receiveLocal`

Handles local request replies and asynchronous repair completions from Procs
and Apply.

### findings

- **Accepted: malformed replies during explicit cleanup may end in
  `LOCAL_TIMEOUT`.** Gate is already stopped, and a corrupt reply may have no
  usable CID. Leave the close request pending rather than infer its identity.
  If no valid reply arrives, cleanup rejects without emitting `close`.

## `open`

Coordinates database startup and local reconciliation before normal protocol
processing and any repair-installed notification. After `hello` agreement and
`.repair` marker inspection (and before sending `open` to any child), `open`
enforces the `FT_FIRST_EVER` blank-disk guard: if all four database files
(`1a`, `1b`, `1c`, `2`) are missing and `FT_FIRST_EVER` is off (the default),
it sets `repairNeeded` and fails with `REPAIR_OUTSIDE` so supervision enters
online repair instead of cold-booting pristine; if all four files already exist
and `FT_FIRST_EVER=1`, it fails with `MONSTER_ILLEGAL` without requesting
repair (`Supervisor` clears `firstEver` on replacement attempts after initial
open). If pre-open cluster traffic
fills the ordered input queue to `FT_MAX_INBOX`, Gate evicts the oldest
droppable `cluster_message` (or `tick`) to make room for `start` (and does the
same at runtime when enqueuing critical internal completions like
`apply_result` or repair replies).

### findings

no findings
