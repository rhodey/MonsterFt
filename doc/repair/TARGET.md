# Repair target and installed notification

Function notes for [src/repair/repair-target.js](../../src/repair/repair-target.js),
in source order. Trivial helpers are omitted, and nested callbacks are covered
with their enclosing function.

## `envelope`

Validates the destination and cluster sender of an incoming repair message.

### findings

no findings

## `RepairTarget.constructor`

Prepares a target repair attempt with its original total deadline.

### findings

no findings

## `RepairTarget.checkActive`

Rejects target work after retirement or expiration.

### findings

no findings

## `RepairTarget.close`

Retires target work and releases pending requests, waits, and installation writers.

### findings

no findings

## `RepairTarget.wait`

Waits before another repair request while remaining cancellable.

### findings

no findings

## `RepairTarget.receive`

Accepts correlated repair responses and observes Raft terms that can invalidate
the active attempt.

### findings

no findings

## `RepairTarget.request`

Sends a repair request with a bounded response wait and optional retry for
`RPC_TIMEOUT` and send failures.

### findings

- **Deferred: repair RPCs share the derived Raft `rpcTimeout` (`30%` of `electionTimeout`, default 450 ms).**
  Large single-frame repair RPCs (`repair_report`, `repair_status`, `repair_read_db1`, `repair_read_db2`, `repair_fetch`) can time out and trigger full-frame retries on slower links or very large databases. Future work is to support overriding `rpcTimeout` or configuring a repair-specific RPC timeout.

## `RepairTarget.inventory`

Hashes readable local DB2 pages for partial repair or selects full replacement
when that inventory is unavailable.

### findings

no findings

## `RepairTarget.admit`

Discovers the leader and obtains admission for the target's repair attempt.

### findings

- **Accepted: a first admission request can arrive after the target's
  deadline.** The donor may begin unnecessary work in the same term and retain
  replication holds or readers until its deadline or term change. This does
  not reactivate the retired target or permit further installation writes.

## `RepairTarget.status`

Waits for the donor's selected repair image and validates its session and
boundary coordinates.

### findings

no findings

## `RepairTarget.read`

Retrieves the requested ordered page group from the donor.

### findings

no findings

## `RepairTarget.install`

Captures any strict 2-of-3 agreed local `raft_election` (or carries it forward
from an existing `.repair` marker), records it durably in the repair marker,
diffs the target's local DB2 inventory against the donor's packed group hashes
(or selects all groups for full replacement), installs the donated DB1 and
required DB2 groups, validates the committed result (restoring higher or
same-term voted local election state across all three DB1s), and clears the
incomplete-installation marker.

### findings

- **Safety invariant (`repair_begin` log-completeness barrier):** When fewer
  than 2 of 3 local DB1s agree (total local amnesia), online repair still
  preserves Raft Election Safety and Leader Completeness under majority quorum
  alone because the donor commits a fresh `repair_begin` entry at `(T, S)` on a
  quorum excluding the target after all target `Proc`s have stopped, making
  every peer in that quorum strictly more up-to-date than any candidate holding
  a pre-repair vote from this node. This relies on two preconditions: (1) all
  target `Proc`s are stopped before `repair_request` is sent (enforced by
  `Supervisor` and generation guards), and (2) blank-disk replacements on an
  active cluster are routed into `RepairTarget` automatically by `Gate.open`
  (`REPAIR_OUTSIDE`) unless `FT_FIRST_EVER=1` is explicitly set for initial
  bootstrap (see [GATE.md](../GATE.md#open)).
- **Deferred: per-group hash verification during transfer.** `install` does not
  verify each DB2 group against its agreed group hash during transfer, so a
  transient donor read glitch fails at final whole-DB canonical verification
  instead of retrying a single group (availability/efficiency only — whole-DB
  canonical verification still rejects corruption before `finalizeRepair`; see
  [ENGINE.md](ENGINE.md#fetchgroup)).

## `RepairTarget.run`

Admits the attempt, runs local DB2 inventory concurrently with donor status
polling, installs the result, and cancels an admitted attempt when target
repair fails.

### findings

- **Deferred: `repair_cancel` has no ACK or retry.** Cancellation is
  fire-and-forget; if `repair_cancel` is dropped on the wire, the leader can
  continue returning `REPAIR_BUSY` until donor `repairTimeout` expires or
  leadership changes.

## `RepairInstalled.constructor`

Prepares notification of a completed installation and observes changes that
retire the notification.

### findings

no findings

## `RepairInstalled.start`

Starts installed notification for the reopened target.

### findings

no findings

## `RepairInstalled.send`

Notifies the donor that the target has activated.

### findings

no findings

## `RepairInstalled.retry`

Schedules another installed notification after an unsuccessful delivery.

### findings

no findings

## `RepairInstalled.receive`

Accepts a correlated installed-notification response and determines whether
notification is complete or should continue.

### findings

- **Accepted: losing installed notifications can delay replication restoration
  and reader cleanup until donor expiry or a leadership change.** Accepted
  because activation is final (notification loss cannot undo installation or
  reopen retired writers), `RepairInstalled` already retries transient drops,
  and continuous loss still cleans up automatically on donor `repairTimeout`
  expiry or leadership change.

## `RepairInstalled.close`

Retires installed notification and releases its timer and status listener.

### findings

no findings

