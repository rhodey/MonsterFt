# RepairEngine

Function notes for [src/repair/repair-engine.js](../../src/repair/repair-engine.js),
in source order. Trivial helpers are omitted, and nested callbacks are covered
with their enclosing function.

## `groupBy`

Groups reports by a supplied identity, ordered by agreement size.

### findings

no findings

## `constructor`

Loads durable scrub progress and prepares scrub scheduling and online repair coordination.

### findings

no findings

## `start`

Starts protocol work with the current DB2 page count.

### findings

no findings

## `drain`

Stops scrub scheduling while ordinary command draining proceeds.

### findings

no findings

## `cacheScrubPageCount`

Persists the page count used to schedule later scrub cycles.

### findings

no findings

## `restartScrubTimer`

Schedules the leader's next time-driven scrub.

### findings

no findings

## `nextCommand`

Selects the next repair nomination, scrub step, or ordinary command.

### findings

no findings

## `writeCommandDecision`

Persists a command decision together with the resulting scrub progress.

### findings

no findings

## `leaderChanged`

Updates scrub scheduling and retires repair state invalidated by leadership changes.

### findings

no findings

## `recordApply`

Records an Apply completion and updates scrub page-count information.

### findings

no findings

## `afterCommit`

Pins DB1 after its repair boundary becomes durable.

### findings

no findings

## `stop`

Stops local repair readers and pending repair result handling.

### findings

no findings

## `applyControl`

Applies a committed repair boundary and requests the corresponding local snapshots.

### findings

no findings

## `requestRepairDb2Pin`

Requests DB2 snapshot pinning at the local repair boundary.

### findings

no findings

## `receiveRepairDb2PinResult`

Accepts the requested DB2 snapshot result and resumes committed application work.

### findings

no findings

## `requestRepairDb2Inventory`

Requests the active DB2 snapshot's grouped hash inventory.

### findings

no findings

## `receiveRepairDb2InventoryResult`

Accepts the requested DB2 inventory and supplies its repair vote.

### findings

no findings

## `readRepairDb1`

Serves a bounded descending slice of verified `raft_log` rows from the pinned
donor snapshot.

### findings

no findings

## `requestRepairDb2Read`

Requests one DB2 group from the local Apply reader.

### findings

no findings

## `receiveRepairDb2ReadResult`

Delivers a correlated DB2 page-read result to its pending request.

### findings

no findings

## `requestRepairDb2Release`

Requests release of a local DB2 repair snapshot.

### findings

no findings

## `receiveRepairDb2ReleaseResult`

Delivers a correlated DB2 snapshot-release result.

### findings

no findings

## `localRepairFailed`

Reports a failed local snapshot operation and updates repair availability.

### findings

no findings

## `reportToLeader`

Delivers a local pin or inventory report to the active repair leader, retrying
`RPC_TIMEOUT` and send failures.

### findings

- **Accepted: reader retirement is process-local.** A restarted follower can
  temporarily recreate an old reader while replaying a same-term boundary.
  Rejection by the donor retires it again; leadership or term changes also
  invalidate the attempt.
- **Deferred: DB2 group hashes are exchanged in a single RPC and share `rpcTimeout`.**
  Packing hashes as a flat `16 × G` byte buffer and dropping `RepairRequest.inventory` / `RepairStatus.groups` keeps single-frame repair under the default 64 MiB frame limit up to ~16 TiB (at 4 KiB pages, `repairPages = 1024`). Multi-message hash splitting (for multi-TiB databases) and a configurable or repair-specific `rpcTimeout` are deferred; see [RepairTarget.request](TARGET.md#repairtargetrequest).

## `recordPinned`

Records a member's successful snapshot pin and advances donor readiness.

### findings

no findings

## `recordReport`

Records a member's first DB2 inventory or failure for the active session.

### findings

no findings

## `chooseDb2Groups`

Selects a quorum-backed DB2 snapshot context and hash for every group.

### findings

- **Accepted: the target does not vote.** A three-member majority cluster
  requires both other members to agree on every group; five members require
  three of the other four. All-member quorums cannot repair. Failed repair
  voting aborts that attempt without a new cluster-wide no-quorum fence.
- **Accepted: silent donor loss with a split vote waits out `repair.timeout`.**
  If a donor crashes or is partitioned without sending a failure report while
  remaining donors split on a group (three simultaneous faults on 5-node),
  voting waits until `repair.timeout` because the leader cannot distinguish a
  lost donor from a slow inventory scan. (`Apply` `DB2` corruption during donor
  `pin`/`inventory`/`read` reports failure and fences `REPAIR_OUTSIDE` instead
  of triggering local `DB1` healing.)

## `updateDb2SourcesAndNominee`

Updates providers for the selected groups and identifies one disagreeing member for possible later repair.

### findings

no findings

## `pumpLeader`

Coordinates the repair boundary with ordinary leader command processing.

### findings

no findings

## `holdReplication`

Removes normal replication and liveness tracking for a target during repair.

### findings

no findings

## `restoreReplication`

Restores ordinary leader replication state for a target after repair ends.

### findings

- **Accepted: repair does not reserve retained log history.** Retention can
  overtake ordinary catch-up and require another repair. The lost-ACK
  cancellation limitation remains documented under
  [RaftEngine.replicate](../RAFT.md#replicate).

## `admitRepair`

Admits one target repair attempt under the leader's original total deadline.

### findings

- **Accepted: a first request arriving after target expiry can still be
  admitted in the same term.** See
  [RepairTarget.admit](TARGET.md#repairtargetadmit). Duplicate admission does
  not extend an existing attempt's deadline.

## `releaseLocal`

Retires a local repair attempt and releases its snapshots and pending work.

### findings

- **Accepted:** `repairRetired` (and the matching `retired` sets in `RepairDb1` and `RepairDb2`) is append-only for the lifetime of the process and never evicts older attempt keys.

## `releaseFollower`

Requests follower snapshot release with backoff until acknowledged, superseded,
or leadership changes.

### findings

no findings

## `endRepair`

Ends donor coordination, releases snapshots, restores replication, and retains any next-repair nomination.

### findings

- **Accepted: a next-repair nomination is opportunistic.** It can be lost
  before commitment; repair does not require a matching completion entry or
  guarantee that the nominated member will enter another repair.

## `replicated`

Makes a pending next-repair nomination eligible after the repaired target acknowledges data replication.

### findings

no findings

## `requireDonor`

Requires a target request to belong to this leader's active repair session.

### findings

no findings

## `fetchGroup`

Retrieves a winning DB2 group from an available agreeing provider; `RPC_TIMEOUT`
and send failures leave that provider eligible for later requests.

### findings

- **Deferred: per-group hash verification during transfer.** `fetchGroup` does
  not verify each received DB2 page group against the agreed group hash before
  returning it to the target (and `RepairTarget.install` does not verify
  per-group hashes during transfer). A transient donor read glitch therefore
  fails at final whole-DB canonical verification instead of retrying a single
  group. Impact is availability/efficiency only — whole-DB canonical
  verification still rejects any corruption before `finalizeRepair`.

## `readRepairDb2`

Serves the target's requested DB2 group from the selected providers.

### findings

- **Accepted:** concurrent per-session `db2Reads` / `db2Releases` tracking maps are not independently capped beyond the active repair session lifetime.

## `receive`

Handles cluster repair discovery, admission, voting, transfer, activation, and release messages.

### findings

no findings

