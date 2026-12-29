# MonsterEngine

Function notes for [src/monster.js](../src/monster.js), in source
order. Trivial helpers are omitted, and nested callbacks are covered with their
enclosing function.

## `commandBytes`

Estimates a command record’s encoded size for the SQLite size limit.

### findings

no findings

## `constructor`

Prepares the Monster protocol engine from stored state.

### findings

no findings

## `repairError`

Produces the error corresponding to a stored repair fence.

### findings

no findings

## `available`

Rejects new commands when repair is required or commands are draining.

### findings

no findings

## `fatal`

Records a fatal protocol outcome and prevents further runnable work.

### findings

no findings

## `writeOne`

Performs a protocol metadata update that must change exactly one DB1 row.

### findings

no findings

## `advanceApplied`

Advances the durable and runtime protocol checkpoint.

### findings

no findings

## `prune`

Applies configured retention limits to completed log history.

### findings

no findings

## `start`

Starts Monster protocol processing.

### findings

no findings

## `reply`

Delivers a command result or error to its caller at most once.

### findings

no findings

## `protocolFailure`

Handles a failed protocol append for the active leader command.

### findings

no findings

## `fenceLeader`

Stops a dissenting leader's participation and marks it as requiring repair.

### findings

no findings

## `replicationCancelled`

Fences the node for repair when the leader has cancelled its replication.

### findings

no findings

## `finishDrain`

Completes drain requests when outstanding protocol work has finished.

### findings

no findings

## `drain`

Stops admitting commands and requests completion after outstanding protocol work
settles.

### findings

no findings

## `execute`

Requests setup or command execution from Apply.

### findings

no findings

## `syncAgrees`

Determines whether this node’s command outcome agrees with a SYNC decision.

### findings

no findings

## `writeCommandDecision`

Persists the completed command decision and any resulting repair fence.

### findings

no findings

## `applySync`

Applies a command agreement decision, including any required repair status.
Commits a staged DB2 transaction, replays an uncommitted Crash A command when
needed, or rolls back on repair.

### findings

no findings

## `rememberReport`

Accepts a node's first outcome report for the current command, including while
local Apply is still running. Agreement requires the local receipt.

### findings

no findings

## `announceOutcome`

Reports this node’s pending command digest to the leader.

### findings

no findings

## `appendCommand`

Starts a leader command, optionally paired with the preceding SYNC decision.

### findings

no findings

## `commitApply`

Requests Apply to commit the staged DB2 transaction for the current command.

### findings

no findings

## `rollbackApply`

Requests Apply to roll back the staged DB2 transaction for the current command.

### findings

no findings

## `decide`

Decides command agreement, starts leader DB2 commit in parallel with pairing an
agreeing SYNC with the next queued command, and waits for commit before
replying.

### findings

no findings

## `awaitDecision`

Waits for outcome announcements and retries missing reports. Inherited commands
query immediately because their announcements may already have passed.

### findings

no findings

## `leaderChanged`

Updates command processing for a leadership change.

### findings

no findings

## `pumpLeader`

Processes queued leader commands one at a time.

### findings

no findings

## `applyNextReady`

Processes committed log entries.

### findings

no findings

## `receiveApply`

Accepts a matching Apply completion, records staged or committed state, and
advances protocol state or installs a repair fence for an unreadable scrub
result.

### findings

no findings

## `receiveApplyCommit`

Records the committed DB2 receipt and completes pending leader replies or SYNC
finalization.

### findings

no findings

## `receiveApplyRollback`

Clears a rolled-back staged DB2 transaction after repair or shutdown.

### findings

no findings

## `submit`

Submits a command for execution by the cluster leader.

### findings

no findings

## `receive`

Handles incoming Raft and Monster protocol messages.

### findings

- **Accepted: duplicate forwarded requests execute twice.**
  The `fwd_cmd` branch creates a new queued request
  for every delivery, including the same sender and CID. Delivering one genuine
  forwarded frame twice in a three-node cluster made a single public `append()`
  execute at sequences 1 and 3 on every node; the caller received only the first
  result. Duplicate outcome reports are handled separately and do not have this
  problem. V1 has the same behavior. Cluster transports are expected to deliver
  each request at most once unless request deduplication is introduced later.
