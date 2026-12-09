# RaftEngine

Function notes for [src/raft.js](../src/raft.js), in source
order. Trivial helpers are omitted, and nested callbacks are covered with their
enclosing function.

## `constructor`

Prepares the Raft engine for a Proc and its cluster.

### findings

no findings

## `followers`

Returns the leader's live peers, sorted by node ID. Other roles return an empty
array.

### findings

no findings

## `entry`

Returns a retained log record at the requested sequence, or null when it is
unavailable.

### findings

no findings

## `warn`

Reports a warning locally through the owning Proc.

### findings

no findings

## `event`

Publishes a protocol event for Gate with a snapshot of node status.

### findings

no findings

## `change`

Publishes a completed input's final node status, suppressing unchanged snapshots.

### findings

no findings

## `finishAppend`

Notifies a pending append's caller of completion or failure.

### findings

no findings

## `request`

Sends an RPC and reports its reply or `RPC_TIMEOUT`, unless the caller specifies
a more specific timeout code.

### findings

- **Accepted:** an incoming reply can win over an already-due timeout; see
  [Executor.run](EXECUTOR.md#run).

## `stop`

Stops Raft protocol work.

### findings

no findings

## `resetElection`

Schedules a new election deadline for a node that is not the leader.

### findings

no findings

## `start`

Starts election timing.

### findings

no findings

## `cancelLeadership`

Cancels leader replication work and rejects pending appends.

### findings

no findings

## `follower`

Transitions the node to follower state.

### findings

no findings

## `advanceTerm`

Adopts a newer election term as a follower.

### findings

no findings

## `voteSelf`

Starts an election for this node.

### findings

no findings

## `voteRequest`

Responds to a candidate's request for a vote.

### findings

no findings

## `voteReply`

Counts votes for the candidate’s current term and log state to determine
whether it has won the election.

### findings

no findings

## `appendEntry`

Appends a leader entry and waits for quorum commitment or failure.

### findings

no findings

## `appendEntries`

Appends consecutive leader entries together and waits for quorum commitment
through the final entry or failure.

### findings

- **Accepted: an append can wait for its deadline when peers cannot provide
  quorum.** Peer replication failures do not by themselves reject the append
  early; commitment, leadership change, shutdown, or its timeout settles it.

## `appendNoop`

Appends the leader's election no-op.

### findings

no findings

## `checkCommit`

Advances the committed log position when replication permits it.

### findings

no findings

## `heartbeatFollower`

Checks follower liveness and communicates the leader’s log, commitment, and
replication-cancellation status.

### findings

no findings

## `heartbeat`

Checks leader liveness and sends periodic heartbeats.

### findings

no findings

## `replicate`

Replicates log entries to one follower.

### findings

- **Accepted limitation: retention can cancel replication to a caught-up
  follower after a lost data-append ACK.** The leader may need a predecessor
  that retention has already removed even though the follower has the data.
  Cancellation then causes `REPAIR_NO_REPL`. Generous retention reduces this
  risk but cannot eliminate it under prolonged loss. Broader retention changes
  and using heartbeat acknowledgements to confirm replication progress remain
  deferred. Online repair restores replication after successful installation.

## `appendRequest`

Processes incoming log replication and heartbeat requests.

### findings

- **Accepted limitation: a delayed same-term `replCancelled: true` heartbeat
  can fence an already-repaired node again.** Repair does not require ordered
  transports or a new transport epoch to reject this old notification.
- **Accepted:** a malformed heartbeat with `seqP = MAX_INT` overflows `seqP + 1`
  when building the ACK and crashes the Proc instead of replying `RPC_ILLEGAL`.
  Proc crashes are non-catastrophic and handled by supervision.

## `receive`

Handles incoming Raft messages and reports whether their type is recognized.

### findings

no findings
