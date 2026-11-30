# Online repair: short plan

Reading guide to [PLAN.md](PLAN.md), which retains the full implementation and
validation details. The runtime, local DB1 reconciliation, generation isolation,
scrubbing, retention, and Gate-coordinated fencing already exist. Online repair
is the remaining work described here.

## Main decisions

- Repair writes affect only the initiating target. Healthy members provide
  snapshots and votes while continuing normal work after a brief pause.
- The leader coordinates and sends all donation RPCs to the target. Every repair
  includes a full DB1 donation and partial or full DB2 replacement.
- DB1 authority comes from the leader's local Proc A/B/C agreement. Other cluster
  members do not vote on DB1.
- Every DB2 page group requires the configured cluster quorum. The target's
  hashes never count as votes, even when its DB2 receipt matches the others.
- If the leader's group loses the vote, it fetches winning bytes from an agreeing
  follower and relays them. The leader does not repair itself during that cycle.
- Repair additional disagreeing members one at a time, after the first rejoins.
- Keep WAL and synchronous=FULL. Repair transfers SQLite pages; it never applies
  changesets or patchsets. Backwards compatibility is out of scope.

## Configuration

| MonsterProc option | Proposed default | Meaning |
| --- | ---: | --- |
| repairPages | 256 | Pages combined into one DB2 group hash |
| repairTimeout | 900000 | Total milliseconds allowed for an attempt |

Both values must be positive integers to enable repair, or both zero to disable
it. Mixed zero/nonzero is invalid. Disabled repair still fences and shuts down.
The existing local hello exchange supplies these settings to Gate before DB open.
No cluster-wide configuration agreement mechanism is added.

Gate gets an optional callback, provisionally `beforeRepair(context)`, invoked only
when repair is enabled and normal owners have stopped and finished cleanup.
Absence or true permits repair; false or an exception leaves the node stopped.
Exceptions are reported. The callback may be asynchronous. Supervisor respects
a veto rather than restarting normal operation.

At 4 KiB/page, a group is 1 MiB. A 10 GiB DB2 has 10,240 groups and 160 KiB of raw
hashes. Existing keepTarget=100000 / keepTrigger=102000 defaults provide roughly
82 minutes of history at ten application CMD batches/second plus scrubbing.
Fifteen minutes is an initial repair budget, not measured 10 GiB performance.
Operators must size databases, retention, transfer, and catch-up capacity together.

## 1. Stop, inspect, and contact the leader

The existing repair fence shuts down normal operation through Gate. Supervisor
must finish terminating and reaping the owners before repair starts. Unreadable
DB1 or DB2 must also lead to repair-only startup rather than a normal restart loop.

After callback approval, start the target's deadline, hash its unchanged DB2 in
groups, and ask every member who the leader is. Send the inventory to that leader.
The target is already outside Raft at first contact; no separate shutdown-proof
RPC is needed. It cannot vote, campaign, acknowledge normal replication, or serve
application commands. DB1 needs no target inventory because it is fully replaced.

If either database cannot open, or target metadata cannot classify pages reliably,
request full DB1 and DB2 replacement. Bad local metadata cannot prevent requesting
help. Discovery responses are hints; leader admission establishes the session.

The leader admits one target at a time and returns busy for another. It starts
its own deadline on admission. Retries resume the same attempt without extending
either deadline. The request fixes the group size used by all voters that session.

## 2. Commit a fresh boundary and pin snapshots

Briefly stop selecting new application/scrub CMDs and finish the current CMD/SYNC.
Then create a new current-term `repair_begin` entry, after the target stopped,
and commit it through a quorum excluding the target and its old ACKs.

At that applied boundary S, participants pin DB1 and DB2 read transactions before
applying later commands. DB2 has an associated completed receipt R, which may have
a smaller sequence than S. Actually read the databases to establish snapshots;
BEGIN alone is insufficient. All voting views must refer to this same boundary.

The leader's DB1 donation includes the fresh entry and retained committed prefix
through S, with no speculative suffix. Healthy members then resume normal writes
and scrubs while keeping the readers open. Every hash and donated page comes from
those pinned views. This is not coordinated SQLite WAL checkpointing.

Normal fault detection remains active. Another fence during copying can interrupt
repair and require a new leader/session; repair does not suppress those checks.

## 3. Vote on DB2 and send replacement groups

Read through sqlite_dbpage, including visible WAL content. Equality concerns
canonical page views, not identical database/WAL files on disk.

| Page representation | Normalization |
| --- | --- |
| Ordinary | Preserve bytes |
| Page 1 | Zero byte offsets 24–27 and 92–95 |
| DB2 generation | Valid deterministic generation-page template |
| Freelist leaf | Full zero page |

Each reader derives classification from its own pinned metadata. Preserve schema,
allocation metadata, freelist trunks, and ordinary page slack. Locate and validate
the generation page through that snapshot's schema, not a hardcoded page number.

One hash combines multiple ordered page-number/type/canonical-byte tuples. Use a
repair-specific format: bind session/checkpoint and total page count separately,
so unchanged target groups can match despite an older snapshot or different size.

The leader asks all followers to compare against the inventory. First establish
a quorum on snapshot context and page count, then on every group. Winning member
sets may differ by group. Missing/error results never count as agreement; an empty
disagreement list must explicitly confirm complete successful checking.

Send all differing/missing groups, or every group for full replacement. Relay
follower bytes when necessary, checking them against the winning hash. The target
checks received page numbers, types, and bytes against the supplied winning group
hash, using the supplied types rather than its damaged metadata. Write every
supplied page; do not skip apparent no-ops. Truncate any excess target tail.

The leader's DB2 transfer-completion message supplies the winning page count,
group size, and complete ordered vector of quorum-winning group hashes, including
unchanged groups, for this session/boundary. No extra whole-DB2 hash or final
quorum-manifest vote is needed. Transfer completion does not mean validation or
activation has completed; it is separate from the later Raft repair_complete.

With three nodes, both non-target members must agree on every group. With five,
three of the remaining four can agree and identify an outlier. An all-member
quorum cannot complete repair with the target excluded. Target receipt-match
exceptions are deferred beyond the near term.

## 4. Install and validate the database pair

As the leader streams its pinned DB1 pages, each donor Proc accumulates one
whole-image canonical digest in page-number order. The leader sends the page
count and digest in a DB1 transfer-completion message for this session/boundary,
through ordinary local A/B/C output agreement. No separate donor hash pass,
full-image buffer, or cross-member DB1 vote is needed.

Before replacement, persist a repair marker outside DB1/DB2. Startup checks it
before normal reconciliation. It protects the entire DB2 plus three-DB1 install,
whose separate SQLite commits are not atomic as a set.

Use the tested in-memory-main connection with the recipient attached, streaming
DBPAGE writes in one transaction per database. Keep WAL/FULL. Truncation must be
last; receive transfer-completion metadata before truncation/commit. Skip SQLite's
reserved lock-byte page. Close/reopen before complete checks and normal SQL.
PLAN retains the detailed page-size, header, growth, and cache rules.

Unopenable or incompatible files use fresh recipients with matching page size
and auto-vacuum mode. Handle old main/WAL/SHM files only after old owners stop and
the marker is durable; overwriting page 1 does not reset cached auto-vacuum mode.

After reopen, verify each full DB1's page count and digest against DB1 transfer
completion before changing generation. Then claim fresh local generations and
verify A/B/C agreement. Reclassify installed DB2, check its page count, and hash
every group, including unchanged groups, against DB2 transfer completion. Also
check integrity and receipt compatibility with donated DB1. These full local
checks precede restricted catch-up and use the selected snapshot hashes; the
leader's live DB2 may have advanced or disagree. No second full scan is required
after catch-up. An incompatible pair cannot activate.

## 5. Catch up and activate

The installed target remains restricted while replaying retained Raft CMD/SYNC
entries. It still cannot vote or contribute replication ACKs to quorum decisions.
Reset the leader's old replication cursor, requests, retries, and replCancelled
state. Establish a new replication session that rejects pre-repair traffic,
including delayed same-term cancellation heartbeats.

If the required retained history is gone, fail and retry from a newer repair
boundary. Retention is not pinned indefinitely. Copying alone is not completion.

For activation, briefly pause new application/scrub CMD selection, finish the
current CMD/SYNC, and confirm the target has caught up to that completed boundary.
Commit `repair_complete` without counting the target. It records the session,
target, boundary, and at most one next repair node. The target applies it before
normal participation is authorized.

Durably removing the repair marker is activation and ends the target's deadline.
After that, this repair attempt must never overwrite the node again. Lost ready
ACKs or timeouts are resolved through durable completion queries, not reinstalling.
Obtain readiness, release snapshots, and resume command scheduling. Committed
completion alone does not prove the target has activated or is currently ready.

## 6. Schedule one additional repair

Choose the first disagreeing node in sorted ID order among completed reports;
include the leader if it loses any group or page-count vote. Missing responses
alone do not nominate a node. Persist this one choice with repair_complete.

After the original target is ready and quorum remains available without the
nominee, append an internal repair-target CMD. It returns 1 on the nominee and
0 elsewhere, without a user callback or hashing. Ordinary CMD/SYNC agreement
then produces REPAIR_OUTSIDE and Gate-coordinated shutdown. It is not an
application CMD batch for scrub frequency.

If the nominee is leader, it fences before appending SYNC; its successor finishes
the inherited CMD/SYNC. The next repair snapshot must follow that SYNC so replay
cannot fence the newly repaired node again. Consume nominations through committed
processing, survive elections, and discard nominations superseded by a newer repair.
Every subsequent target receives DB1 and DB2 through the same repair flow.

## Election safety

Copy the leader's DB1 term/vote; add no separate election-state file. Safety relies
on the fresh post-shutdown committed boundary, target exclusion, and vote freshness.
The remaining members must retain durable election state; this does not support
arbitrary simultaneous voter rebootstrap.
An old candidate's log is stale relative to that boundary. If the candidate itself
is later repaired, its new log must not reuse replies approving its old log.

Echo the request's candidate `termP` and `seqP` in each vote reply. Require both to
match the candidate's current requested log before counting a grant, alongside
existing term/sender/state checks. Preserve valid higher-term reply handling.
No campaign identifier is introduced. Both fields matter, and neither replaces
the fresh boundary or the prohibition on repair writes after activation.

A committed boundary does not prove the donor remains leader throughout transfer.
Cancel unfinished sessions on observed leader/term changes; queued old work must
respect session identity and activation finality. Temporary election tests support
this design, but permanent protocol and crash tests remain required.

## Cleanup, limits, and implementation

Only target and leader have repair timers. The leader releases followers' readers
on completion, cancellation, or expiry, retries release until acknowledged, and
advertises active session identity/absence in heartbeats. Followers also release
on term/leader changes, election, or shutdown. Keep existing watchdog behavior.

Bind work to target, attempt, leader, term, and snapshot. Slow local/remote work
ACKs acceptance quickly and reports completion separately. Hash in bounded steps;
stream pages with backpressure/checksums rather than keeping DB images in RAM.
Failures leave incomplete targets fenced; later attempts get fresh identities.

Failure to obtain a repair quorum aborts that repair, not the entire cluster.
Automatic recovery of cluster-wide REPAIR_NO_QUORUM remains outside this version.
Remove offline certify when online repair replaces it. Keep deterministic
intermediate mutations, coordinated ANALYZE instead of PRAGMA optimize, and the
existing custom-SQL-function validation limitation. VACUUM remains deferred.

Implement Node.js first for review, then matching Rust. Start with configuration,
lifecycle/marker and vote echoes; then snapshots/RPCs, voting/installation, and
catch-up/completion/follow-up fencing. Keep public types and consumer tests aligned.
Validate delayed votes/ACKs, leadership changes, interrupted installs and activation,
three/five-node quorum cases, damaged files, retention expiry, and realistic 10 GiB
transfer/WAL/memory behavior. The complete test agenda remains in [PLAN.md](PLAN.md).
