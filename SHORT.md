# Online repair: short plan

Reading guide to [PLAN.md](PLAN.md), which retains full implementation and test
details. Runtime support, local DB1 reconciliation, generation isolation,
scrubbing, retention, and Gate-coordinated fencing already exist.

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
- Keep the existing send contract; add no TCP requirement or replication-incarnation protocol.

## Configuration

| MonsterProc option | Proposed default | Meaning |
| --- | ---: | --- |
| repairPages | 256 | Pages combined into one DB2 group hash |
| repairTimeout | 900000 | Total milliseconds allowed for an attempt |

Both values must be positive integers to enable repair, or both zero to disable
it. Mixed zero/nonzero is invalid. Disabled repair still fences and shuts down.
The existing local hello exchange supplies these settings to Gate before DB open.
No cluster-wide configuration agreement mechanism is added.

Gate's optional `beforeRepair(context)` callback runs only when repair is enabled,
after owners stop and cleanup finishes. It may be asynchronous. Absence or true
permits repair; false or an exception leaves the node stopped. Report exceptions;
Supervisor respects a veto rather than restarting normal operation.

At 4 KiB/page, a group is 1 MiB. A 10 GiB DB2 has 10,240 groups and 160 KiB of raw
hashes. Existing keepTarget=100000 / keepTrigger=102000 defaults provide roughly
82 minutes of history at ten application CMD batches/second plus scrubbing.
Operators must size databases, retention, transfer, and catch-up capacity together.

## 1. Stop, inspect, and contact the leader

Runtime fences shut down through Gate. Startup failure to open any one DB1 copy
or DB2 also enters repair, without needing a DB1 fence write. In either case,
Supervisor finishes owner cleanup before consulting the optional beforeRepair.
Disabled repair or callback veto/failure leaves the node stopped, not restarting.

After callback approval, start the target's deadline, hash its unchanged DB2 in
groups, and ask every member who the leader is. Send the inventory to that leader.
The target is already outside Raft at first contact; no separate shutdown-proof
RPC is needed. It cannot vote, campaign, acknowledge normal replication, or serve
application commands. DB1 needs no target inventory because it is fully replaced.

Unreadable DB1 does not force full DB2 replacement. Use partial DB2 when its own
inventory is usable and installation compatible; otherwise fully replace DB2.
Discovery responses are hints; leader admission establishes the session.
Bind admission requests and ACKs to the discovered term. Remember higher terms
from valid Raft messages even before admission; delayed ACKs cannot establish an
older session. Once admitted, newer-term traffic cancels the attempt immediately.

The leader admits one target at a time and returns busy for another. It starts
its own deadline on admission. Retries resume the same attempt without extending
either deadline. The request fixes the group size used by all voters that session.

On admission, cancel the target's pending append/heartbeat requests and timers,
then remove its replication-map entry. Normal replication skips it throughout
repair; no retries can re-cancel it. Old ACKs no longer match pending request IDs.
This precedes repair_begin and does not depend on the later installation marker.

## 2. Commit a fresh boundary and pin snapshots

Briefly stop selecting new application/scrub CMDs and finish the current CMD/SYNC.
Then create a new current-term `repair_begin` entry, after the target stopped,
and commit it through a quorum excluding the target and its old ACKs.

Every eligible non-target member pins DB1 and DB2 when applying repair_begin at S,
before later commands, even if the first quorum has already reported. DB2 has a
completed receipt R, possibly earlier than S. Actually read to establish snapshots;
BEGIN alone is insufficient. Reports must identify this same S/R and entry hashes.
Do not wait for every member: a lagging member may replay to S, pin, then proceed.
A member already past S without its reader cannot substitute a newer snapshot.

The leader's DB1 donation includes the fresh entry and retained committed prefix
through S, with no speculative suffix. Healthy members then resume normal writes
and scrubs while keeping the readers open. Every hash and donated page comes from
those pinned views. This is not coordinated SQLite WAL checkpointing.

Another nonleader fence does not automatically interrupt repair; its repair waits
for admission. Continue while the donor is leader and needed votes/bytes are available.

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

One hash combines multiple ordered page-number/type/canonical-byte tuples. Keep
repair identity, snapshot boundary, and total page count outside that content hash
so unchanged target groups can match despite an older snapshot or different size.

The leader asks all followers to compare against the inventory. First require
quorum on S/R and their entry hashes, session, and page count, then on every group.
Winning member sets may differ by group. Missing/error results never count as
agreement; an empty difference list must confirm complete successful checking.
The first quorum does not fix the voter set: if A/B/C agree and C fences, D can
join with matching pinned context/count, letting A/B/D decide remaining groups.
Completed C votes remain useful. Waiting for D never extends the repair deadline.

Send all differing/missing groups, or every group for full replacement. Each
group is one transfer unit; repairPages bounds its work, buffering, and RPC size.
Use repairPages for DB1 transfer batches too. Relay follower bytes when needed.
Keep normal RPC checksums and local Proc agreement, without hashing incoming
groups at the leader or target. Write every supplied page and truncate any
excess target tail. Commit and reopen before the full installed-image hash
validation below; do not skip apparent no-op writes.

The leader's DB2 transfer-completion message supplies the winning page count,
group size, and complete ordered vector of quorum-winning group hashes, including
unchanged groups, for this session/boundary. No extra whole-DB2 hash or final
quorum-manifest vote is needed. Transfer completion does not mean validation or
activation has completed; it is separate from the optional repair_complete CMD.

## 4. Install and validate the database pair

Each donor Proc accumulates one whole-image digest while streaming pinned DB1
pages in canonical order. DB1 transfer completion carries page count and digest
for this session/boundary through ordinary local A/B/C output agreement. No extra
donor hash pass, full-image buffer, or cross-member DB1 vote is needed.

Before replacement, persist a repair marker outside DB1/DB2; startup checks it
before reconciliation. It protects the four-file install across separate commits.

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
every group, including unchanged groups, against DB2 transfer completion. Check
integrity and receipt compatibility with DB1 before activation. Compare the selected
snapshot hashes; the leader's live DB2 may have advanced or disagree.

## 5. Rejoin normally

Only the active repair handler owns maintenance writers and accepts matching
repair work. Before normal startup, finish/cancel pending writes, close writers,
cancel the repair timer, and retire that handler. Identity alone is insufficient:
late messages from the same completed attempt must not reopen its writer.

After validation, durably remove the repair marker and resume full normal Raft.
This activation ends the target's repair deadline. Ordinary replication catches
up from the installed state; there is no restricted catch-up state, final write
pause, completion-entry prerequisite, or second full scan after catch-up.

Report activation with `repair_installed` using the retry policy below. Stop on ACK, observed leader/term
change, shutdown/new fence, or a terminal reply that it no longer owns the attempt.
It restores fresh replication at its current head + 1 with unknown match progress;
backtracking finds the target. Duplicates must not reset progress. Abort/timeout
also restores the entry if still leader; leadership changes rebuild normally.
Release readers without waiting for catch-up or repair_complete. The target stays
in normal Raft; lost installed ACKs/timeouts never undo activation or permit old writes.

## 6. Schedule one additional repair

Choose the first disagreeing node in sorted ID order among completed reports;
include the leader if it loses any group or page-count vote. Missing responses
alone do not nominate a node. Keep this one unsent choice volatile.

After the first fresh successful data-append ACK from the repaired target, queue
one opportunistic repair_complete internal CMD containing only the next target ID.
With no nominee, omit it; repair_begin requires no matching repair_complete.
The CMD returns 1 on the nominee and 0 elsewhere, without a user callback or
page hashing. Ordinary outcome quorum supplies the waiting before REPAIR_OUTSIDE and
Gate shutdown; no separate readiness state is needed. A heartbeat ACK does not
qualify. Exclude this CMD from application CMD counts for scrub frequency.

Discard an unsent nomination on leadership change or a superseding repair.
Once appended, use normal CMD/SYNC recovery. An append timeout does not prove
noncommitment; do not independently resubmit the nomination.

If the nominee is leader, it fences before appending SYNC; its successor finishes
the inherited CMD/SYNC. The next repair snapshot must follow that SYNC so replay
cannot fence the newly repaired node again. No separate nomination queue is needed.
Every subsequent target receives DB1 and DB2 through the same repair flow.

## Election safety

Copy the leader's DB1 term/vote; add no separate election-state file. The fresh
post-shutdown committed boundary makes old candidate logs stale. If a candidate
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

## Cleanup and implementation

Installed/release RPCs send immediately, one in flight per peer/operation. Use
appendTimeout; on timeout wait retryms (defaults 1,500 ms + 150 ms). Each retry gets a
fresh CID for the same attempt. Release retries stop on ACK, leadership loss,
term change, or shutdown. Repair expiry starts release; it does not stop retries.
A release ACK confirms reader closure and retirement of pending creation; late
work cannot reopen it. Followers release on term/leader changes, election, or shutdown.
No repair-session heartbeat fields or follower repair timers; keep watchdogs.

Bind work to target, attempt, leader, term, and snapshot. Slow work ACKs acceptance
quickly, then reports completion. Hash in steps and stream with backpressure and
checksums. Incomplete targets stay fenced; later attempts get fresh identities.

Implement/test Node.js first; pause for user review and approval before starting Rust.
Remove offline certify when replaced; align public types and consumer tests.
Require deterministic intermediate mutations and ANALYZE instead of PRAGMA optimize.
The full implementation and protocol/10 GiB validation agenda is in [PLAN.md](PLAN.md).

## Limitations

- A delayed same-term replCancelled=true heartbeat can unnecessarily install
  REPAIR_NO_REPL after successful repair. Accept this possibility; any resulting
  repair is a fresh attempt with a fresh repair_begin, never an old installation.
- A first admission request can arrive after its target timed out, in the same
  term. The donor may hold replication/readers until its timeout or term change.
  Accept this bounded delay; the request cannot reopen retired target writers.
- Retention can overtake ordinary catch-up and trigger repair again. A lost ACK
  followed by enough pruning can also cancel replication unnecessarily. Sizing
  reduces these risks; repair does not pin retained history indefinitely.
- With majority quorums, three nodes need both peers; five need three of four.
  An all-member quorum cannot repair. Target receipt-match voting remains deferred.
- An opportunistic next-target nomination may be lost before commitment; no
  matching completion entry or eventual follow-up repair is guaranteed.
- Every repair copies full DB1 and rereads all installed DB1/DB2 for validation.
  The fifteen-minute default is not measured 10 GiB end-to-end performance.
- Custom SQL functions needed by separate validation connections are unsupported;
  ordinary CHECK constraints are supported. VACUUM support remains deferred.
- Failed repair voting aborts that attempt. Cluster-wide REPAIR_NO_QUORUM recovery
  is out of scope; the remaining members must retain durable election state.
