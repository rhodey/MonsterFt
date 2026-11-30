# Completing online repair

Working implementation plan, 2026-11-30. Runtime support, local DB1 reconciliation,
generation isolation, scrubbing, retention, and Gate-coordinated repair fences
already exist. This document covers the remaining online repair work. The
recovery rules below still require the specified tests before implementation
can be considered ready.

## Scope

- Only the initiating unhealthy node receives repair writes. Other members keep
  their own databases unchanged and provide pinned read snapshots and votes.
- The leader coordinates repair and is always the target's outward donor. The
  target always receives DB1 and DB2, even when its original problem concerns
  only one database. DB2 can use replacement groups; DB1 is a full donation.
- DB1 comes from the leader's locally reconciled Proc A/B/C copies, through
  ordinary local output agreement. Other cluster members do not vote on DB1.
- Every DB2 group requires the configured cluster quorum. Ask all other members;
  the target's old hashes are a comparison inventory, not votes.
- If the leader loses a group vote, it fetches that group's winning bytes from
  an agreeing follower and relays them to the target. It does not repair itself
  during this attempt.
- Record at most one additional node for a subsequent repair. Start that repair
  through an internal CMD after the initiating target has rejoined.
- Keep WAL and synchronous=FULL. Transfer pages, never apply changesets or
  patchsets. Continue to require deterministic application execution and matching
  operational SQLite/runtime settings. No compatibility migration or new
  cluster-wide configuration agreement mechanism is planned.
- Remove the old public offline certify operation when the online path replaces
  it. Choosing an arbitrary source after cluster-wide loss of trustworthy quorum
  remains outside automatic repair; removing certify does not introduce that
  fallback.

Preserve the application contract needed for continued page equality after
repair: intermediate mutations and their order must be deterministic, not just
final rows or outcomes. Dependencies on connection state inherited from earlier
commands remain unsupported. Mutating maintenance must run at coordinated
Monster/Raft command boundaries; direct users to explicit ANALYZE instead of
PRAGMA optimize. VACUUM support remains deferred beyond the near term.

## Configuration and sizing

Proposed defaults:

| Option | Default | Meaning |
| --- | ---: | --- |
| repairPages | 256 | Consecutive DB2 pages combined into one hash group |
| repairTimeout | 900000 | Total milliseconds allowed for one repair attempt |

Both options must be positive integers to enable repair, or both must be zero
to disable it. A mixed zero/nonzero pair is invalid. Disabling repair does not
disable fences or shutdown.

Put these numeric settings in MonsterProc options beside scrub and retention
settings. Normalize them before opening databases and return the effective
values in the existing local hello exchange, so Gate knows the settings even
when DB1 cannot open. Local A/B/C agreement remains the existing requirement.

Add an optional Gate option, provisionally `beforeRepair(context)`, returning a
boolean or Promise<boolean>. It runs after the normal owners have stopped and
cleanup has finished, only when repair is enabled. Absence permits repair;
true permits it; false leaves the node fenced and stopped. An exception reports
the error and leaves the node stopped. Context identifies the node and reason.
Supervisor must not turn a veto into an ordinary automatic restart. Hosts that
manage owners themselves must provide the same shutdown-completed boundary.

At 4096 bytes per page, 256 pages is 1 MiB. A 10 GiB DB2 has 2,621,440 pages,
10,240 groups, and 160 KiB of raw 16-byte group hashes before framing. Group
size controls replacement amplification; it does not require a whole group to
fit in one transport frame.

The existing keepTarget=100000 and keepTrigger=102000 defaults leave approximately
82 minutes of retained history at ten application CMD batches per second plus
command-triggered scrubbing: about 20.2 CMD/SYNC log entries per second. Fifteen
minutes consumes about 18,180 entries at that rate. Elections, other control
entries, actual workload, and catch-up speed change this estimate.

There is no measured 10 GiB end-to-end repair throughput result yet. Transferring
10 GiB alone within fifteen minutes needs about 11.4 MiB/s; hashing, DB1 copying,
WAL/FULL writes, validation, and replay require additional time. Operators must
size database partitions and retention together. These defaults are an initial
budget, not a guarantee that an arbitrary 10 GiB database repairs in that time.

## Lifecycle and deadlines

The target progresses through:

```text
fenced -> owners stopped -> callback -> inventory/discovery -> admitted
       -> snapshot/votes -> install -> catch-up -> completion -> normal operation
```

Use the existing Gate-coordinated shutdown for REPAIR_OUTSIDE, REPAIR_NO_REPL,
and REPAIR_NO_QUORUM. Do not change Proc watchdog behavior. Normal close and
cleanup remain possible. Startup failure caused by an unreadable DB1 or DB2
also needs an explicit route into repair-only startup, instead of repeatedly
attempting normal reconciliation.

Gate stopping is not proof that all owners have exited. With Supervisor, the
callback and repair startup follow `_stopRun` termination, reaping, and cleanup.
Repair-only startup must work without successfully opening the old databases.
It must not start elections, vote, acknowledge normal replication, or accept
application commands.

Start the target's deadline before inventory hashing and leader discovery. It
covers admission, hashing, transfer, installation, validation, catch-up, and
activation. Retries and redirects within the attempt do not reset it.

The leader starts its own deadline when it first admits the request. Repeated
requests for that attempt resume or acknowledge existing work without extending
the original deadline. Another target receives busy. An expired attempt must
release its resources before a new attempt is admitted.

The admitted request fixes the number of pages per hash group for that session;
all voters use it when hashing. Their own repairPages defaults do not silently
change the requested grouping. Each endpoint still uses its own repairTimeout
budget.

Only the target and leader need repair-specific timers. The leader explicitly
releases followers' readers on completion, cancellation, or expiry. Make release
idempotent and retry it until acknowledged. Advertise the active repair identity,
or its absence, in ordinary heartbeats so losing one release message cannot
retain a reader indefinitely. Followers also release on term change, known
leader loss/change, their own transition into an election, or local shutdown.
This uses existing liveness mechanisms rather than a separate follower repair
timer. Long hashing work must yield so those mechanisms can run.

An interrupted or expired target remains fenced. A later attempt starts with a
new identity and a new deadline after cleanup; it cannot renew old snapshots.
Supervisor retry delay can separate attempts. There is no durable per-page
resume bitmap in the first version.

## Inventory, discovery, and RPC work

After all normal writers stop, hash the target's DB2 in fixed groups. Keep its
image unchanged until installation. DB1 does not need a cross-member comparison
inventory because it is always fully replaced.

If either database cannot open or the target's allocation/schema metadata cannot
be classified reliably, request full DB1 and DB2 replacement. A readable but
unusable inventory must not prevent recovery. Do not require an unhealthy target
to pass integrity checking before it may request help.

Ask every member for its current leader and term. Treat these responses as
discovery hints; admission and the new committed repair entry below establish
the actual leader/session. Redirect or rediscover on leadership changes.

Identify a session by target, fresh attempt identity, leader, leader term, and
the committed repair boundary once established. Bind every work request, result,
and page stream to that session. Late messages from another attempt cannot
resume installation or release a newer reader.

Slow work uses a quick acceptance ACK followed by a separate completion result.
Acceptance does not mean hashes are ready or pages are installed. Apply the same
pattern to local work, so existing local RPC timeouts do not require a full-image
hash to finish within one ordinary local request.

Hash in bounded steps or dedicated readers while ordinary ticks, heartbeats,
and control messages continue. Cache compact hash vectors and classification
metadata for the pinned image, not the database's page contents. Stream bytes
with backpressure and existing transport checksums. Retry operation identities
idempotently; ordinary forwarded application CMD retries are not a substitute
for repair-operation deduplication.

## A fresh committed repair boundary

A shared snapshot means the same applied Raft boundary and DB2 receipt, not
simultaneous wall-clock reads or matching SQLite WAL checkpoints.

1. Confirm the target has stopped normal participation. Stop selecting new
   application and scrub CMDs temporarily, and finish the current CMD/SYNC.
2. Create a new internal `repair_begin` Raft entry in the leader's current term,
   identifying this attempt. It must be created after the target stopped, not
   recycled from an earlier attempt. Commit it using the configured quorum
   without counting the target or its old acknowledgments.
3. Applying that entry establishes the boundary S. Pin DB1 after that boundary
   is durable, and DB2 at its associated completed receipt R. There must be no
   unfinished application command. Actually read each database to establish
   the SQLite snapshot; BEGIN alone is insufficient.
4. A participating member pins before applying later commands. Reports identify
   S and its entry hash, R and its entry hash, the session, and DB2 page count.
   A member that did not preserve this boundary cannot substitute a later view.
5. Resume application and scrub CMDs once the required snapshots are pinned.
   Hash and transfer from those readers while normal writes continue. Members
   that join the vote late must still have pinned the original boundary.

The leader's DB1 donation contains the newly committed repair entry itself and
the retained committed prefix through S. Capture it before appending later work
so the donated image has no speculative suffix beyond S. It contains the scrub
cursor and other durable protocol metadata at S. The DB2 receipt R may have a
smaller sequence because DB1 advances over control entries and SYNC as well.

Do not open maintenance writers on healthy followers. Only read connections
are needed there. Snapshot cancellation does not alter their live databases.

Normal command agreement and scrubbing remain enabled after the brief barrier.
If either detects another fault and fences a participant during copying, the
session can fail and restart with the new leader. Deferring the planned next
repair does not suppress existing fault detection or guarantee uninterrupted
availability through additional failures.

## DB1 election state and old messages

The chosen direction is still to install the leader's DB1, including its current
term and vote for itself. Do not add a separate persistent election-state file.
However, copying that vote row alone is not the recovery argument: the target
may previously have voted in a higher, unsuccessful election term.

The fresh repair boundary is required for rejoining as well as page reads. It
was created after the target stopped voting, committed without it, and is present
in its replacement log before it may vote again. A previously unsuccessful
higher-term candidate lacks this new entry. Raft's log-freshness rule then
prevents that old campaign from obtaining the votes needed from the repaired
target and the members holding the boundary. A previously elected higher-term
leader would already have a voter quorum whose durable terms prevent committing
the lower-term repair entry in the first place.

Echo the vote request's existing `termP` and `seqP` fields in the vote reply.
These identify the candidate's requested log, not the responding voter's log.
Before counting a granted vote, the candidate requires both fields to match
its current requested log, in addition to the existing sender, candidate-state,
and election-term checks. Do not introduce a campaign identifier or separate
campaign state for this purpose.

Ordinary elections advance the term. Repair can reuse an earlier numeric term,
but its fresh committed entry makes the restored log newer than the candidate's
pre-repair log. The echoed coordinates therefore reject an old reply delivered
after the candidate itself has been repaired. Replication that changes a
candidate's log first makes it a follower; the requested log remains fixed while
it can count votes for that election.

This is a proposed recovery extension to ordinary Raft, whose normal restart
rules preserve term and vote. Its fresh-entry, one-target-at-a-time, stable
remaining-members, and vote-reply log-freshness conditions are required; do not
generalize it to arbitrary erasure/rebootstrap of several voters. Validate the
specific schedules listed below before relying on it. The underlying election
and log-freshness rules are in the [Raft paper](https://raft.github.io/raft.pdf),
especially Figure 2 and sections 5.2 and 5.4.

Separately, bind resumed replication to the target's new repair incarnation.
On rejoin the leader discards its old requests, retries, match/next state, and
replCancelled flag for that target, then establishes the new replication session.
The target rejects append/heartbeat traffic addressed to its old incarnation.
This covers delayed same-term replCancelled=true heartbeats; clearing a leader
boolean or flushing a particular transport queue does not cover delayed wire
messages. A new leader establishes a fresh session through the same handshake.

## Canonical groups and quorum decisions

Read comparison and donation bytes through sqlite_dbpage in the pinned
transaction, including its visible WAL content. Equality means matching canonical
page views, not identical main database files, WAL files, or filesystem layout.

Retain the established canonical page representation:

| Type | Hash and transfer representation |
| --- | --- |
| Ordinary | Page number and unchanged bytes |
| Page 1 | Zero-based bytes 24–27 and 92–95 normalized to zero |
| Generation, DB2 only | Valid deterministic monsterft_generation page template |
| Freelist leaf | Full page of zeros |

Classification comes from each reader's own pinned metadata. Freelist trunks,
allocation metadata, schema, and ordinary unused bytes are not otherwise masked.
Page numbers and normalization types are included in each group digest. The
reserved lock-byte page has its SQLite-defined read representation and is never
written during installation.

Reuse the existing generation-page validation and canonicalization. Resolve its
root from the same snapshot's schema rather than hardcoding a page number; a
damaged generation page must not be hidden by blindly substituting a template.
Retain the supported format's restriction to zero extension-reserved page bytes.

Use a repair-specific digest over the format/domain, group start and actual
length, and ordered page-number/type/canonical-byte tuples. This is one digest
over multiple pages. Do not reuse the scrub digest unchanged: it includes total
page count and cycle end, which would make unchanged target groups disagree
merely because its older database has a different size. The repair session and
checkpoint are bound in the enclosing protocol, not mixed into a content hash
that must compare old target pages with a newer snapshot. Page count is voted
separately; the last group's actual length still affects its digest.

The leader forwards the target inventory to all followers. A result can encode
agreement with those baseline hashes and list only differences, but it must
explicitly cover every group in that member's image. An empty difference list
is useful only with a successful complete result and matching context. Missing
or failed work is not an agreement vote.

First establish a quorum on the snapshot context and DB2 page count. Then require
the configured quorum for every group within that image, using eligible members
with that context and count. The agreeing member set may differ between groups.
One member contributes one vote regardless of its three local Procs. The initial
target contributes none. Never reduce quorum because a member is unavailable.

This version excludes the target even when its readable DB2 receipt matches the
voters' receipt. A conditional same-receipt voting exception is deferred beyond
the near term; do not add eligibility checks or catch-up work to enable it.

The leader can proceed once every group has a winner. It need not await every
slow member after enough votes arrive. If a group cannot possibly reach quorum,
fail the attempt; otherwise wait within the deadline. A missing response alone
is not evidence to nominate that node for repair.

Compare the target inventory with the winning groups. Send each differing or
missing group in full; truncate an excess target tail to the winning page count.
If full replacement was requested, send every group. The leader serves groups
where its own bytes win and fetches other groups from an agreeing follower's
same pinned snapshot. Verify fetched bytes against the selected group digest
before relaying them. The target communicates only with the leader for donation.

Replacement payloads include the winning group digest, page numbers,
normalization types, and canonical bytes. The target checks these tuples against
the selected digest without reclassifying them through its damaged metadata.
It writes every supplied page except SQLite's unwritable reserved page.
Do not add target-side no-op skipping.

There is no extra final round asking a quorum to endorse a complete manifest.
All-group voting already supplies the winning hashes; retain that compact vector
for transfer and final local verification. The leader sends a DB2
transfer-completion message containing the quorum-selected page count, group
size, and complete ordered vector of winning group hashes, including groups
that needed no replacement. Bind it to the same repair session and boundary as
the page transfers. No additional whole-DB2 digest is required. This message
finishes donation; it does not declare installation, validation, or activation
complete and is distinct from the later Raft repair_complete entry. At the
default 10 GiB example, the vector is about 160 KiB before framing.

In a three-node cluster the two non-target members must agree on every group.
If they disagree, no winner exists. In five nodes, three of the remaining four
can agree and identify an additional outlier. A configuration whose quorum
requires every member cannot complete repair with the target excluded. Serial
repair does not eliminate these availability limits.

## DB1 transfer and completion digest

Stream the full DB1 from the leader's pinned canonical page view at S. Each
donor Proc accumulates one whole-image digest in canonical page-number order
while streaming, including the dimensions, page numbers, normalization types,
and canonical bytes used by the existing DB1 image digest. This needs neither
a separate donor hashing pass nor a database-sized buffer.

The leader sends the expected page count and digest in a DB1 transfer-completion
message bound to the repair session and boundary. The page outputs and this
message pass through ordinary local Proc A/B/C output agreement. Other cluster
members do not vote on DB1, and DB1 needs no group-hash inventory. The target
retains this digest for post-install verification of each of its three copies;
transfer completion alone does not mean those checks have passed.

## Installation and validation

Before replacing anything, durably record repair-in-progress outside the DB1
and DB2 files being replaced. Startup checks it before normal ownership claims
or reconciliation. It identifies the attempt and installed boundary when known;
it is not an election-state journal.

Use the demonstrated maintenance connection: an in-memory main database with
the recipient attached, writing through main.sqlite_dbpage with the recipient
schema selected explicitly. Keep WAL and synchronous=FULL. Stream into one
transaction per database, not one commit per group. Healthy donors never take
this write path. Receive each database's transfer-completion metadata before
its final truncation and commit.

Replace DB2 and each of the target's three DB1 copies while the marker remains
set. These are separate commits; the marker prevents a partly replaced set from
entering normal operation. Verify the donated DB1 images before assigning a
fresh local generation to all owners, as described below. DB2's generation
remains node-local; DB1 does not require cross-member page equality.

Preserve the tested installation rules:

- Do not require an earlier-pages-first order. Keep the final truncation marker
  `(pageCount + 1, NULL)` last; omit it at SQLite's maximum page count.
- Skip the reserved lock-byte page. At 4096 bytes it is page 262145, so the
  default sizing example crosses it.
- Handle normalized page-1 transfer bytes with a valid recipient header and
  SQLite's counter updates. Compare the resulting canonical view, not raw
  counter values.
- Precommit reads cannot see all newly grown pages through DBPAGE's old B-tree
  page count. Complete verification must include a close/reopen after commit.
- Close maintenance/schema-cached connections before normal SQL use resumes.

For an unopenable or incompatible recipient, create fresh recipients compatible
with the donated page size and auto-vacuum mode before streaming full images.
Do not assume replacing page 1 changes the old connection's cached auto-vacuum
mode. Remove or replace old main/WAL/SHM sets only after every old owner closes,
with the repair marker already durable. Matching auto-vacuum modes, not a blanket
requirement for NONE, are the existing tested direction.

After reopen, verify each donated DB1's page count and complete canonical digest
against the values in DB1 transfer completion, before changing generation. Then
claim the fresh local generation and verify target A/B/C agreement.

For DB2, use the reopened installed database's metadata to classify its pages,
verify its total page count, and recompute every canonical group hash, including
groups that received no writes. Compare the complete ordered vector against
DB2 transfer completion and check database integrity. Generation substitution
allows this comparison with the fresh token. These are full local read/hash
checks even for a small repair. They compare with the quorum-selected snapshot,
which can differ from the leader's own DB2 when it relays winning follower pages.
No new quorum vote or comparison with the donor's advancing live database is
needed. Finish these checks before restricted catch-up; final activation after
catch-up uses the completed receipt confirmation, not another full image scan.

The quorum-selected DB2 receipt must match the donated leader DB1's completed
command/checkpoint state. Relaying a winning DB2 group does not authorize inventing
different DB1 metadata. If this pair is incompatible, abort rather than activate
it; the current leader cannot supply this repair pair.

Normal CHECK constraints are supported. The existing limitation on separate
validation connections needing application-defined SQL function registrations
remains; support for those DB2 schemas is not introduced here. See the existing
limitations in [doc/DBPAGE.md](doc/DBPAGE.md) and installation evidence in
[doc/DB2-PAGE-EQUALITY.md](doc/DB2-PAGE-EQUALITY.md).

## Catch-up, activation, and retained history

An installed snapshot is not yet a completed repair. Keep the node in a restricted
catch-up mode: receive retained Raft entries and execute normal CMD/SYNC replay,
but do not campaign, vote, serve commands, or contribute to quorum decisions.
Never apply patchsets. Repair progress replies must not count as ordinary Raft
replication acknowledgments while the node remains excluded.

Use the new replication session and initialize progress from proved boundary S,
not from the old leader replication cursor. The leader must still have the
required suffix and predecessor available. If retention has advanced past what
the target needs, fail and begin a later repair at a fresh boundary; do not
immediately expose the target to another normal REPAIR_NO_REPL shutdown loop.
The first version does not pin retained history indefinitely for repair.

Catch up through an explicitly chosen completed command boundary. Briefly stop
selecting new application/scrub CMDs for final activation, finish the current
CMD/SYNC, and obtain the target's applied checkpoint/receipt confirmation. This
gives completion a definite boundary while avoiding a pause for the full copy.

Commit a `repair_complete` control entry, excluding the target from its commit
quorum, containing the session, repaired node, completion boundary, and at most
one next repair node. Persist its effect in DB1, including any pending nomination.
Have the target receive and apply this entry before authorizing normal operation.
Clear its durable repair marker only after the validated database pair and this
completion state are durable. Obtain a ready acknowledgment from the activated
target, release snapshots, and resume command scheduling.

Durable marker removal is the target's activation point and ends its repair
deadline. Once activated, a timeout or lost ready acknowledgment must not undo
activation or reinstall its databases. A donor timeout can still release readers
and resolve completion by query. Conversely, committing repair_complete alone
authorizes activation; it does not prove the target has activated or is ready.

A lost completion reply is not a reason to reinstall over a node already running
normally. Resolve it by querying durable completion/session state. A successor
leader can recover committed completion and a pending nomination from DB1. If
completion never committed, the still-restricted target can restart repair and
the all-group vote will rediscover disagreements. A term/leader change invalidates
uncompleted snapshot sessions; it does not erase committed completion records.

Do not begin the next planned fence until the repaired node is currently ready
and enough members excluding the nominated node can still provide the configured
quorum. Readiness is checked again after leadership changes. This avoids treating
the last page ACK as proof that another member can safely be taken offline.

## One subsequent repair at a time

Among members whose completed reports disagree with the selected DB2 image,
choose the first node in the existing sorted node-ID order, excluding the current
target. Include the leader itself if it disagrees. The choice is among actual
reports received before the decision closes, not a promise that an unavailable
lower-ID member has been examined. Page-count disagreement also qualifies.

The nomination can remain volatile during transfer. Persist the single choice
with repair_complete before activating the target. This avoids a durable queue
of every disagreeing member. A later repair votes on every group again and can
discover the next outlier, subject to the same quorum and availability limits.

After completion and readiness, append an internal repair-target CMD containing
the nominated node ID and nomination identity. Apply produces one fixed outcome:
1 on that node, 0 on all others. It invokes no user callback and does no page
hashing. It otherwise uses the ordinary CMD receipt, outcome, and SYNC mechanism.
Do not count it as an application CMD batch for scrub frequency.

The result intentionally places the nominated node outside the agreeing outcome
quorum, using REPAIR_OUTSIDE and the existing Gate-coordinated shutdown. If the
nominated node is the leader, current behavior fences it in decide() before
appending SYNC. The successor finishes the inherited pending CMD/SYNC before
admitting a repair snapshot. Do not require that departing leader to finish SYNC.

Consume the nomination through committed CMD processing, not when an RPC is
sent. Existing pending-command recovery handles a crash between CMD and SYNC.
An already-completed newer repair of the nominated node cancels an older pending
nomination. The nominated node's next donated snapshot must be after this CMD's
completed SYNC, so catch-up cannot replay that same instruction into a fresh fence.

The nominated node then becomes the sole target of another full protocol cycle,
including leader DB1 donation and partial/full DB2 repair. There is no separate
DB2-only in-place repair path for these later nodes.

## Failure behavior

- Timeout, leadership loss, or term change cancels unfinished work and releases
  readers and any temporary command-selection pause. Partial installation remains
  protected by the durable repair marker.
- An unavailable or vetoed target remains fenced. Other members continue normal
  operation if ordinary quorum permits it.
- If DB2 voting cannot produce a quorum image, fail this repair. Do not turn an
  unsuccessful repair RPC into a new cluster-wide REPAIR_NO_QUORUM CMD/SYNC.
  The existing ordinary command no-quorum behavior remains unchanged.
- If normal operation fences another member during transfer, ordinary safety
  checks take precedence. The repair may need to abort and rediscover a leader.
- In a cluster already shut down by REPAIR_NO_QUORUM, there may be no leader or
  eligible quorum to answer discovery. Remain fenced; arbitrary donor selection
  and cluster-wide disaster recovery are outside this version.

## Implementation and validation sequence

Implement Node.js first for review, then the matching Rust behavior. Keep public
declarations and consumer tests aligned with new options and lifecycle hooks.

1. Add repair configuration, Gate/Supervisor repair-only lifecycle, callback,
   durable interruption marker, and vote replies echoing candidate termP/seqP.
   Test vetoes, unreadable startup, forced owner cleanup, and rejection of votes
   whose echoed log coordinates differ from the candidate's current request.
2. Add fresh repair boundaries, pinned readers, session admission, asynchronous
   work replies, fixed deadlines, and reliable release. Test continued writes,
   lost release messages, delayed work, term changes, and leader step-down.
3. Add streaming target inventories, all-group voting, follower-byte relay,
   partial/full donation, and attached-target installation. Exercise both local
   Proc agreement and actual framed RPC paths.
4. Add restricted catch-up, incarnation-aware replication restart, committed
   completion, activation, and the one-node follow-up CMD. Remove certify's
   public API, CLI, exports, and obsolete tests when the replacement is ready.
5. Port the reviewed implementation and tests to Rust without expanding scope
   or adding guards beyond the agreed Node.js behavior.

Required protocol tests include:

- Three-node success and disagreement without quorum; five-node per-group
  quorum winners, a losing leader relaying bytes, different winning member sets,
  missing reports, page-count disagreement, and unsupported all-member quorum.
  Verify target hashes never contribute votes, including when its receipt matches.
- Higher-term unsuccessful elections before target failure; creation of a fresh
  repair entry after shutdown; rejection of an older donated checkpoint; and a
  genuinely elected higher-term leader preventing the old leader's barrier.
- The successive-repair delayed-vote schedule: an old candidate and one of its
  voters are both repaired, the candidate reuses the old numeric term with a
  newer log, and an old vote arrives. Its echoed termP/seqP must prevent it from
  counting. Test replies echoing the candidate's requested coordinates even when
  the voter's own log differs, mismatches in either coordinate, and valid fresh
  replies. Include delayed requests, reordered replies, and repeated leadership
  changes in model/simulation testing of the recovery argument, not just the
  ordinary happy path.
- Delayed pre-repair replCancelled heartbeats, stale replication ACKs, and new
  leader handshake after repair. No old frame may fence or advance the new run.
- Crashes before/after every DB2/DB1 commit, generation claim, reopen validation,
  completion commit, marker removal, and activation ACK. No mixed database pair
  may enter normal operation, and lost replies must not duplicate a follow-up
  fence or reinstall over a successfully rejoined node.
- Leader nominated next: the first target is available before leader shutdown,
  the successor resolves CMD/SYNC, and the next snapshot cannot replay the same
  nomination. Also test two additional outliers repaired across successive cycles.
- Broken target classification, unreadable databases, incompatible auto-vacuum
  headers, growing/shrinking images, normalized page 1, generation replacement,
  freelist leaves, and continuation of deterministic writes after installation.
  Verify the full DB1 donation before changing generation, then local A/B/C
  agreement and DB1/DB2 pairing after the fresh generation claims.
- Transfer-completion metadata and post-reopen validation: DB1 whole-image
  digest mismatches, DB2 page-count/group mismatches including unchanged groups,
  and winning groups relayed from a follower whose bytes differ from the leader's.
- Streaming memory use and a realistic 10 GiB full DB1/DB2 repair budget with
  normal writes continuing, WAL growth, sync=FULL, validation, and catch-up.
  Cover the reserved lock-byte page and retention expiry during transfer.

Existing page experiments establish useful SQLite behavior, not completion of
these RPC, lifecycle, election, and crash-recovery tests.
