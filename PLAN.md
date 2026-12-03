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
- Select at most one additional node for an opportunistic subsequent repair.
  Schedule its internal CMD after a fresh successful data-append ACK from the
  initiating target, which has already rejoined normal Raft operation.
- Keep WAL and synchronous=FULL. Transfer pages, never apply changesets or
  patchsets. Continue to require deterministic application execution and matching
  operational SQLite/runtime settings. No compatibility migration or new
  cluster-wide configuration agreement mechanism is planned.
- Keep the existing send/receive contract. Do not require TCP-like delivery or
  add a replication-incarnation wire protocol. Retain the vote-coordinate echoes
  and the active repair handler's protection against late installation work.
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
size controls replacement amplification, per-group work, transfer buffering,
and RPC size. Transfer each DB2 group as one unit without subdivision. Use
repairPages for DB1 transfer batches as well.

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
fenced or startup open failure -> owners stopped -> callback
       -> inventory/discovery -> admitted -> snapshot/votes
       -> install/validate -> durable activation
       -> normal Raft operation, including ordinary replication catch-up
```

Use the existing Gate-coordinated shutdown for REPAIR_OUTSIDE, REPAIR_NO_REPL,
and REPAIR_NO_QUORUM. Do not change Proc watchdog behavior. Normal close and
cleanup remain possible. Failure to open any one of the three local DB1 copies,
or DB2, also enters the repair flow: stop the failed startup, finish owner cleanup,
then consult beforeRepair if repair is enabled. Absence or true permits repair;
disabled repair, a veto, or callback failure leaves the node stopped. Do not
repeatedly retry normal startup or require all three DB1 copies to be unreadable.
This entry path needs no successful write of a repair fence into an unreadable
DB1. Readable DB2 remains eligible for partial replacement independently.

Gate stopping is not proof that all owners have exited. With Supervisor, the
callback and repair startup follow `_stopRun` termination, reaping, and cleanup.
Repair-only startup must work without successfully opening the old databases.
It must not start elections, vote, acknowledge normal replication, or accept
application commands.

Start the target's deadline before inventory hashing and leader discovery. It
covers admission, hashing, transfer, installation, validation, and durable
activation. Ordinary replication catch-up follows activation and is outside
this repair deadline. Retries and redirects within the attempt do not reset it.

The leader starts its own deadline when it first admits the request. Repeated
requests for that attempt resume or acknowledge existing work without extending
the original deadline. Another target receives busy. An expired attempt must
release its resources before a new attempt is admitted.

The admitted request fixes the number of pages per hash group for that session;
all voters use it when hashing. Their own repairPages defaults do not silently
change the requested grouping. Each endpoint still uses its own repairTimeout
budget.

Only the target and leader need repair deadlines. Explicit release uses the
retry policy below; ordinary Raft heartbeats need no repair-session metadata.
Followers also release on observed term change, known leader loss/change, their
own transition into an election, or local shutdown. This uses existing liveness
mechanisms rather than a separate follower repair timer. Long hashing work must
yield so those mechanisms can run.

An interrupted or expired target remains fenced. A later attempt starts with a
new identity and a new deadline after cleanup; it cannot renew old snapshots.
Supervisor retry delay can separate attempts. There is no durable per-page
resume bitmap in the first version. After durable activation, expiry cannot
return that attempt to installation or undo normal participation.

## Hold replication during the admitted repair

On admission, before appending repair_begin, cancel the target's pending append
and heartbeat requests and their timers, remove their request IDs, cancel its
retry timer, and remove its entry from the leader's replication map. Old ACKs
then have no request to complete. The target has already stopped normal Raft;
this volatile leader cleanup does not depend on the durable installation marker.

Keep that map entry absent while the admitted repair runs. Existing replication
and heartbeat loops skip it, and commitment calculations treat its missing
progress as unknown. There are no normal replication retries that can set
replCancelled again during this interval. Repair RPCs continue independently.

When the installed, validated, and activated target reports `repair_installed`, recreate
ordinary fresh replication state: nextIndex at the leader's current head plus
one, matchIndex unknown, and cancellation clear. Existing REPL_BACKTRACK replies
carry logSeq hints to find the target's position; no special start at S is needed.
Restore ordinary state on repair abort/timeout too if still leader. Leadership
changes already discard and rebuild replication state normally. Cleanup and
duplicate installed notifications must not reset progress after it has been restored.

The installed notification uses the explicit retry policy below; donor timeout also
releases the replication hold. Do not wait for a data-append ACK before restoring
replication. That ACK only triggers the optional subsequent repair command.

## Installed notification and reader-release retries

These two operations share a small, explicit policy, not an assumed universal
RPC retry mechanism. Send immediately and keep one request in flight per peer
and logical operation. Use existing appendTimeout as the response timeout;
after timeout, wait existing retryms = max(2, electionTimeout * 0.1) before
retrying. Current defaults mean a 1,500 ms response timeout followed by a 150 ms
delay. Each retry gets a fresh request CID and retains the same repair attempt
and boundary. Duplicate operations complete idempotently.

For `repair_installed`, stop retrying on ACK, observed leader/term change,
shutdown or a new fence, or a terminal response that the old donor no longer
owns the attempt. The target remains in normal Raft operation while notifying;
stopping these retries cannot undo activation. The donor processes the installed notification
once, restoring replication and starting reader release; duplicate installed
notifications must not reset replication progress. Its installed ACK need not wait
for every follower's release ACK.

For reader release, send on completion, cancellation, or expiry. Retry each
follower until ACK, leadership loss, term change, or local shutdown. Expiry of
repairTimeout starts cleanup and must not stop release retries. Followers that
have not yet observed the leader's term change still release when they enter
their own election or otherwise learn the leader has changed.

A release ACK means the matching reader is closed and pending creation/work
for that attempt is retired, not merely that cleanup was queued. Remember that
retirement even if release arrives before a delayed pin request or application
of repair_begin. Late work must not create or reopen that attempt's reader after
the ACK. Release remains idempotent and cannot affect a newer attempt's reader.
These rules provide cleanup without adding active-session fields to heartbeats.

## Inventory, discovery, and RPC work

After all normal writers stop, hash the target's DB2 in fixed groups. Keep its
image unchanged until installation. DB1 does not need a cross-member comparison
inventory because it is always fully replaced.

Unreadable target DB1, including all three local copies, does not force full DB2
replacement. DB2's inventory uses its own pages and metadata, independently of
target DB1 or an old DB1/DB2 receipt match. Use partial DB2 replacement whenever
that inventory is usable and the recipient supports compatible installation.

If DB2 cannot open, its required pages cannot be read, its allocation/schema
metadata cannot be classified reliably, or it requires a fresh compatible
recipient, fully replace DB2. DB1 is fully replaced in either case. An unusable
inventory must not prevent recovery; do not require an unhealthy target to pass
integrity checking before it may request help. Post-install pairing checks use
the newly donated DB1.

Ask every member for its current leader and term. Treat these responses as
discovery hints; admission and the new committed repair entry below establish
the actual leader/session. Redirect or rediscover on leadership changes.
Admission requests and ACKs must match the discovered leader term. Throughout
discovery and admission, remember the highest term observed in valid Raft append
or vote-request messages. Do not accept admission below that term, including
when its ACK was delayed. Record the accepted admission before continuing to
snapshot discovery so subsequent higher-term traffic immediately cancels it.

Identify a session by target, fresh attempt identity, leader, leader term, and
the committed repair boundary once established. Bind every work request, result,
and page stream to that session. Late messages from another attempt cannot
resume installation or release a newer reader.

Only the active repair handler owns maintenance writers and accepts matching
page work. A correct identity alone does not authorize writes after that handler
has retired. Before normal startup, finish or cancel all outstanding write work,
close the writers, cancel the repair timer, and retire the handler as part of
durable activation. Late messages or callbacks cannot create a new writer or
restart that attempt. This needs no per-page durable tracking or database read
for each RPC; ordinary Raft processing never opens repair writers.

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
4. Every eligible non-target member pins when it applies repair_begin, before
   applying later commands, even if an initial quorum has already reported.
   Pinning is not limited to the first agreeing members. Reports identify S and
   its entry hash, R and its entry hash, the session, and DB2 page count. Retired
   attempts cannot open readers, including through delayed entry application.
5. Resume application and scrub CMDs once the required snapshots are pinned.
   Do not wait for every member. A lagging member can reach S through ordinary
   replication/replay, pin there, then continue normal execution while hashing
   that reader. A member already past S without a retained reader, including
   after losing it on restart, cannot substitute a newer view for this attempt.

The leader's DB1 donation contains the newly committed repair entry itself and
the retained committed prefix through S. Capture it before appending later work
so the donated image has no speculative suffix beyond S. It contains the scrub
cursor and other durable protocol metadata at S. The DB2 receipt R may have a
smaller sequence because DB1 advances over control entries and SYNC as well.

Do not open maintenance writers on healthy followers. Only read connections
are needed there. Snapshot cancellation does not alter their live databases.

Normal command agreement and scrubbing remain enabled after the brief barrier.
A newly fenced nonleader stops immediately, but its repair admission waits on
the leader's busy response. Its fence does not automatically interrupt the
current repair. Continue while the donor remains leader and the required
snapshot agreement and winning bytes are available.

With five nodes and quorum three, the three remaining normal members may still
supply everything needed. With three nodes, loss of the other healthy follower
prevents obtaining missing quorum votes. Already-completed votes remain useful,
but ordinary Raft quorum-loss step-down can cancel repair before repairTimeout.
Explicitly impossible agreement can fail early; missing replies may wait within
the deadline. A leader fence or observed leadership loss cancels unfinished work.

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

Replication-map cleanup removes old request IDs, so their late ACKs cannot
advance new replication. Ordinary append requests retain existing term and log
checks. Do not introduce recipient-generation fields or stronger transport
requirements. Accepted limitation: an already-sent same-term replCancelled=true
heartbeat can arrive after repair and cause an unnecessary REPAIR_NO_REPL fence.
Clearing leader state cannot recall that frame. Any resulting repair is a new
stopped-target attempt with a fresh repair_begin; it cannot revive the old
installation handler. This availability limitation does not remove the vote
echoes or the prohibition on writes from a completed repair attempt.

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

The first quorum selects values, not a fixed voter cohort. For example, with A
leading repair of E, A/B/C may first agree on context and page count. If C then
fences, D can qualify using the same pinned S/R, entry hashes, and selected page
count; A/B/D can then agree on unresolved groups. D may catch up to S and pin
late as above. C's completed votes and established quorum decisions do not
automatically disappear, but its closed reader cannot supply new work or bytes.
Waiting for D never extends the original deadline. If the remaining votes and
readers cannot complete the image, fail this attempt and use a new boundary on
a later attempt; do not mix snapshots.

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
same pinned snapshot. Each request and response transfers a complete group.
The target communicates only with the leader for donation.

Replacement payloads contain page numbers, normalization types, and canonical
bytes. Keep normal RPC checksums and local Proc agreement, but do not hash
incoming groups at either the relaying leader or the target. The target writes
every supplied page except SQLite's unwritable reserved page, commits, then
checks the installed canonical image against the winning hashes after reopening
as described below. Do not add target-side no-op skipping.

There is no extra final round asking a quorum to endorse a complete manifest.
All-group voting already supplies the winning hashes; retain that compact vector
for transfer and final local verification. The leader sends a DB2
transfer-completion message containing the quorum-selected page count, group
size, and complete ordered vector of winning group hashes, including groups
that needed no replacement. Bind it to the same repair session and boundary as
the page transfers. No additional whole-DB2 digest is required. This message
finishes donation; it does not declare installation, validation, or activation
complete and is distinct from the optional later repair_complete CMD. At the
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
it is not an election-state journal. This marker precedes file replacement but
does not need to precede admission or the leader's replication-map cleanup.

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
needed. Finish these checks before durable activation and normal Raft rejoin.
Ordinary replication then catches up; no second full image scan is required.

The quorum-selected DB2 receipt must match the donated leader DB1's completed
command/checkpoint state. Relaying a winning DB2 group does not authorize inventing
different DB1 metadata. If this pair is incompatible, abort rather than activate
it; the current leader cannot supply this repair pair.

Normal CHECK constraints are supported. The existing limitation on separate
validation connections needing application-defined SQL function registrations
remains; support for those DB2 schemas is not introduced here. See the existing
limitations in [doc/DBPAGE.md](doc/DBPAGE.md).

## Activate and rejoin normal Raft

After the entire DB1/DB2 pair is installed, reopened, validated, and durable,
retire the repair writers and handler and durably remove the repair marker.
Marker removal is activation and ends the target's repair deadline. Resume full
normal Raft operation immediately: voting, elections, ordinary replication ACKs,
and normal command processing. The installed state is at S; existing replication
and CMD/SYNC replay catch it up. Do not add a restricted catch-up state, a final
command-selection pause, or a required repair_complete entry before rejoin.

Notify the donor that activation has completed using the installed-notification
retry policy and stop conditions above. It restores ordinary replication and
releases pinned snapshots. Neither snapshot release nor rejoin waits for the
target to reach the live head or for an optional
follow-up CMD to commit. A lost installed reply or donor timeout cannot undo local
activation, reopen repair writers, or reinstall the databases. Donor expiry may
still release its readers and replication hold. Startup follows the durable
repair marker; absence after successful activation permits normal startup.

Retention must cover both transfer/validation and subsequent normal catch-up.
There is no indefinite retention pin. If the required predecessor or suffix has
already been pruned, normal replCancelled/REPAIR_NO_REPL behavior can fence the
node again. It then needs a new attempt at a fresh repair boundary. Large enough
retention and adequate catch-up throughput are operating requirements, not a
guarantee supplied by repairTimeout.

## Opportunistic subsequent repair

Among members whose completed reports disagree with the selected DB2 image,
choose the first node in the existing sorted node-ID order, excluding the current
target. Include the leader itself if it disagrees. The choice is among actual
reports received before the decision closes, not a promise that an unavailable
lower-ID member has been examined. Page-count disagreement also qualifies.

Keep that single nomination volatile. After the first fresh successful data-append
ACK from the rejoined target, queue one opportunistic internal repair_complete
CMD containing only the next target's node ID. A heartbeat ACK does not qualify;
it can succeed without matching the follower's log. The data-append ACK must
belong to a new request, not a deleted pre-repair request ID.

If no next target was identified, omit repair_complete. There is no required
pairing with repair_begin. It carries no repaired-node ID or repair-session
identity because it does not authorize rejoin or persist repair completion.
Its own Raft entry supplies command identity and ordering. There is no separate
completion control entry or durable pending-nomination queue.

Apply returns 1 on the nominated node and 0 elsewhere. It invokes no user
callback and does no page hashing; normal receipt, outcome, and SYNC processing
produces the fence. Do not count it as an application CMD batch for scrubbing.

Ordinary outcome agreement supplies the waiting before the next fence. A data
ACK proves log replication, not Apply completion, but the quorum of zero outcomes
requires enough non-nominated nodes to execute this CMD. In five nodes, those
three may or may not include the repaired node. No separate readiness state or
timer is needed. A successful three-node page vote cannot discover another
outlier because both non-target members must agree; hypothetically, a three-node
fence CMD would require zero outcomes from both non-nominated members.

The result intentionally places the nominated node outside the agreeing outcome
quorum, using REPAIR_OUTSIDE and the existing Gate-coordinated shutdown. If the
nominated node is the leader, current behavior fences it in decide() before
appending SYNC. The successor finishes the inherited pending CMD/SYNC before
admitting a repair snapshot. Do not require that departing leader to finish SYNC.

Discard an unsent nomination on leadership change or a superseding repair. An
opportunistic append is not guaranteed to commit, and its nomination may be lost;
later scrub or repair can rediscover disagreement. Once appended, do not submit
the same nomination independently again after a timeout: timeout does not prove
noncommitment. Committed CMD processing and existing pending-command recovery
handle crashes between CMD and SYNC. The next repair_begin still drains prior
CMD/SYNC, and the nominated node's donated snapshot must follow this CMD's
completed SYNC so replay cannot fence the newly repaired node again.

The nominated node then becomes the sole target of another full protocol cycle,
including leader DB1 donation and partial/full DB2 repair. There is no separate
DB2-only in-place repair path for these later nodes.

## Failure behavior

- Timeout, leadership loss, or term change cancels unfinished work and releases
  readers, the leader's replication hold, and any temporary command-selection
  pause. Partial installation remains protected by the durable repair marker;
  an already-activated target continues normal operation.
- An unavailable or vetoed target remains fenced. Other members continue normal
  operation if ordinary quorum permits it.
- If DB2 voting cannot produce a quorum image, fail this repair. Do not turn an
  unsuccessful repair RPC into a new cluster-wide REPAIR_NO_QUORUM CMD/SYNC.
  The existing ordinary command no-quorum behavior remains unchanged.
- If normal operation fences another member during transfer, ordinary safety
  checks take precedence. A nonleader fence does not automatically abort repair;
  leader loss or insufficient snapshot agreement/bytes can prevent completion.
- A delayed same-term replCancelled=true heartbeat may unnecessarily fence an
  already-repaired target. Retention expiry, including after lost replication
  ACKs, can also force another repair. These accepted availability limits do not
  permit reusing the completed installation attempt.
- In a cluster already shut down by REPAIR_NO_QUORUM, there may be no leader or
  eligible quorum to answer discovery. Remain fenced; arbitrary donor selection
  and cluster-wide disaster recovery are outside this version.
- A first admission request delayed beyond the target's timeout can still reach
  the donor in the same term and start unnecessary work. The donor has no prior
  retirement record for that attempt. Accept the resulting replication hold and
  possible reader retention until donor timeout or term change; this cannot
  reopen the target's retired writers. Do not add another confirmation round.

## Implementation and validation sequence

Implement and test Node.js first, then pause for the user's review. Wait for the
user to approve continuing before beginning the matching Rust implementation.
Keep public declarations and consumer tests aligned with new options and
lifecycle hooks.

1. Add repair configuration, Gate/Supervisor repair-only lifecycle, callback,
   durable interruption marker, and vote replies echoing candidate termP/seqP.
   Test vetoes, unreadable startup, forced owner cleanup, and rejection of votes
   whose echoed log coordinates differ from the candidate's current request.
2. Add fresh repair boundaries, pinned readers, session admission, asynchronous
   work replies, fixed deadlines, and explicit installed/release retries. Test
   continued writes, lost messages, delayed work, and leadership/term changes.
3. Add streaming target inventories, all-group voting, follower-byte relay,
   partial/full donation, and attached-target installation. Exercise both local
   Proc agreement and actual framed RPC paths.
4. Add replication-map removal/restoration, active-writer retirement, durable
   activation into normal Raft, and the optional one-node repair_complete CMD.
   Preserve the existing send contract. Remove certify's public API, CLI,
   exports, and obsolete tests when the replacement is ready.
5. Pause for the user's review of the Node.js implementation and tests. Only
   after approval, port them to Rust without expanding scope or adding guards
   beyond the agreed Node.js behavior.

Required protocol tests include:

- Startup open failure of each individual DB1 copy and of DB2 enters repair
  after owner cleanup when enabled and allowed by beforeRepair. Cover disabled
  repair, callback veto/failure, and no successful DB1 fence write being possible.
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
- Replication-map hold and ordinary restart: no append/heartbeat retries during
  the admitted repair, deletion of old request IDs, installed-message loss/duplicates,
  timeout/abort cleanup, leader changes, and normal backtracking without an
  S-specific cursor. Old ACKs cannot advance restored replication.
- Installed/release timing and stop conditions: one in-flight request per operation
  and peer, fresh CIDs on timeout retries, idempotent handling, and termination
  on the specified ACK/lifecycle/terminal responses. Repair expiry starts release
  retries; it does not cancel them. Followers release on their own election too.
  Deliver release before pin work or repair_begin application and verify no
  reader opens afterward. Late releases cannot close a newer attempt's reader.
- A second nonleader fence during five-node repair does not automatically abort
  it. Test missing versus already-completed page votes, losing a needed byte
  provider, and three-node quorum-loss step-down before the repair deadline.
  Start with A/B/C context/count agreement, fence C, and admit D's matching
  pinned view for A/B/D group votes. Cover D already pinned, D catching up to S,
  and D past S without its reader; reject newer views and preserve the deadline.
- Delayed same-term replCancelled heartbeats may cause the accepted extra fence;
  verify the resulting repair requires a new stopped-target attempt and fresh
  repair_begin. Late same-attempt pages, completion messages, and timers cannot
  reopen writers or reinstall after activation. Keep transport assumptions unchanged.
- Crashes before/after every DB2/DB1 commit, generation claim, reopen validation,
  writer retirement, marker removal, and installed ACK. No mixed database pair may
  enter normal operation. Test immediate normal voting/replication from S without
  a later completion entry, and lost replies after successful activation.
- Optional repair_complete: omit when no nominee, trigger only from a fresh
  successful data-append ACK, and use only the next target ID. Test outcome-quorum
  waiting, leadership loss before append, timeout followed by eventual commitment,
  and ordinary recovery of an inherited pending CMD without duplicate submission.
- Leader nominated next: ordinary outcome quorum precedes leader shutdown, the
  successor resolves CMD/SYNC, and the next snapshot cannot replay the same
  nomination. Also test additional outliers repaired across successive cycles.
- Broken target classification, unreadable databases, incompatible auto-vacuum
  headers, growing/shrinking images, normalized page 1, generation replacement,
  freelist leaves, and continuation of deterministic writes after installation.
  Include all three target DB1 copies unreadable while usable DB2 receives only
  differing groups, and unusable DB2 inventory falling back to full replacement.
  Verify the full DB1 donation before changing generation, then local A/B/C
  agreement and DB1/DB2 pairing after the fresh generation claims.
- Transfer-completion metadata and post-reopen validation: DB1 whole-image
  digest mismatches, DB2 page-count/group mismatches including unchanged groups,
  and winning groups relayed from a follower whose bytes differ from the leader's.
- Streaming memory use and a realistic 10 GiB full DB1/DB2 repair budget with
  normal writes continuing, WAL growth, sync=FULL, validation, and catch-up.
  Cover the reserved lock-byte page and retention expiry during transfer.

Page-level regression tests alone do not replace these RPC, lifecycle,
election, and crash-recovery tests.
