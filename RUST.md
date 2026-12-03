# Port the reviewed Node.js online repair implementation to Rust

This is the remaining Rust work, using `15d83e6bad7d21b40689d229cbde478d23b64c5c`
as the parity baseline. It incorporates the Node.js commits through `e428dc2`
and the subsequently agreed default `applyTimeout = 2 * appendTimeout`.
It is a port plan, not authorization to start the Rust implementation.

Use the current [Node.js source](src/), its tests, and the refreshed [review
notes](doc/) as the behavioral reference. [PLAN.md](PLAN.md) and
[SHORT.md](SHORT.md) explain the design, but some implementation choices were
settled afterward. Carry those final choices forward rather than reconstructing
an earlier design from the plans alone. Preserve the existing Rust conventions
for types, ownership, deterministic execution, and serial owner loops.
Mixed Node.js/Rust clusters, old database migration, and backwards compatibility
are outside scope.

## What Rust already has

At the baseline, Rust already has DBPAGE support, streaming local DB1
reconciliation with a captured donor reader, a dedicated DB2 generation page,
canonical scrub reads, durable scrub progress, retention defaults,
`replCancelled`/`REPAIR_NO_REPL`, and Gate-coordinated repair fencing.
`rust/src/repair.rs` already contains the scrub-related `impl Engine` methods.
Keep this accepted organization; Rust need not emulate JavaScript inheritance.

The new work is online donation/installation and its surrounding lifecycle,
election protection, message types, timeout policy, and regression coverage.
Remove Rust's obsolete `certify` module/API/tests when its replacement is ready.
Do not reintroduce the removed Node.js experiments or old certification workflow.

Some descriptions in `rust/AGENTS.md` and older Rust test notes still mention
certify or older fence behavior. They do not override the current source or this
agreed scope. Do not edit README/AGENTS files without a separate user request.

## History that determines the port

Inspect both the aggregate diff and individual commits. `6c6c160` already
contains substantial review polishing from before that first commit.

| Commit | Behavior or structure to preserve |
| --- | --- |
| `15d83e6` | Baseline: Rust scrub extraction matching the Node.js split. |
| `6c6c160` | Online repair, lifecycle and marker, elections, whole-group transfer, final validation, specific local messages, startup repair errors, removal of certify. Use its final files, not discarded intermediate implementations. |
| `1e06a80` | Repair/scrub options and schemas belong with repair; one authoritative Raft option normalization supplies startup and runtime. |
| `9f0f1ca` | DB2 repair dispatch explicitly recognizes inventory; unknown messages error instead of falling through to inventory work. |
| `171990c`, `5d64e7d` | Helpers are `RepairDb1` and `RepairDb2`; Proc's helper is `_repair1`. They are database helpers, not new Proc/Apply owners. |
| `f00a82c` | Named repair phases: draining, committing, pinning, voting, ready. Use an equivalent Rust enum. |
| `b55b448` | `chooseDb2Groups` and `updateDb2SourcesAndNominee` describe their actual responsibilities. DB1 has no cross-member image election. |
| `f955080` | Remove `repair_compare`: pinning already starts inventory work and reporting. No unused trigger RPC or retry loop for it. |
| `9788d20` | Formatting only; no protocol change. |
| `0b072e6` | Remove the redundant scrub outcome-code guard; validate the actual scrub result through the existing result path. |
| `5c8b218` | Bind repair admission request and ACK to the discovered leader term. |
| `8abae76` | Remember higher valid Raft terms before admission, reject delayed stale admission ACKs, and record admission before waiting for snapshot status. |
| `b093382` | A damaged repair marker enters automatic repair; it is not a permanent normal-startup failure loop. |
| `7729f10` | Scrub corruption installs a durable repair fence; transient provider failures do not permanently blacklist healthy repair sources. |
| `e428dc2` | Separate repair RPC timeouts from append deadlines; total public append timeout includes queues/forwarding/Apply, without cancelling accepted work. |
| Current agreed change | Omitted Apply watchdog resolves to twice the Proc append timeout; explicit override remains authoritative. |

Useful starting commands:

```sh
git diff 15d83e6..e428dc2 -- src test example2 example3
git log --reverse --oneline 15d83e6..e428dc2
git show <commit> -- src test
```

## Organization and public configuration

Keep donor coordination and scrub scheduling together, separate from ordinary
Monster command handling. A Rust `repair/` module can contain the corresponding
engine methods, DB1/DB2 helpers, page/marker utilities, target and installed
notifier, and repair protocol types. Retain the existing `Engine` plus typed
executor-task approach; no trait hierarchy is required for parity.

The source map is:

| Node.js reference | Rust responsibility |
| --- | --- |
| [repair-engine.js](src/repair/repair-engine.js) | Scrub scheduling, donor state, quorum selection, replication hold, release and next nominee. |
| [repair-db1.js](src/repair/repair-db1.js) | Each Proc's pinned DB1 reader, asynchronous preparation and ordered batch/digest reads. |
| [repair-db2.js](src/repair/repair-db2.js) | Apply-owned DB2 reader, inventory and page-group service. |
| [repair-pages.js](src/repair/repair-pages.js) | Canonical repair reads, group hashes, attached writers, durable marker and installed-image validation. |
| [repair-target.js](src/repair/repair-target.js) | Offline target attempt and separate post-activation `RepairInstalled` notifier. |
| [utilr.js](src/repair/utilr.js) | Repair/scrub schemas, options and session identity. |
| [gate.js](src/gate.js), [supervisor.js](src/supervisor.js) | Local coordination, shutdown/cleanup, approval callback, repair-only startup and normal restart. |
| [startup.js](src/startup.js), [util.js](src/util.js) | Authoritative normalized settings and local startup agreement. |

Add repair options beside the existing Proc/engine options: `repairPages = 256`
and `repairTimeout = 900000` ms. Both zero disables repair; both positive enables
it; mixed zero/nonzero is invalid. Preserve the page limit `0xfffffffe`.
Disabled repair still fences and shuts down. Do not add cluster-wide configuration
negotiation. The existing local hello exchange must provide settings before DBs
open and require local A/B/C agreement.

Keep the Rust spelling conventions, but preserve the Node.js semantics and
wire field names. Add an optional asynchronous `beforeRepair` equivalent with
node ID and error reason, and equivalent `prepareAutoRepair`, repair-only start,
and `repairNeeded` behavior for hosts that do not use Supervisor. Omission or true
permits repair; false or callback failure leaves the node stopped. Run it only
when repair is enabled and all old owners have stopped and cleanup completed.

Add the numeric error codes from [error.js](src/error.js): `REPAIR_BUSY`,
`REPAIR_TIMEOUT`, `REPAIR_FAILED`, and `REPAIR_STARTUP`. Preserve the original
diagnostic/SQLite details when wrapping startup failures; do not use an ad hoc
`repairStartup` flag. Keep `LOCAL_DISAGREE`, and distinguish runtime-illegal,
RPC-illegal, and corrupt-storage errors as the current Node.js code does.

## Timeout policy

Use the following policy throughout the port; the older PLAN/SHORT references
to appendTimeout for repair control RPCs have been superseded.

| Budget | Current rule |
| --- | --- |
| Public append | `appendTimeout`, default 1500 ms, measured from API admission through queueing, forwarding, execution and result delivery. |
| Raft appends | Existing appendTimeout behavior remains, including warnings/retries or leader step-down as appropriate. |
| Apply execution | Explicit override, otherwise `2 * appendTimeout` after startup settings resolve; default 3000 ms. |
| Repair control/provider RPC | Derived `rpcTimeout = electionTimeout * 0.3`; default 450 ms. |
| Target DB1/DB2 page request | `rpcTimeout * memberCount`, still capped by the target's remaining total repair deadline. |
| Retry delay | `max(2, electionTimeout * 0.1)` ms; default 150 ms. |
| Heartbeat schedule | Continue its existing calculation from electionTimeout; heartbeat response expiry is unchanged. |
| Local control exchange | Existing localTimeout; slow inventory/preparation uses an acceptance ACK plus later completion. |

Represent an omitted Apply timeout distinctly from an explicit value, for example
`Option<Duration>` in `GateOptions`, then resolve it from the hello settings.
Do not duplicate Raft defaults in Proc, Gate or repair settings. Preserve checked
Rust time/arithmetic conversions without inventing a different timing policy.

The public append clock must run independently of a blocked ordered Proc input
or unresolved Apply work. In Rust, account for time spent in the Gate mailbox as
well as its protocol queue, and for the API admitting work before its future is
polled. Expiry only ends the caller's wait. Keep the queued/dispatched work and
its original owned `Bytes`; do not copy or discard data on timeout. Dropping the
future likewise does not cancel the command. Do not give forwarded append an
additional Apply/RPC budget or add retries of the application command.

`APPEND_TIMEOUT` alone is nonfatal. `APPLY_TIMEOUT` is a local fatal error:
Supervisor forcefully terminates old owners, reaps/cleans up, and restarts.
It does not by itself install a repair fence. Uncommitted Apply work can rerun;
a committed DB2 receipt is imported without replay even if its reply was lost.
A callback rejection before the watchdog is an ordinary rejected outcome, not
an automatic retry; disagreement with successful peers can instead fence it.

## Protocol and local agreement

Port concrete message types, not a generic `repair_result`/`repair_reply` or a
type-plus-operation envelope. Separate nonempty member IDs from RPC/attempt IDs:
the Node.js CID validator requires at least 32 characters, while member IDs need
only one. Audit existing Rust CID validation and fixtures accordingly.

Cluster request types are `repair_discover`, `repair_request`, `repair_status`,
`repair_read_db1`, `repair_read_db2`, `repair_installed`, `repair_cancel`,
`repair_release`, `repair_pinned`, `repair_report`, and `repair_fetch`.
Use ordinary correlated ACK/ERR responses where Node.js does. Request-specific
results still require the current sender/CID/session checks.

`repair_begin` is a committed control entry, separate from CMD. `repairComplete`
is a field of an internal CMD containing the next target's member ID. Ordinary,
scrub, and repair-complete CMD/execute shapes are mutually exclusive. Add typed
Rust representations and keep normal user callbacks out of both internal CMDs.

DB1 preparation is the sole special asynchronous Proc preparation exchange:
`repair_db1_prepare` receives quick acceptance ACKs; each Proc later sends
`repair_db1_prepare_result`. Gate waits for all three notices and enqueues the
ordinary `repair_db1_prepare_finish` input. Each Proc retains its own preparation
result/error and consumes it there. Gate does not hash or choose the DB1 result.
All actual DB1 page batches and the final digest use ordinary synchronous inputs
and the existing A payload/B+C checksum output agreement. Do not build a second
Gate agreement path for DB1 reads or make every read asynchronous.

Apply handles `repair_db2_pin`, `repair_db2_inventory`, `repair_db2_read`, and
`repair_db2_release`. Pin/read/release ACK/ERR become corresponding ordered
`*_result` inputs. Inventory first ACKs acceptance and later sends the explicit
`repair_db2_inventory_result`; the acceptance ACK is not its final result.
Unknown operations error explicitly. Do not introduce DB2 connections in all
three Procs: DB2 scrub and repair reads remain with Apply.

## Donor boundary, voting and replication

An attempt is bound to target, fresh attempt CID, leader and term. The committed
boundary adds its sequence and entry hash to form the full session identity.
The target starts its total deadline before inventory/discovery; the donor starts
its own on admission. Duplicate admission never extends either deadline.
Admit only one attempt; another target/attempt receives busy.

On admission, cancel the target's append/heartbeat requests and retry timer,
remove their CIDs and its replication-map entry, and discard its liveness pong.
Normal replication skips the target throughout repair and cannot re-cancel it.
Do this before appending repair_begin. No durable marker is required yet.

Stop choosing new application/scrub CMDs briefly and finish current CMD/SYNC.
Append a fresh current-term repair_begin after the target is already offline,
and commit without counting that target or its old ACKs. Pin DB1 after the
ordered DB1 commit, before later log work; pin DB2 at the completed receipt before
later Apply execution. Read immediately to establish each snapshot: BEGIN alone
does not pin it. Release the short application barrier once enough readers pin;
keep snapshots while normal commands, retention and scrubbing continue.

Every eligible non-target member pins when applying the boundary, including
late followers. A follower past that boundary without its reader cannot provide
a newer substitute. No `repair_compare` RPC is needed: pinning autonomously
starts inventory generation, and followers retry reports to the leader.

The current implementation reports a complete vector of group hashes from each
successful member. It does not forward the target inventory and exchange sparse
difference lists as an earlier plan suggested. First choose a quorum context
(receipt coordinates, page count, page size and auto-vacuum mode), then a quorum
hash for every group in that context. Each member contributes one vote, and the
target contributes none. The agreeing member set may differ by group. Missing
or failed reports are not votes and do not by themselves nominate repair.

Completed reports remain usable after a member fences. A late matching follower
can extend byte providers and enable missing votes without renewing the deadline.
Do not freeze the voter set to the first pin quorum. With three members the other
two must agree; five members with quorum three can tolerate one additional
unavailable/outlying member. An all-member quorum cannot repair its absent target.

The leader always sends pages outward. Use its DB2 when it wins, otherwise fetch
the winning group from an agreeing follower and relay it. Prefer the leader then
stable member-ID order. Provider APPEND_TIMEOUT/SEND_ERROR is transient: try other
providers and leave that provider eligible for later retries/groups. Permanently
skip only terminal failures for this attempt. If providers are exhausted after
transient errors, return a retryable error. DB1 donation failure aborts; DB2 read
failure can still use an available follower quorum.

`repair_status` supplies the ready boundary, DB1 format, complete winning DB2
manifest and groups needing replacement. This is where the target obtains all
DB2 expected hashes; there is no separate DB2 transfer-completion message in the
current implementation. DB1's last page-batch reply carries its whole-image digest
and page count, accumulated independently by all three donor Procs while streaming.
Retrying the latest DB1 batch returns its cached result without double hashing.

## Page representation, installation and validation

Reuse existing generation/page-format rules where appropriate, without a broad
rewrite of working local DB1 reconciliation. Add repair-specific incremental
readers with compact classification metadata/hash vectors, not a full page-image
buffer. Preparation and inventory yield so cancellation, heartbeats and owner
control remain responsive. A configured group is one transfer unit; do not
subdivide large groups or add another fixed transfer-page limit.

The removal of incoming group hash checks concerns online transfer only. Existing
local `writeDb1Image`/Rust DB1 reconciliation retains its visible-page readback
and post-reopen digest validation. Do not remove those checks while porting the
online path, or reintroduce the earlier second-donor confirmation flow.

Preserve ordinary bytes, zero page-1 offsets 24–27 and 92–95, use the validated
DB2 generation-page template, and zero entire freelist leaf pages. Keep freelist
trunks/schema/allocation metadata unchanged. Locate generation from the pinned
schema and validate the freelist graph. Read even normalized pages so unreadable
pages are not hidden. Wire tuples include page number, type and canonical bytes.

Use the repair digest domain `monsterft:db2:repair:v1\0`, group start/actual length,
and ordered page-number/type/bytes. Do not mix global page count, cycle end or
session identity into the content hash: unchanged groups must compare across
different-size/older target images. Bind session externally and vote on count.
DB1 retains its existing canonical digest domain/dimensions. No extra whole-DB2
digest or final quorum-manifest vote is required.

Target inventory depends only on DB2. Unreadable DB1 never forces full DB2 copy.
Unusable DB2 inventory or incompatible page size/auto-vacuum selects full DB2;
otherwise transfer only differing groups. DB1 always receives a full copy into
all three local files. Trust the selected pages and write every supplied page;
do not hash incoming groups at either relay or target and do not skip no-op writes.

Before modifying files, durably write the external `.repair` marker: temporary
file, file sync, rename, directory sync. A malformed marker also requires repair.
It protects the four independent database commits; it is not term/vote storage.
Remove old main/WAL/SHM/journal files only after old owners stop and the marker is
durable, when constructing a full compatible recipient.

Install through an in-memory main connection with the recipient attached and
selected explicitly in `main.sqlite_dbpage`. Preserve WAL/FULL and one transaction
per recipient, not per group. Fresh recipients match page size and auto-vacuum;
overwriting page 1 cannot repair a connection's cached auto-vacuum mode. Skip the
reserved lock-byte page. Final `(pageCount + 1, NULL)` truncation comes last;
omit it at SQLite's maximum page count. No general earlier-pages-first rule is
required. Close/reopen after commit: precommit DBPAGE reads cannot validate all
newly grown pages, and cached schema must not survive replacement.

Validation is deliberately after commit and reopen, before activation:

1. Hash each full installed DB1 against donor completion before changing its
   generation. Check integrity, no pending CMD/fence, and exact donated boundary/head.
2. Claim one fresh local generation for all DB1 copies and DB2.
3. Reclassify installed DB2 and hash every group, including unchanged groups;
   compare count/vector with the selected manifest and run integrity checking.
4. Require DB2's receipt to match the donated boundary, then verify fresh local
   DB1 agreement and receipt reconciliation. A quorum DB2 image incompatible
   with the leader's DB1 must fail rather than inventing replacement metadata.

Retire the target handler, close writers and cancel its timer before durable
marker removal and normal startup. Only the active handler owns writers; matching
session IDs alone cannot authorize late writes after it retires. Interrupted
installation retains the marker and retries with a fresh attempt, without a
per-page durable resume bitmap.

## Activation, cleanup and subsequent repair

After validation and durable marker removal, start full normal Raft immediately.
There is no special catch-up-only state, required completion entry, final write
pause, or second full scan after ordinary replication catches up.

`RepairInstalled` is only a notifier and never owns maintenance writers or the
marker. `repair_installed` restores ordinary replication once, starting at the
leader's live head + 1 with unknown match progress; existing backtracking finds
the target. Duplicates cannot reset progress. Abort/timeout also restores the map
entry if still leader. Release readers without waiting for target catch-up.

Send installed/release immediately, one request in flight per operation/peer,
fresh CID on retry, rpcTimeout then retryms. Installed retries end on ACK,
observed leader/term change, shutdown/new fence or terminal inactive-session
response. Lost notifications may cause an election; the new term releases readers
and rebuilds replication. An activated target stays active regardless of lost ACKs.

Release ACK means DB2 closure and retirement are complete, not merely queued.
Expiry starts release retries rather than cancelling cleanup; retries stop on
leadership/term change or shutdown. Followers also release on their own election.
Keep existing watchdogs; add no repair-session heartbeat fields or follower repair
timer. Release-before-pin/boundary must retire future creation; stale release
cannot close a newer session. If restart loses retirement memory and replays an
old boundary, the leader's terminal report rejection releases that new reader;
retry reports only for transient timeout/send failures.

Choose at most the first sorted-ID disagreeing node, including the leader, from
completed reports. After a fresh successful data-append ACK from the repaired
target, queue one opportunistic internal repairComplete CMD with only that next
member ID. Heartbeat ACKs do not qualify. Apply returns 1 on the nominee and 0
elsewhere; normal outcome agreement fences it. Exclude this CMD from scrub's
application-command counter and suppress public client replies.

No nominee means no CMD. An unsent nomination is volatile and discarded on leader
change or another admitted repair. An append timeout does not justify resubmitting
it independently. Once appended, normal CMD/SYNC recovery applies. A nominated
leader fences before appending SYNC; its successor resolves that CMD/SYNC before
the next repair boundary, preventing repeat fencing after installation.

## Elections, stale messages and startup failures

Copy the donor's DB1 including term/vote. Keep the fresh post-shutdown quorum
boundary and the remaining members' durable election history. Echo the candidate's
requested `termP` and `seqP` in vote replies, including denied valid requests;
require both to match its current requested log before counting a grant. Process
a valid higher reply term before rejecting mismatched echoed coordinates. Do not
add a campaign identifier, external term/vote file or TCP requirement.

Admission binds discovery term in both request and ACK. The offline target tracks
the highest valid append/vote-request term even before admission and rejects stale
admission ACKs. Record admission immediately so subsequent higher-term traffic
cancels even while repair_status is pending. Preserve sender/CID/session/active
handler checks on delayed work throughout.

Open/startup failure of any DB1 or DB2 can enter automatic repair without a durable
DB1 fence write. Use REPAIR_STARTUP in owner errors and Gate's repair reason;
keep the original local diagnostics. Supervisor must finish forced shutdown,
reaping and cleanup before callback/repair; it cannot repeatedly launch normal
owners after veto/disable. Example owner listeners recognize all repair codes
and allow coordination time, retaining their bounded fallback exit.

Port the later scrub fix: read/classification corruption maps to REPAIR_OUTSIDE,
rolls back the unfinished scrub transaction and sends a correlated execute ERR.
Gate delivers it through the ordinary ordered apply_result input. Each Proc checks
CID/tick, persists its fence and emits its usual repair error/output; Gate then
coordinates shutdown. Do not let this become an APPLY_ERROR restart/replay loop,
commit a scrub receipt, or reinterpret ordinary application callback exceptions.

## Accepted limits, not extra work to add

- A delayed same-term replCancelled heartbeat can fence a successfully repaired
  node unnecessarily; the next repair must have a fresh stopped-target boundary.
- A first admission request can arrive after target timeout and temporarily hold
  donor resources until donor expiry/term change. Do not add a confirmation round.
- Retention can overtake repair/catch-up, and lost ACKs can cause unnecessary
  cancellation. Do not pin log retention indefinitely or change append retries.
- Three-node repair needs both peers; target receipt-match voting and automatic
  cluster-wide no-quorum disaster recovery remain out of scope.
- DB2 reads stay in Apply; a rare false result can fence or prevent agreement.
- Follow-up nomination is opportunistic. No guaranteed repair_complete pairing
  or persistent nomination queue is required.
- Full DB1 transfer and full post-install DB1/DB2 rereads remain mandatory.
  The 10 GiB/15-minute sizing budget is not measured throughput evidence.
- Custom SQL functions required on validation connections remain unsupported;
  normal CHECK constraints are supported. VACUUM remains deferred. Preserve the
  deterministic-execution contract and explicit ANALYZE guidance.

## Implementation order and evidence required

Use reviewable stages that preserve the final behavior above. Do not start by
translating the first implementation and then rediscovering removed complexity.

1. Add config/error/message types, vote-coordinate protection and timeout policy.
   Update Rust callers/fixtures for explicit Apply timeout versus inheritance.
2. Add repair readers, canonical groups, writers/marker and validation utilities.
   Keep existing local reconciliation behavior intact.
3. Add DB1 asynchronous preparation plus ordinary batch agreement and Apply's DB2
   operations; connect typed ordered results and scrub corruption fencing.
4. Add donor admission, fresh boundaries, quorum voting/relay, deadlines,
   replication hold/restoration and cleanup.
5. Add target, installed notifier, Gate/Supervisor lifecycle and callback; then
   optional next-target CMD and removal of certify.
6. Run focused ported regressions, full Rust checks and process examples. Review
   the final diff against current Node.js and this plan before claiming parity.

Port behavior from these tests, including failure schedules rather than only
happy-path assertions:

| Node.js evidence | Rust coverage required |
| --- | --- |
| [repair-pages.js](test/repair-pages.js), [repair-db1.js](test/repair-db1.js), [repair-db2.js](test/repair-db2.js) | Pinned/yielding readers, classification, exact whole-group transfer above earlier fixed sizes and with 64 KiB pages, retry digest, cancellation, growth/shrink, lock page, maximum truncation, post-reopen validation. |
| [repair-engine.js](test/repair-engine.js) | Local DB1 disagreement, all-group/context quorum, target exclusion, dynamic voter/provider sets, release-before-pin, restart retirement, term-bound admission, nonrenewed deadlines, transient fallback, replication hold and idempotent restoration. |
| [repair-lifecycle.js](test/repair-lifecycle.js), [supervisor.js](test/supervisor.js) | Callback ordering/veto/failure, unreadable startup, repair-only startup, malformed marker, highest observed term, delayed admission/status/results, forced owner cleanup. |
| [online-repair.js](test/online-repair.js) | Real framed three/five-member repair, partial DB2/full DB1, losing-leader relay, one-RPC groups, lost provider/installed packets, election cleanup, retention overtaking repair and fresh attempts. |
| [repair-interruption.js](test/repair-interruption.js), [repair-crash.js](test/repair-crash.js), [repair-crash fixture](test/fixtures/repair-crash.js) | Kill/restart around every database commit, generation claim, validation and marker transition; checksummed bad page commits then fails final validation; no stale writer after activation. |
| [raft-safety.js](test/raft-safety.js), [raft-validation.js](test/raft-validation.js) | Echo both coordinates, handle higher term first, successive donor replacements with reused numeric election term reject delayed grants; preserve normal Raft checks. |
| [scrub-corruption.js](test/scrub-corruption.js), [scrub-failure.js](test/scrub-failure.js) | Durable three-Proc fence for bad scrub reads and actual automatic repair; malformed result classification; no replay loop or redundant outcome guard. |
| [append-timeout.js](test/append-timeout.js), [gate.js](test/gate.js), [supervisor-recovery.js](test/supervisor-recovery.js) | Same public deadline on leader/follower and while queued, late success without cancellation/copy, inherited 2x Apply timeout, explicit override, fatal hung Apply rollback/replay versus committed receipt import. |
| [configuration.js](test/configuration.js), [validation.js](test/validation.js), [public.js](test/public.js) | Defaults/disable rules, hello agreement, member IDs versus CIDs, concrete message schemas and removed certify API. |

Use Rust's typed deterministic executor for protocol schedules, real SQLite for
page/install/recovery tests, and subprocess faults for process ownership and
durability boundaries. Keep test bodies under `rust/test/` with explicit Cargo
registration. Follow [rust/test/README.md](rust/test/README.md): focused tests,
`cargo test --locked --all-targets`, formatting, Clippy with warnings denied,
supervised fault smoke, and fresh/retained runs of all three examples on supported
platforms. Keep the new checks meaningful; do not duplicate implementation guards
as tests without testing behavior.

Track the remaining large-image benchmark separately: realistic 10 GiB repair
with concurrent donor writes, WAL growth, FULL synchronization, full validation
and catch-up within retention. Smaller page/RPC tests establish correctness, not
that performance result. Do not mark the Rust port or sizing claim complete
solely because compilation or isolated page tests pass.
