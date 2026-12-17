# MonsterFt Reliability Hardening Plan (`MODEL-PLAN.md`)

**Baseline Analysis:** [MODEL.md](MODEL.md) (copied from branch `model`)  
**Working Branch:** `0.9.5-model` (MonsterFt) / `0.9.1-model` (MonsterXt for shared items)  
**Target:** Reduce hardware/SEU error rates from $10^{-2}$ / server-year (1 in 100) to $10^{-11}$ / server-year (1 in 100 billion) on 5-node clusters under the hardened user contract.

This document checkpoints progress against [MODEL.md](MODEL.md) and records concrete designs as we finalize them. Items marked **Queued** have not yet gone through detailed design.

---

## Status Overview

| MODEL.md Item | Tier | Status | Notes |
| :--- | :---: | :---: | :--- |
| **#3** `Gate` decodes/re-encodes `apply_result` & Procs never verify `outcomes` vs `local_digest` | Tier 1 | **Completed** | Done in JS & Rust across MonsterFt (`0.9.5-model`) and MonsterXt (`0.9.1-model`). |
| **`syncAgrees` trusts `entry.agree` without checking `localDigest`** | Tier 2 | **Completed** | Self-digest verification implemented in JS & Rust across both MonsterFt (`0.9.5-model`) and MonsterXt (`0.9.1-model`); throws `MONSTER_CORRUPT` if `agree` or `disagree` contradicts `localDigest`. |
| **Deterministic single-core CPU ("mercurial core") isolation for `procA/B/C`** | Architecture | **Planned** | **3-physical-core CPU pinning** (`procA`, `procB`, `procC` each pinned to a distinct physical core — no 2-core option). Protects *all* Raft + Monster + `XXH3` + `DB1` paths and preserves local 2-of-3 `DB1` healing. |
| **Unauthenticated `TcpCluster` frames** | Tier 2 | **Accepted (Operational)** | Handled at the network/transport boundary via WireGuard or private AWS VPC; no library-level crypto/HMAC needed. |
| **Raft `PreVote`** *(general partition-storm hardening)* | Optional | **Deferred** | Deferred decision; if implemented on these branches, comes last. |
| **#1** Online repair rolls back `current_term` / `voted_for` (5+ node split-brain) | Tier 1 | **Completed** | Done in MonsterFt JS & Rust (`0.9.5-model`): `RepairTarget` preserves strict 2-of-3 agreed local `raft_election` in `.repair` marker and restores it across all 3 DB1s in `finalizeRepair`. For `< 2 of 3` DB1s, verified formally & via 250k-state model check that `repair_begin`'s quorum log-completeness barrier already preserves Raft safety online under majority rules. **Deferred:** public API/guard for blank-disk replacement on an already-running cluster. |
| **#2** Permanent follower WAL-checkpoint pin leak | Tier 1 | **Completed** | Done in MonsterFt JS & Rust (`0.9.5-model`): stopped pinning follower `DB1`s, armed local follower `repairTimeout` timer, simplified leader `releaseFollower` to 1 slot/peer with capped exponential backoff until ACK/replacement/term change, and added `(term, seq)` release watermark on followers. |
| **#4** Single upper-bit flip in `gate.timems` freezes node clock | Tier 1 | **Completed** | Done in JS & Rust across both MonsterFt (`0.9.5-model`) and MonsterXt (`0.9.1-model`): switched `Gate` from wall-clock `Date.now()`/`SystemTime::now()` + sticky `max()` to monotonic elapsed ms (`process.hrtime.bigint()`/`tokio::time::Instant`) with fail-fast regression & forward-step checks, plus independent `Proc` post-start step bound `max(10 * electionTimeout, 2 * localTimeout)`. |
| **#5** Broken local 2-of-3 `DB1` self-healing & zero online `DB1` scrubbing | Tier 1 | **Partially Completed** | **Local 2-of-3 DB1 healing completed** in MonsterFt JS & Rust (`0.9.5-model`): `checkLocals`/`open`/`capture` heal 1 missing/corrupt DB1 from 2 agreeing DB1s (strict 2-of-3 modality), and `Supervisor` attempts 1 local restart on runtime Proc `REPAIR_CORRUPT` before online repair. **Online DB1 scrubbing deferred** (strict 2-of-3 healing alone drops 5-node cold-DB1 quorum loss to `10^-18`–`10^-21`/srv-yr even without scrubbing). |
| **Tier 2: Generation page full validation & `FREE_LEAF` scrub reads** | Tier 2 | **Completed** | Done in MonsterFt JS & Rust (`0.9.5-model`): `canonicalGenerationPage` validates the entire page byte-for-byte against `generationTemplate` outside the 16-byte generation; `readDb2Range` reads `FREE_LEAF` pages from SQLite (still hashing zeros) to surface media `IOERR`. |
| **Tier 2: `REPAIR_CORRUPT` exit-vs-IPC race** | Tier 2 | **Completed** | Done in MonsterFt JS & Rust (`0.9.5-model`): `Gate` retains cancelled in-flight local requests across external `stop()` to capture late `REPAIR_CORRUPT` replies (preserving single-Proc local-retry classification), and `Supervisor` drains pending repair notices before tearing down local IPC. |
| Remaining Tier 2 items (`seq=0` digest, cache-bypass scrub, `commandBytes` margin, repair per-chunk verify, `reconcileReceipt` gap, TCP length prefix, `mailboxCapacity`) | Tier 2 | Queued | — |
| Tier 3 Rust parity & hardening items (`on_error` ordering, `await_event` waiters, `RepairDb2` `.expect()`, `SQLITE_DBCONFIG_DEFENSIVE`) | Tier 3 | **Completed** | All 4 Tier 3 items completed: fatal `ERR`/close before `on_error` (`apply.rs`/`proc.rs`) and `Gate::await_event` waiter cap (Ft & Xt Rust); removed `.expect()`/`.unwrap()` panics in `RepairDb2` and enforced runtime `SQLITE_DBCONFIG_DEFENSIVE = true` on all ordinary SQLite connections (Ft Rust). |

---

## 1. Completed: Tier 1 Item #3 (`Gate` Raw-Frame Forwarding & Unconditional `outcomes` Verification)

> **`MODEL.md` Tier 1 #3:** `[New — HIGH SDC / SEU] Gate Decodes & Re-Encodes apply_result, and Procs Never Verify outcomes Against local_digest`

This item is **fully completed** in both JavaScript and Rust (and in MonsterXt where applicable). All three sub-gaps are closed:

1. **Hot-path `apply_result` raw-frame forwarding (completed in v0.9.4):**
   - `Gate` forwards `Apply`'s original checksummed `apply_result` frame unmodified to `procA`, `procB`, and `procC`.
   - All three Procs independently verify the wire frame checksum (`wire.verifyFrame` / `wire::verify_frame`) before decoding, eliminating single-bit corruption in `Gate` on `receipt`, `outcomes`, or scrub results.
2. **Non-hot-path `Apply -> Gate -> Proc` raw-frame forwarding (completed in `0.9.5-model` / MonsterXt `0.9.1-model`):**
   - Extended the same raw-frame forwarding pattern to `start` (`ready.pageCount`) and `repair_db2_*_result` (`repair_*_result`) across both JS and Rust in MonsterFt and MonsterXt.
   - `Gate` no longer decodes and re-encodes `Apply` replies into heap objects before forwarding to Procs.
3. **Unconditional `outcomes` vs. `local_digest` verification via `patchsetHash` (completed in `0.9.5-model`; MonsterXt already had the equivalent `ramHash` check):**
   - **JS:** [src/utilm.js](src/utilm.js), [src/apply.js](src/apply.js), [src/monster.js](src/monster.js)
   - **Rust:** [rust/src/protocol.rs](rust/src/protocol.rs), [rust/src/local.rs](rust/src/local.rs), [rust/src/proc.rs](rust/src/proc.rs), [rust/src/apply.rs](rust/src/apply.rs), [rust/src/monster.rs](rust/src/monster.rs)
   - Inside `Apply`, the SQLite Session Extension `patchset` is hashed into a 16-byte `patchsetHash = XXH3-128(patchset)` (`[0; 16]` for `seq === 0`).
   - `digestCmd` / `digestWireCmd` hashes `[term, seq, patchsetHash, outcomesWithoutStacks]` instead of raw `patchset` bytes (which also avoids encoding multi-MB patchsets through the bounded `wire::encode_payload` buffer in Rust).
   - `Apply` includes `patchsetHash` in its completion ACK (`{ receipt, outcomes, patchsetHash }`).
   - `MonsterEngine.receiveApply` validates `patchsetHash` (`RPC_ILLEGAL`), requires zero `patchsetHash` on `seq === 0` (`MONSTER_CORRUPT`), requires `EMPTY_PATCHSET_HASH` on internal `scrub`/`repairComplete` commands (`MONSTER_ILLEGAL`), and **unconditionally** recomputes `digestCmd(pending.term, receipt.seq, patchsetHash, outcomes)` and asserts equality with `receipt.local_digest` (`MONSTER_ILLEGAL`) for **every** `seq > 0` command — closing post-`digestCmd` outcome tampering (including unchecksummed rejected error tuples) on ordinary user CMDs.

---

## 2. Completed: `syncAgrees` Self-Digest Verification

> **`MODEL.md` Tier 2:** `syncAgrees trusts entry.agree without checking localDigest`

- **Locations:** [src/monster.js](src/monster.js), [rust/src/monster.rs](rust/src/monster.rs)
- **Change:** In `syncAgrees` / `sync_agrees`, always compare `localDigest` against `entry.digest` when `entry.quorum === true`:
  - If `entry.agree` includes `this.id` and `localDigest != entry.digest`, throw `MONSTER_CORRUPT` (`"SYNC agree contradicts local digest"`, promoted to `REPAIR_CORRUPT` by `Proc` with full transaction rollback).
  - If `entry.disagree` includes `this.id` and `localDigest == entry.digest`, throw `MONSTER_CORRUPT` (`"SYNC disagree contradicts local digest"`).
  - Otherwise return `localDigest == entry.digest`.
- Provides zero-overhead defense-in-depth at both Leader `decide()` and follower `applySync()` with no wire-format or protocol changes.

---

## 3. Completed: Tier 1 Item #2 (Permanent Follower WAL-Checkpoint Pin Leak)

> **`MODEL.md` Tier 1 #2:** `[New — CRITICAL AVAILABILITY] Permanent Follower WAL-Checkpoint Pin Leak`

This item is **fully completed** in MonsterFt across both JavaScript and Rust (MonsterXt does not pin follower snapshots and is unaffected):

- **Locations:** [src/repair/repair-engine.js](src/repair/repair-engine.js), [rust/src/repair/engine.rs](rust/src/repair/engine.rs)
- **Changes:**
  1. **Stopped pinning follower `DB1`s:** `pinAfterCommit` is now only set when `session.leader === this.id` (matching `requestRepairDb1Prepare`), eliminating 3 unused SQLite read transactions on every follower during online repair.
  2. **Local follower `repairTimeout` backstop:** When a follower pins `DB2` on `repair_begin`, it arms a deterministic `Executor` timer for `repairTimeout` (cancelled on `releaseLocal`) so a follower `DB2` WAL pin can never leak past `repairTimeout` even if `repair_release` is never delivered.
  3. **Simplified `O(N)` leader `releaseFollower` (removed hardcoded caps/deadlines):**
     - Deleted `MAX_RELEASE_ATTEMPTS = 8`, `MAX_FOLLOWER_RELEASES = 4`, and the `2 × electionTimeout` (3-second) wall-clock cutoff.
     - Leader records `(seq, hash)` on `donor.session` immediately when `repair_begin` is appended, skips sending `repair_release` if a repair ends during `PHASE_DRAINING` before `repair_begin` was appended, and keeps at most **1 pending release per follower** (keyed by peer ID; newer repairs supersede earlier ones).
     - Retries `repair_release` on transient errors (`RPC_TIMEOUT` / `SEND_ERROR`) with capped exponential backoff (`retryms` doubling up to `electionTimeout`) until ACK, non-transient error (`TERM_DIFF`), replacement by a higher-`seq` release, or leadership/term change.
  4. **Follower `(term, seq)` release watermark:** Followers track the highest released `seq` for the current `(term, leader)` (`retiredRepair` / `retired_watermark`, reset on `leaderChanged()`). A higher-`seq` `repair_release` releases any active lower-`seq` `localRepair` (closing its `Apply` `DB2` pin) and skips pinning intermediate already-finished `repair_begin` entries during catch-up, while stale lower-`seq` releases leave newer active repairs untouched.

---

## 4. Completed: Tier 1 Item #1 (Online Repair Election Preservation) & Item #5a (Local 2-of-3 `DB1` Healing)

> **`MODEL.md` Tier 1 #1:** `[New — CRITICAL SAFETY] Online Repair Rolls Back current_term / voted_for → Raft Split-Brain in 5+ Node Clusters`  
> **`MODEL.md` Tier 1 #5:** `[New — HIGH RELIABILITY] Broken Local 2-of-3 DB1 Self-Healing & Zero Online DB1 Scrubbing`

### Correction to `MODEL.md` Item #1 & `repair_begin` Quorum Barrier

Re-analyzing `MODEL.md`'s 5-node split-brain trace revealed that MonsterFt's online repair protocol **already prevents split-brain during `RepairTarget`** (even with 0-of-3 local `DB1`s readable) under pure majority/quorum rules:
- Before leader `A` donates `DB1` in term $T$, `A` excludes target `D` (`holdReplication(D)`) and commits a brand-new `repair_begin` entry at `(T, S)` on a quorum $M \subseteq \text{Nodes} \setminus \{D\}$ strictly after all 3 `Proc`s of `D` have stopped.
- Any candidate `E` that received a pre-repair vote from `D` in any term $T' > T$ called `voteSelf()` before `D` stopped (so before `(T, S)` existed) and rejects `append(term = T)` while at $T' > T$. Thus `E`'s `(termP, seqP)` is strictly less than `(T, S)`, causing every node in $M$ to reject `E`'s `vote_request` via Raft's log-completeness check.
- Verified both inductively (for all $N \ge 3$ and multiple sequential repairs) and with a 250,000-state exhaustive 5-node BFS model checker (0 Election Safety or Leader Completeness violations with `repair_begin`; immediate split-brain at 1,921 states without `repair_begin`).

### Implemented Changes (MonsterFt JS & Rust)

- **Locations:** [src/repair/repair-pages.js](src/repair/repair-pages.js), [src/repair/repair-target.js](src/repair/repair-target.js), [src/storage.js](src/storage.js), [src/gate.js](src/gate.js), [src/supervisor.js](src/supervisor.js), [rust/src/repair/pages.rs](rust/src/repair/pages.rs), [rust/src/repair/target.rs](rust/src/repair/target.rs), [rust/src/storage.rs](rust/src/storage.rs), [rust/src/gate.rs](rust/src/gate.rs), [rust/src/supervisor.rs](rust/src/supervisor.rs)
- **Item #1 (Strict 2-of-3 local election preservation across online repair):**
  1. `readPreservedElection` / `read_preserved_election` reads any existing `.repair` marker's `election` field (carrying it forward across interrupted mid-install crashes) or else requires **strict 2-of-3 agreement** on `(term, votedFor)` across readable local `DB1` files (never trusting 1-of-3; returning `null` when `< 2` agree).
  2. `RepairTarget.install` records `election` durably in `.repair` before opening any `DB1` writer.
  3. `finalizeRepair` / `finalize_repair_with_election` restores `election` identically across all 3 `DB1`s (inside the `claim` transaction, before the final 3-way `DB1` digest agreement check and `removeRepairMarker`) whenever `election.term > donated.term` or `(election.term === donated.term && election.votedFor !== null)`.
  4. When `< 2` local `DB1`s agree (`election === null`), repair completes online safely via the `repair_begin` quorum barrier (no `N - 1` rule, no `REPAIR_ELECTION` halt, no all-nodes reboot).
- **Item #5a (Local 2-of-3 `DB1` self-healing; online `DB1` scrubbing deferred):**
  1. `checkLocals` / `inspect_locals` and `ProtocolStore.open` tolerate exactly 1 missing, empty, or corrupt `DB1` (never a directory, and never masking `SQLITE_BUSY`/`SQLITE_LOCKED`) when `DB2` exists and the other 2 `DB1`s pass `readState` + `readDb1Image` and agree, reseeding the damaged file with the matching `(pageSize, autoVacuum)` so `capture`/`adopt` replace it with the canonical 2-of-3 majority image.
  2. `ProtocolStore.capture` tolerates 1 missing or corrupt/invalid-freelist `DB1` (still failing immediately on `GENERATION_DIFF`, directories, lock errors, or `< 2` agreeing canonical digests).
  3. `Gate` + `Supervisor` attempt one ordinary local restart at the current `(term, commitSeq)` when a `Proc` reports a runtime `REPAIR_CORRUPT`, letting local 2-of-3 healing recover a single damaged `DB1` without disturbing the cluster while still escalating immediately on repeated failures, startup `REPAIR_CORRUPT`, or `Apply` `REPAIR_CORRUPT`.
  4. **Why online `DB1` scrubbing is deferred:** With strict 2-of-3 local healing fixed, 5-node cold-`DB1` cluster quorum loss drops from $1.8 \times 10^{-8}$ to **$6.3 \times 10^{-18}$ – $8.7 \times 10^{-21}$ / server-year** (even assuming a 1-year uptime with zero online `DB1` scrubbing), 7–10 orders of magnitude past the $10^{-11}$ target.

### Deferred Follow-Up Noted

- **Blank-disk replacement API / guard (Item #1 caveat):** If all 4 local files (`1a`, `1b`, `1c`, `2`) are wiped on a node belonging to an already-running cluster, `checkLocals` treats startup as pristine initial bootstrap (`term = 0, seq = -1`), bypassing `repair_begin` and exposing 5+ node clusters to classic Raft amnesia split-brain. Documented in [doc/STORAGE.md](doc/STORAGE.md#checklocals) and [doc/repair/TARGET.md](doc/repair/TARGET.md#repairtargetinstall); adding a public API/guard for blank-disk replacement is deferred (may still be revisited later on this PR).

---

## 5. Completed: Tier 1 Item #4 (`gate.timems` Monotonic Clock & Bounded Step)

> **`MODEL.md` Tier 1 #4:** `[New — HIGH LIVENESS] Single Upper-Bit Flip in gate.timems Permanently Freezes the Node Clock`

This item is **fully completed** in both JavaScript and Rust across MonsterFt (`0.9.5-model`) and MonsterXt (`0.9.1-model`):

- **Locations:**
  - **MonsterFt:** [src/gate.js](src/gate.js), [src/proc.js](src/proc.js), [rust/src/gate.rs](rust/src/gate.rs), [rust/src/proc.rs](rust/src/proc.rs)
  - **MonsterXt:** `src/gate.js`, `src/proc.js`, `rust/src/gate.rs`, `rust/src/proc.rs`
- **Changes:**
  1. **Monotonic elapsed `Gate` clock (no sticky `Math.max` / `.max()`):** Replaced wall-clock `Date.now()` / `SystemTime::now()` + sticky `max()` with monotonic elapsed milliseconds anchored on the first ordered input (`start`, `tickCount === 1`) via `process.hrtime.bigint()` (JS) and `tokio::time::Instant::now()` (Rust), eliminating both NTP step artifacts and permanent sticky clock pinning.
  2. **Fail-fast `Gate` clock sanity checks (`_nextTimems` / `next_timems`):** On every ordered input, `Gate` fails fatally with `MONSTER_ILLEGAL` if the monotonic delta underflows (`elapsedNs < 0n` / `checked_duration_since == None`), if `timems` is corrupted or regresses (`now < timems` — catching even small upward bit-flips on the next 10ms tick), or if any post-start step (`tickCount > 1`) exceeds `max(10 * appendTimeout, 2 * localTimeout)`.
  3. **Independent `Proc` forward-step defense-in-depth:** On every ordered input after `start` (`tickCount >= 1`), all Procs independently enforce `timems - executor.timems <= max(10 * electionTimeout, 2 * localTimeout)` (default `15,000 ms` in MonsterFt), failing fatally with `MONSTER_ILLEGAL` so a corrupted `Gate` timestamp cannot freeze protocol timers across the Procs.

---

## 6. Completed: Tier 3 Rust Parity & Hardening (All 4 Items)

> **`MODEL.md` Tier 3 #1:** `[High — Parity Bug] Fatal ERR reply & DB2 close run after local on_error listeners`  
> **`MODEL.md` Tier 3 #2:** `[Medium — Uncaught Panic] Two .expect() calls on frame-bounded value(...) in RepairDb2`  
> **`MODEL.md` Tier 3 #3:** `[Medium — Hardening] SQLITE_DBCONFIG_DEFENSIVE depends solely on .cargo/config.toml`  
> **`MODEL.md` Tier 3 #4:** `[Low — Parity] Gate::await_event bypasses FT_MAX_WAITERS for non-Close events`

All four Tier 3 items are **fully completed**:

- **Fatal `ERR` reply & storage close ordering (#1):**
  - **MonsterFt Rust:** [rust/src/proc.rs](rust/src/proc.rs), [rust/src/apply.rs](rust/src/apply.rs)
  - **MonsterXt Rust:** `rust/src/apply.rs` (`rust/src/proc.rs` already sent best-effort `ERR` before `fatal`)
  - Added `fatal_with_reply` / `close_with(error, reply)` in `Proc` and `close_resources` + `fail_with_reply` + `parse_request` correlation in `Apply`, ensuring the strict sequence: **close storage (`DB1`/`DB2` + repair readers) → send best-effort `LocalReply::Err` to `Gate` → run `on_error` listeners → emit `on_close`**. Even if a child owner exits synchronously inside `on_error`, `DB1`/`DB2` are closed cleanly and fatal replies (including `Code::RepairCorrupt`) reach `Gate`.
- **Removed `.expect()` / `.unwrap()` panics in `RepairDb2` (#2):**
  - **MonsterFt Rust:** [rust/src/repair/db2.rs](rust/src/repair/db2.rs)
  - Replaced frame-bounded `value(...)` + `.expect()`/`.unwrap()` round-trips on `RepairSession`, `Error`, and `RepairResult` with direct `Value::Map` builders (`session_value`, `error_entries`, `repair_result_value`), verified byte-for-byte against serde encoding in unit tests.
- **Runtime `SQLITE_DBCONFIG_DEFENSIVE = true` (#3):**
  - **MonsterFt Rust:** [rust/src/storage.rs](rust/src/storage.rs), [rust/src/log.rs](rust/src/log.rs), [rust/src/generation.rs](rust/src/generation.rs), [rust/src/repair/pages.rs](rust/src/repair/pages.rs)
  - Added `storage::enable_defensive(&db)` and called it on every ordinary `DB1`, `DB2`, and read-only inspection connection (leaving only the two explicit `sqlite_dbpage` installer connections with defensive mode disabled), matching Node.js `node:sqlite` runtime behavior even when downstream crates omit `SQLITE_DEFAULT_DEFENSIVE`.
- **`Gate::await_event` waiter capacity cap (#4):**
  - **MonsterFt Rust:** [rust/src/gate.rs](rust/src/gate.rs)
  - **MonsterXt Rust:** `rust/src/gate.rs`
  - Stored `max_waiters` on `Gate` and enforced `waiters.len() >= self.max_waiters` (after pruning closed waiters) on non-`Close` `await_event` registrations, returning `Code::SendError` (`"Gate waiter capacity is exhausted"`) in parity with JS and `Command::Wait`.

---

## 7. Completed: Tier 2 — Generation Page Validation, `FREE_LEAF` Scrub Reads & `REPAIR_CORRUPT` Exit-vs-IPC Race

> **`MODEL.md` Tier 2:** `~4,060 unchecked bytes on monsterft_generation page & unread FREE_LEAF pages`  
> **`MODEL.md` Tier 2:** `REPAIR_CORRUPT exit-vs-IPC race`

Both items are **fully completed** in MonsterFt across JavaScript and Rust (`0.9.5-model`; neither applies to MonsterXt):

- **Full `monsterft_generation` page validation & `FREE_LEAF` scrub reads:**
  - **Locations:** [src/generation.js](src/generation.js), [src/dbpage.js](src/dbpage.js), [rust/src/generation.rs](rust/src/generation.rs), [rust/src/dbpage.rs](rust/src/dbpage.rs)
  - `canonicalGenerationPage` / `canonical_generation_page` now validates `raw` byte-for-byte against `generationTemplate(raw.length)` everywhere outside the 16-byte `generation` slice (`[cell+5..cell+21]`), closing unchecked B-tree header fields (`firstFreeblock`, `fragmentedFreeBytes`, `contentStart`) and all unallocated zero bytes.
  - `readDb2Range` / `read_db2_range` now reads `FREE_LEAF` pages via `sqlite_dbpage` before hashing the canonical zero template, matching `readImage` and surfacing media `IOERR`/truncated pages during scrub.
- **`REPAIR_CORRUPT` exit-vs-IPC race:**
  - **Locations:** [src/gate.js](src/gate.js), [src/supervisor.js](src/supervisor.js), [rust/src/gate.rs](rust/src/gate.rs), [rust/src/supervisor.rs](rust/src/supervisor.rs)
  - `Gate._stop` / `GateRunner::stop_with` snapshot cancelled non-`close` in-flight local requests (with `wasOpen`) into `_stoppedRequests` / `stopped_requests` (cleared on `close()`), and `_receiveLocal` / `receive_local` match late checksum-verified `REPAIR_CORRUPT` replies against them (preserving `_localRepairCandidate` for single-Proc runtime corruption vs. startup/`Apply` online repair).
  - `Supervisor._stopRun` / `SupervisorRunner::stop_attempt` briefly drain pending repair notices (`_waitRepairNotice` / `wait_repair_notice`, up to 25ms, waking immediately on arrival and 0ms when no requests were in flight) before tearing down the local IPC transport, eliminating the `SIGCHLD`-beats-IPC infinite restart loop even when a child exits synchronously inside `on_error`.

---

## 8. Completed: Tier 2 — `commandBytes` Envelope Margin, Post-Pruning `reconcileReceipt`, & Startup/Runtime Mailbox Eviction

> **`MODEL.md` Tier 2:** `commandBytes vs maxFrameBytes() boundary poison-pill`  
> **`MODEL.md` Tier 2:** `reconcileReceipt skips check when receipt.seq < first.seq`  
> **`MODEL.md` Tier 2:** `Startup mailboxCapacity exhaustion`

All three items are **fully completed** across JavaScript and Rust (`0.9.5-model` in MonsterFt, and applicable items 1 & 3 in MonsterXt `0.9.1-model`):

- **`commandBytes` worst-case envelope & node-ID margin (MonsterFt & MonsterXt, JS & Rust):**
  - **Locations:** MonsterFt [src/utilm.js](src/utilm.js), [src/gate.js](src/gate.js), [src/monster.js](src/monster.js), [rust/src/protocol.rs](rust/src/protocol.rs), [rust/src/gate.rs](rust/src/gate.rs), [rust/src/monster.rs](rust/src/monster.rs); MonsterXt `src/utilm.js`, `src/gate.js`, `src/monster.js`, `rust/src/protocol.rs`, `rust/src/gate.rs`, `rust/src/monster.rs`.
  - `commandBytes` / `command_bytes` now accepts the full cluster `nodes` list instead of `nodes.length` and reserves `256 + 2 * maxNodeIdBytes + 9 * nodes.length` plus per-item framing (`+5` in MonsterFt MessagePack, `+6` in MonsterXt Protobuf/MessagePack), guaranteeing identical deterministic admission across all members and ensuring every admitted command fits within `maxFrameBytes()` across `Gate → Proc`, `fwd_cmd`, `append` RPC, and `Apply` `execute`.
- **Unconditional post-pruning `reconcileReceipt` verification (MonsterFt JS & Rust):**
  - **Locations:** [src/utils.js](src/utils.js), [src/storage.js](src/storage.js), [rust/src/storage.rs](rust/src/storage.rs).
  - Added `receipt_seq` and `receipt_entry_hash` to `DB1.monsterft_meta` (updated alongside `applied_local_digest` in `copyApplyInto`, hashed in `stateDigest`, copied in `copyDb1Into`, and enforced in SQLite `CHECK` + `readMeta`).
  - `reconcileReceipt` / `reconcile_receipt` now unconditionally requires `receipt.seq === meta.receipt_seq` and `receipt.entry_hash === meta.receipt_entry_hash` (in addition to `applied_local_digest` and `verifyEntry` whenever `receipt.seq >= first.seq`), closing the post-pruning bit-flip gap.
- **Startup & runtime droppable mailbox eviction (MonsterFt & MonsterXt, JS & Rust):**
  - **Locations:** MonsterFt [src/gate.js](src/gate.js), [rust/src/gate.rs](rust/src/gate.rs); MonsterXt `src/gate.js`, `rust/src/gate.rs`.
  - Added `Gate._evictDroppable` / `GateRunner::evict_droppable`, which evicts the oldest droppable `cluster_message` (or `tick`, clearing `_tickQueued`/`tick_queued`) when `queue.len() >= maxInbox` while inserting `start` during `open()` or critical internal completions (`apply_result`, repair replies) in `_enqueue` / `enqueue`, keeping `queue.len() <= maxInbox` and client `append`/`drainCmd` backpressure intact.

---

## 9. Completed: Tier 2 — Cache-Bypassing `DB2` Scrub & Checksummed TCP Frame Headers

> **`MODEL.md` Tier 2:** `OS page cache / SQLite PCache masks disk rot from scrub`  
> **`MODEL.md` Tier 2:** `TCP framing desync (unchecksummed 4-byte length prefix)`

Both items are **fully completed** across JavaScript and Rust (`0.9.5-model` in MonsterFt, and TCP framing in MonsterXt `0.9.1-model`):

- **Cache-bypassing `DB2` scrub (MonsterFt JS & Rust):**
  - **Locations:** [src/apply.js](src/apply.js), [rust/src/apply.rs](rust/src/apply.rs).
  - Before `readDb2Range` / `read_db2_range` runs inside a `scrub` command, `Apply` executes `PRAGMA shrink_memory` on its live `DB2` connection (dropping clean SQLite `PCache` pages in both JS and Rust so silent `PCache` DRAM rot and on-disk changes are not masked).
  - On Linux, Rust `Apply` additionally invokes `libc::posix_fadvise(..., POSIX_FADV_DONTNEED)` on page 1, the scrubbed `DB2` byte slice `[(start - 1) * pageSize .. +count * pageSize)`, and `DB2-wal` (`0, 0`), forcing media readback without harming hot pages outside the scrub window. Node.js intentionally stays free of custom native addons (documented in [doc/APPLY.md](doc/APPLY.md)).
- **8-byte checksummed stream/TCP frame header (MonsterFt & MonsterXt, JS & Rust):**
  - **Locations:** MonsterFt [src/net/stream.js](src/net/stream.js), [src/net/stream.d.ts](src/net/stream.d.ts), [rust/src/net/tcp.rs](rust/src/net/tcp.rs), [rust/src/net/tcpcluster.rs](rust/src/net/tcpcluster.rs); MonsterXt `src/net/stream.js`, `src/net/stream.d.ts`, `rust/src/net/tcp.rs`, `rust/src/net/tcpcluster.rs`.
  - Replaced the unchecksummed 4-byte big-endian length prefix with an 8-byte header `[u32be length][u32be fmix32(length ^ 0x4d4e5354)]`. Any bit-flip in `length` or `headerCheck` (or all-zero garbage) is rejected immediately on byte 8 with `FRAME_CORRUPT` / `InvalidData` and closes the socket immediately instead of stalling for `bodyTimeout` (10s) or desynchronizing the TCP stream.

---

## 10. Planned Architecture: 3-Physical-Core CPU Pinning for `procA/B/C`

### Why CPU Pinning (Instead of `SYNC.reports` + Pairwise MACs)

Under a deterministic single-core CPU defect ("mercurial core" — defective ALU/SIMD/branch-predictor/L1 on one physical core), **`syncAgrees` is not the only affected code path**. If `procA`, `procB`, and `procC` can all run on the same defective physical core, **every** deterministic protocol path inside `procA/B/C` loses 3-Proc TMR independence:
- Raft election safety (`voted_for` equivocation, `current_term` / log-completeness comparison → split-brain),
- Raft Leader commitment (`matchIndex` quorum & current-term commit checks),
- Raft Follower log matching (`seqP`/`termP` & truncation),
- `XXH3-128` hashing, `MonsterEngine` `CMD`/`SYNC`/`scrub`/`repair` state machines, and `DB1` SQLite writes.

Adding pairwise keyed BLAKE3 + `SYNC.reports` would only protect `SYNC` aggregation while adding wire/key complexity and leaving the rest of Raft exposed on a 1-core host. Pinning `procA`, `procB`, and `procC` across **3 distinct physical cores** protects **all** of these paths simultaneously with zero wire-format changes and zero cryptographic overhead.

### Design Requirements (3 Cores Only — No 2-Core Option)

- **3 distinct physical cores (`procA` → Core $c_0$, `procB` → Core $c_1$, `procC` → Core $c_2$):**
  - Must select **distinct physical cores** (distinct `(package_id, core_id)` on Linux `/sys/devices/system/cpu/cpu*/topology/`), **never** two SMT/Hyper-Threading siblings of the same physical core (which share ALU/FPU/L1/ROB).
  - **Why 3 cores only (no 2-core mode):**
    - With 3 distinct physical cores, at most **1** Proc runs on any defective core.
    - This guarantees **both** 100% runtime fail-stop detection at `Gate` (3-of-3 split-checksum check) **and** 100% safe local 2-of-3 `DB1` majority healing on restart (2 healthy cores always outvote the 1 bad core — including across sudden power loss and latent `DB1` write corruption that didn't change tick outputs).
    - A 2-core split puts 2 Procs on one shared core, which breaks local 2-of-3 `DB1` healing under a defect on that shared core. Keeping the design strictly 3-core preserves the clean local-TMR model without special-case repair fallbacks.
- **Bonus synergy with `Apply` and `Gate`:**
  - Because `procA/B/C` span 3 distinct physical cores, any single defective core affects at most 1 Proc alongside `Gate` or `Apply`, so `Apply`'s `digestCmd` vs. `Proc`'s verification and `Gate`'s `XXH3` verification remain independently checked on other physical cores.
- **Platform behavior:**
  - **Linux (production):** Hard core affinity via `sched_setaffinity` (verified against physical core topology).
  - **macOS / non-Linux dev environments:** macOS does not expose hard physical-core pinning (`sched_setaffinity` is unavailable and soft thread-affinity hints are ignored on Apple Silicon), so pinning is gracefully disabled/optional for local dev and CI while strictly enforced on Linux production deployments.

---

## 11. Operational & Deferred Decisions

- **Cluster Transport Authentication (`TcpCluster`):** **Accepted as an operational boundary.** Production clusters run over WireGuard or an isolated private AWS VPC; no library-level transport MAC/HMAC layer is planned.
- **Blank-Disk Replacement Public API / Guard:** **Deferred.** Documented in [doc/STORAGE.md](doc/STORAGE.md#checklocals) and [doc/repair/TARGET.md](doc/repair/TARGET.md#repairtargetinstall); replacement nodes joining an already-running cluster must enter `RepairTarget` rather than cold-booting pristine.
- **Online `DB1` Scrubbing (Item #5b):** **Deferred.** Local 2-of-3 `DB1` healing already brings 5-node cold-`DB1` quorum loss far past $10^{-11}$ / server-year without online `DB1` scrubbing.
- **Raft `PreVote`:** **Deferred.** Standard Raft `PreVote` (Ongaro §9.6) remains a desirable standalone improvement for partition-storm protection, but is not required for `SYNC` hardening now that we are using 3-core pinning. If implemented on these branches, it will come last.

---

## 12. Queued Items from `MODEL.md` (Pending Detailed Design)

The following items from [MODEL.md](MODEL.md) remain queued for subsequent planning passes:

- **Tier 2:** Remaining SEU & protocol hardening gaps (`seq=0` canonical digest + `SYNC`, per-chunk repair verification + `repair_cancel` reliability).
