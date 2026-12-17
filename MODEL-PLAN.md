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
| **#1** Online repair rolls back `current_term` / `voted_for` (5+ node split-brain) | Tier 1 | Queued | — |
| **#2** Permanent follower WAL-checkpoint pin leak | Tier 1 | Queued | — |
| **#4** Single upper-bit flip in `gate.timems` freezes node clock | Tier 1 | Queued | — |
| **#5** Broken local 2-of-3 `DB1` self-healing & zero online `DB1` scrubbing | Tier 1 | Queued | — |
| Remaining Tier 2 items (`seq=0` digest, cache-bypass scrub, `FREE_LEAF` / gen page, `REPAIR_CORRUPT` race, `commandBytes` margin, repair per-chunk verify, `reconcileReceipt` gap, TCP length prefix, `mailboxCapacity`) | Tier 2 | Queued | — |
| Tier 3 Rust parity & hardening items (`on_error` ordering, `RepairDb2` `.expect()`, `SQLITE_DBCONFIG_DEFENSIVE`, `await_event` waiters) | Tier 3 | Queued | — |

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

## 3. Planned Architecture: 3-Physical-Core CPU Pinning for `procA/B/C`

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

## 4. Operational & Deferred Decisions

- **Cluster Transport Authentication (`TcpCluster`):** **Accepted as an operational boundary.** Production clusters run over WireGuard or an isolated private AWS VPC; no library-level transport MAC/HMAC layer is planned.
- **Raft `PreVote`:** **Deferred.** Standard Raft `PreVote` (Ongaro §9.6) remains a desirable standalone improvement for partition-storm protection, but is not required for `SYNC` hardening now that we are using 3-core pinning. If implemented on these branches, it will come last.

---

## 5. Queued Items from `MODEL.md` (Pending Detailed Design)

The following items from [MODEL.md](MODEL.md) remain queued for subsequent planning passes:

- **Tier 1 #1:** Online repair `current_term` / `voted_for` rollback (5+ node split-brain).
- **Tier 1 #2:** Permanent follower WAL-checkpoint pin leak (`localRepair` deadline + stop pinning follower `DB1`s).
- **Tier 1 #4:** `gate.timems` single upper-bit flip clock freeze (monotonic delta + bounded step validation in Procs).
- **Tier 1 #5:** Local 2-of-3 `DB1` self-healing on startup/runtime + online `DB1` scrubbing.
- **Tier 2:** Remaining SEU & protocol hardening gaps (`seq=0` canonical digest + `SYNC`, cache-bypassing `DB2` scrub, `FREE_LEAF` reads + generation-page validation, `REPAIR_CORRUPT` exit-vs-IPC race, `commandBytes` envelope margin, per-chunk repair verification + `repair_cancel` reliability, `reconcileReceipt` post-pruning gap, TCP framing length checksum, startup `mailboxCapacity` eviction).
- **Tier 3 (Rust):** Fatal `on_error` / `close` / best-effort `ERR` ordering in `Apply` and `Proc`, removing `.expect()` panics in `RepairDb2`, runtime `SQLITE_DBCONFIG_DEFENSIVE`, and `Gate::await_event` waiter cap parity.
