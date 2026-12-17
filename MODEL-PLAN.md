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
| **`syncAgrees` trusts `entry.agree` without checking `localDigest`** *(+ `TcpCluster` frame auth)* | Tier 2 | **Planned** | Design finalized below: pairwise 256-bit **keyed BLAKE3** (16-byte tags, used twice), append-time `SYNC` validation, commit-before-reply, and Raft `PreVote`. |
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

## 2. Planned Design: Eliminating `syncAgrees` Leader Trust (Without CPU Core Pinning)

> **`MODEL.md` Tier 2:** `syncAgrees trusts entry.agree without checking localDigest`  
> **Also addresses (`MODEL.md` Tier 2):** Unauthenticated `TcpCluster` peer-to-peer frames & pre-decode `msgpackr` `array32` OOM DoS.

### 2.1 Why This Matters

MonsterFt's 3-Proc split-checksum TMR catches transient/independent faults across `procA/B/C`. However, under a **deterministic host-level CPU defect** (a "mercurial core" executing the same deterministic instruction sequence on the Leader host), all three local Procs could silently compute the same wrong `SYNC` decision (`agree`, `disagree`, `digest`, `quorum`) while still passing Gate's 3-Proc checksum agreement.

Because only the Leader collects follower `monster_outcome` reports, a faulty Leader could:
- Misclassify agreeing/disagreeing nodes or fabricate a winning digest,
- Append the forged `SYNC` to its own log, and
- Replicate and commit it to followers who previously trusted `entry.agree` without proof.

Our design closes this **without requiring OS CPU core pinning** for `procA/B/C`, and stops a bad `SYNC` from **ever being appended or committed** on followers rather than trying to recover after commitment at `applySync` time.

---

### 2.2 Pillar A — Pairwise 256-Bit Keys & Keyed BLAKE3 (Used Twice)

#### Keying Model & Primitive
- **Primitive:** **Keyed BLAKE3** (`blake3::keyed_hash`), truncated to **16 bytes** (128-bit authentication tag) with distinct domain-separation prefixes for cluster wire frames vs. outcome reports.
  - Native keyed-MAC mode (no double-pass HMAC overhead), ~3–6 GB/s throughput (~5× faster than HMAC-SHA256, keeping even 4 MiB repair chunks under 1 ms).
- **Pairwise keys:** Every pair of cluster members `(i, j)` shares a 256-bit (32-byte) symmetric key $K_{i,j} = K_{j,i}$:
  - **3-node cluster:** 3 pairwise keys (each node stores 2 peer keys).
  - **5-node cluster:** 10 pairwise keys (each node stores 4 peer keys).
- **Where keys live:** Each node's `procA`, `procB`, `procC`, and `Gate` hold that node's pairwise keys $K_{\text{self}, *}$ (`Gate` needs them for pre-decode verification and offline `RepairTarget`).
  - This does **not** weaken cosmic-ray non-forgery (`Gate` still never synthesizes outgoing `B || C` tags from `procA/B/C`) and does **not** weaken `SYNC.reports` protection (Leader's `Gate` never holds $K_{P_2, P_3}$ between two other peers).
- **Local IPC & SQLite hashing:** Keep **`XXH3-128`** for local `Gate <-> Proc/Apply` IPC frames and `DB1`/`DB2` page/patchset hashing where peer authentication is unnecessary and memory-bandwidth speed is paramount.

#### Reuse #1: Split Pairwise Keyed BLAKE3 on Cluster Wire Frames
Because every cluster frame is already point-to-point (`from -> to`), replacing `XXH3-128` with a 16-byte pairwise keyed BLAKE3 MAC preserves Gate's exact unmodified-forwarding model:
1. Prepend a 1-byte `senderIdx` (index into sorted `nodes`, covered by the MAC) on cluster frames.
2. `procA` emits `payload`, `procB` emits `BLAKE3_keyed(K_{self, to}, domain || senderIdx || payload)[0..8]`, and `procC` emits `[8..16]`.
3. `Gate` checks `MAC == B || C` and forwards `[senderIdx || B || C || payload]` **unmodified** to peer `to`.
4. On receive, `Gate.onReceive(frame)` reads `senderIdx`, looks up $K_{\text{nodes}[\text{senderIdx}], \text{self}}$ in $O(1)$, and verifies the 16-byte MAC **before** decoding MessagePack (and all three Procs independently verify it too).
5. **Payoffs:**
   - Cryptographic peer authentication on `TcpCluster` (closes peer-ID spoofing and pre-decode JS `msgpackr` `array32` OOM DoS).
   - Automatic rejection if a `Gate` bit-flip misroutes a frame to the wrong peer (`node2`'s frame fails `node3`'s key).
   - *(Full confidentiality and strict transport replay protection remain mTLS/WireGuard's job in production.)*

#### Reuse #2: Unforgeable Outcome Reports in `SYNC.reports`
- When node $i$ finishes executing a `CMD` at `(cmdTerm, cmdSeq, cmdEntryHash)` and produces `local_digest`, it computes $N - 1$ pairwise 16-byte keyed BLAKE3 tags — one per other peer $p \in \text{nodes} \setminus \{i\}$:
  $$\text{tag}_{i \to p} = \text{BLAKE3\_keyed}\!\left(K_{i, p},\; \text{"monsterft-outcome"} \parallel \text{cmdTerm} \parallel \text{cmdSeq} \parallel \text{cmdEntryHash} \parallel \text{id}_i \parallel \text{local\_digest}\right)[0..16]$$
  *(Binding to `(cmdTerm, cmdSeq, cmdEntryHash)` guarantees a tag can never be replayed across term changes or overwritten log slots.)*
- **Compact flat encoding:** Because `nodes` is sorted, `auth` is a single flat `(N - 1) × 16`-byte buffer ordered by sorted peer IDs excluding the reporter (zero nested MessagePack map overhead):
  - **3-node cluster:** 2 tags = **32 B** `auth` + 16 B `digest` = **48 B** per report (**96–144 B** total in `SYNC`).
  - **5-node cluster:** 4 tags = **64 B** `auth` + 16 B `digest` = **80 B** per report (**240–400 B** total in `SYNC`).
- Node $i$'s `monster_outcome` carries `{ cmdSeq, digest, auth }`. The Leader verifies its own slot `auth[slot_for(leader)]` using $K_{\text{from}, \text{leader}}$ before accepting the report.
- When the Leader reaches a quorum or no-quorum decision, it computes its own `{ digest, auth }` and replaces `(agree, disagree, quorum, digest)` in `SYNC` with `reports`:
  ```text
  SYNC {
    type: 'sync',
    cmdSeq,
    reports: { nodeId -> { digest, auth } }
  }
  ```
  *(All decision fields — `quorum`, winning `digest`, `agree`, `disagree` — are deterministically derived from `reports` + sorted membership + `quorum` size.)*

**Why a broken Leader cannot forge `SYNC`:**
- The Leader does **not** possess $K_{i, j}$ for any pair of other nodes $i \neq \text{leader}, j \neq \text{leader}$.
- Therefore, the Leader cannot invent or alter follower $i$'s digest and still produce a valid tag for follower $j$'s slot.
- Because every quorum decision requires at least $q$ distinct agreeing authenticated reports (and no-quorum requires enough distinct disagreeing authenticated reports that `maxGroupCount + remainingUnreported < q`), a single faulty Leader cannot manufacture a quorum or fabricate a false no-quorum decision.
- Because the proofs live inside the Raft log entry, this works identically for **lagging/restarted followers** catching up later.

---

### 2.3 Pillar B — Append-Time `SYNC` Validation & Rejection (Preventing Bad Commits)

A follower validates every `SYNC` entry **during `append` RPC handling, before writing it to `raft_log` or sending `ack`**:

1. **Structural & Membership Validation:**
   - `cmdSeq` matches the pending/expected command sequence in the log prefix being appended.
   - `SYNC.reports` contains only valid, distinct member IDs, 16-byte digests, and `(N - 1) × 16`-byte `auth` buffers.
2. **Pairwise Keyed BLAKE3 Verification:**
   - Look up `(cmdTerm, cmdEntryHash)` for `cmdSeq` from `raft_log` (or the preceding entries of the same `append` batch).
   - For every reporter $i \in \text{SYNC.reports}$ with $i \neq \text{self}$, verify:
     $$\text{auth}_i[\text{slot\_for}(\text{self})] == \text{BLAKE3\_keyed}\!\left(K_{i, \text{self}},\; \text{"monsterft-outcome"} \parallel \text{cmdTerm} \parallel \text{cmdSeq} \parallel \text{cmdEntryHash} \parallel \text{id}_i \parallel \text{digest}_i\right)[0..16]$$
3. **Self-Consistency Check:**
   - If `self` is present in `SYNC.reports` and `pendingCommand?.cmdSeq === cmdSeq` (local receipt already applied), verify `SYNC.reports[self].digest == pendingCommand.localDigest`. *(For catching up on historical log entries where `self` hasn't applied `CMD` yet, step 2 still verifies every other reporter's MACs, and `applySync` enforces step 3 once `CMD` is applied.)*
4. **Decision Derivation Check:**
   - Independently derive from `SYNC.reports` that either a valid quorum exists (`count(winningDigest) >= quorum`) or quorum is provably impossible (`maxGroupCount + remainingUnreported < quorum`). Reject premature or inconsistent decisions.

**On Validation Failure:**
- The follower **refuses to append** the batch to `raft_log`.
- The follower replies to the Leader with an explicit rejection error (e.g., `SYNC_ILLEGAL`, carrying `term`, `cid`, and `badReporter` if a specific reporter's MAC failed).
- The follower **immediately triggers a `PreVote` election** (see Pillar D) to depose a broken Leader.

**Defense-in-depth at `applySync`:**
- When applying a committed `SYNC`, every node derives `quorum`, winning `digest`, `agree`, and `disagree` directly from `SYNC.reports` and checks `localDigest.equals(winningDigest)` instead of trusting a leader-asserted `agree` list.

---

### 2.4 Pillar C — Leader Rejection Rules & Commit-Before-Reply

#### Leader Reaction to `SYNC_ILLEGAL` Rejections
With pairwise keyed BLAKE3, **every** healthy follower can verify `SYNC` (not only lied-about followers), giving clean, uniform rules for both 3-node and 5-node clusters:

- **If a Raft quorum already ACKed `appendEntries(SYNC)`:**
  - Ignore a lone rejection — `SYNC` is validly authenticated and committed, so a single faulty follower cannot disrupt the healthy Leader.
- **If `SYNC` is blocked by $\ge 2$ rejections blaming the Leader's MAC or a malformed/inconsistent `SYNC`:**
  - **Step down AND fence for repair** (works on **both 3-node and 5-node**, because a lone faulty follower can never produce 2 rejections, while a broken Leader triggers 2 rejections on 3-node and up to 4 on 5-node).
- **If `SYNC` is blocked by rejection(s) blaming a *follower's* MAC (`badReporter != leader`):**
  - **Step down WITHOUT fencing.**
  - *Why:* Because the Leader can only verify its own slot `K_{B, leader}` and cannot check `K_{B, C}`, a faulty follower `B` could send a valid tag for `leader` with a corrupted tag for `C`. Once the Leader has appended `SYNC` at `(seq, T)` to its own log, Raft's Log Matching rule forbids overwriting `(seq, T)` in term $T$; stepping down lets term $T + 1$ legally replace the uncommitted `SYNC` using healthy peers' reports without fencing the healthy Leader.

#### Commit-Before-Reply for Client Command Results
- Currently, the Leader returns `append()` / `appendBatch()` results to the client as soon as outcome reports reach quorum and `SYNC` is appended (before `SYNC` commits).
- **Planned change:** Hold the client/forwarded command reply until the `SYNC` entry **commits**.
- **Why this pairs cleanly with append-time `SYNC` rejection:**
  - If a broken Leader constructs a bad `SYNC` that followers reject, the bad `SYNC` never commits and the caller never receives a premature/uncommitted result.
  - Once a healthy Leader takes over, it collects valid authenticated reports, appends and commits the real `SYNC`, and settles the command cleanly (with auto-repair isolating any dissenting/broken node).
  - Cost: one extra Raft replication round-trip on the final `SYNC` (already pipelined with the next queued `CMD` when busy).

---

### 2.5 Pillar D — Raft `PreVote` (Closing the Broken-Leader Caveat)

#### The Caveat
Because this threat model includes a deterministic CPU defect on the Leader host, there is a small residual chance that the broken Leader fails to obey the step-down rule after receiving `SYNC_ILLEGAL` — and keeps sending heartbeats that suppress normal election timeouts on followers.

#### How `PreVote` Solves It Cleanly
Adding standard Raft **PreVote** (Ongaro §9.6) lets followers initiate takeover immediately upon rejecting a bad `SYNC`, **without** allowing a lone faulty follower to disrupt a healthy cluster with election storms:

1. **PreVote RPC (`pre_vote_request` / `pre_vote`):**
   - A node starting an election (either from normal election timeout OR immediately upon rejecting a bad `SYNC`) first sends `pre_vote_request` proposing `nextTerm = term + 1` **without incrementing its durable `current_term`** and without modifying `voted_for`.
2. **Granting `PreVote`:**
   - A peer grants `pre_vote` if and only if:
     1. The requester's log is at least as up-to-date as the peer's log (standard Raft log-completeness check), **AND**
     2. Either:
        - The peer's election timeout has elapsed (no recent valid leader heartbeats), **OR**
        - The peer has **also rejected a bad `SYNC`** from the current leader in the current term (`badSyncRejectedTerm === term`).
3. **Transition to Real Election:**
   - Only after collecting a quorum of `pre_vote` grants does the node increment `current_term`, persist `voted_for = self`, and run a normal `vote_request` election.

#### Failure-Mode Matrix Under `PreVote`
| Scenario | Outcome |
| :--- | :--- |
| **Broken Leader sends bad `SYNC` (even if it fails to step down)** | A quorum of healthy followers reject the bad `SYNC`, mark `badSyncRejectedTerm = term`, immediately grant each other `PreVote`, advance to `term + 1`, and elect a healthy Leader. The broken Leader is deposed automatically and its uncommitted bogus `SYNC` is truncated by normal Raft log matching. |
| **Lone faulty follower falsely rejects a valid `SYNC`** | That follower sends `pre_vote_request`, but healthy peers still receive valid heartbeats/SYNCs from the healthy Leader and have NOT rejected a bad `SYNC`, so they deny `PreVote`. The cluster's `term` never bumps and the healthy Leader is completely undisturbed. |
| **Network-partitioned follower repeatedly timing out** | Standard `PreVote` benefit: cannot bump cluster `term` upon rejoining a healthy partition. |

---

### 2.6 Implementation Notes & Open Details for Section 2

When implementing Section 2, pin down these concrete details across both JS and Rust (preserving byte-for-byte parity):
1. **BLAKE3 dependency / binding:** Rust uses the standard `blake3` crate (`blake3::keyed_hash`); JS chooses a fast audited BLAKE3 package (e.g., native/WASM `blake3` or `@noble/hashes/blake3`, cross-tested byte-for-byte against Rust in `rust/test/encoding.rs`).
2. **Key configuration & validation:** Per-node key map `{ peerId -> 32-byte key }` validated at startup to cover all `nodes \ {self}` with exact 32-byte length (supplied to `Gate` and `procA/B/C`; never needed by `Apply`).
3. **Cluster wire frame format:** `[1-byte senderIdx][16-byte keyed BLAKE3 (B || C)][MessagePack payload]` for peer-to-peer cluster frames; local IPC frames (`Gate <-> Proc/Apply`) keep `[16-byte XXH3-128][MessagePack payload]`.
4. **Retention / log lookup for `(cmdTerm, cmdEntryHash)`:** When a follower validates an incoming `SYNC` during `append`, `cmdSeq` is guaranteed to be present in `raft_log` (pinned by `pending_cmd_seq` until `SYNC` commits) or in the preceding entries of the same `append` batch.
5. **Commit-before-reply interaction with pairing & timeouts:** Audit paired `SYNC + CMD` tests and `appendTimeout` behavior when client settlement moves from `SYNC` append to `SYNC` commit.

---

## 3. Queued Items from `MODEL.md` (Pending Detailed Design)

The following items from [MODEL.md](MODEL.md) remain queued for subsequent planning passes:

- **Tier 1 #1:** Online repair `current_term` / `voted_for` rollback (5+ node split-brain).
- **Tier 1 #2:** Permanent follower WAL-checkpoint pin leak (`localRepair` deadline + stop pinning follower `DB1`s).
- **Tier 1 #4:** `gate.timems` single upper-bit flip clock freeze (monotonic delta + bounded step validation in Procs).
- **Tier 1 #5:** Local 2-of-3 `DB1` self-healing on startup/runtime + online `DB1` scrubbing.
- **Tier 2:** Remaining SEU & protocol hardening gaps (`seq=0` canonical digest + `SYNC`, cache-bypassing `DB2` scrub, `FREE_LEAF` reads + generation-page validation, `REPAIR_CORRUPT` exit-vs-IPC race, `commandBytes` envelope margin, per-chunk repair verification + `repair_cancel` reliability, `reconcileReceipt` post-pruning gap, TCP framing length checksum, startup `mailboxCapacity` eviction).
- **Tier 3 (Rust):** Fatal `on_error` / `close` / best-effort `ERR` ordering in `Apply` and `Proc`, removing `.expect()` panics in `RepairDb2`, runtime `SQLITE_DBCONFIG_DEFENSIVE`, and `Gate::await_event` waiter cap parity.
