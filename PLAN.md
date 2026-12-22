# MonsterFt v2 (BFT) Architecture & Implementation Plan

> **Goal:** Evolve MonsterFt so it survives **single-host common-mode hardware faults** — cosmic rays and silent hardware defects hitting a server's CPU uncore, shared L3 cache, memory controller, PCIe/storage controller, or zero-bug Linux kernel RAM — at **`1 in 100 Billion` (`1e-11`) per cluster-year** on flagship `N = 10` (`> 1 in 1B` Integrity & transient Durability on `N = 7`, entry BFT on `N = 4`), using **pure software on commodity single-NVMe servers with no RAID-1, no 3-Proc local TMR, and no 4-core CPU pinning**.
>
> **Threat Model — Non-Adversarial (Hardware-Fault) BFT:** MonsterFt v2 uses Byzantine Fault Tolerant (BFT) protocols strictly to tolerate **arbitrary hardware and kernel-memory faults** (cosmic rays, silent bit-flips, corrupted DMA/PCIe transfers, stuck or equivocating CPU cores) — **not** human cryptanalytic or active network adversaries attempting brute-force hash collisions, key compromise, or RPC correlation-ID guessing. Accordingly, native **`XXH3-128`** ($2^{-128} \approx 2.9 \times 10^{-39}$ accidental collision probability) is retained for log/state/page digests while **`libsodium` Ed25519** authenticates every wire RPC frame and Quorum Certificate against arbitrary single-host corruption.
>
> **Implementation Workflow:** Prototype and iterate on the JavaScript reference implementation first under `src2/` and `test2/` (leaving existing `src/` and `test/` untouched), review and refine the JS protocol and APIs, and only then port to Rust.

---

## 1. Prior Works & Protocol Lineage

The new BFT MonsterFt replaces Raft's crash-fault-only "strong leader" with a **2-round, Ed25519 Quorum-Certificate (QC) BFT consensus engine** layered beneath MonsterFt's existing deterministic SQLite execution, `SYNC` verification, scrubbing, and online page repair.

It draws specifically from four lineages (and deliberately avoids naive "BFT-Raft" designs like Tangaroa, whose unverified log-length elections have published safety and liveness flaws):

| Prior Work | What MonsterFt v2 Adopts | What MonsterFt v2 Omits / Changes |
| :--- | :--- | :--- |
| **Jolteon / 2-Chain HotStuff** *(Yin et al., PODC 2019; Gelashvili et al., FC 2022)* | Linear $O(N)$ leader-collected **Quorum Certificates (`PrepareQC`, `SyncQC`, `TimeoutQC`)**, 2-RTT steady-state commit latency, `highQC` locking rule, and clean `Timeout` → `NewView` leader rotation. | MonsterFt keeps **1 unresolved `CMD` at a time** (no speculative multi-block pipelining needed) and fuses Round 2's generic `CommitQC` with SQLite execution agreement (`SyncQC`) via **deferred `DB2 COMMIT`** (`Apply` stages uncommitted on `PrepareQC` and commits `DB2` strictly on `SyncQC`). |
| **Viewstamped Replication (VSR)** *(Oki & Liskov 1988; Liskov & Cowling 2012)* & **PBFT** *(Castro & Liskov, OSDI 1999)* | Explicit **`view`** epochs, deterministic round-robin leader schedule (`leader(view) = nodes[view % N]`), quorum-proved **`ViewChange` / `NewView`** recovery (replacing Raft's unverified log-length `RequestVote`), and client-verifiable quorum receipts. | Starts with **Ed25519 everywhere** (via `libsodium`) for simplicity and universal `QC` transferability, rather than PBFT's $O(N^2)$ pairwise MAC-vector hot path (kept as a documented optional optimization if single-item Same-AZ latency ever warrants it). |
| **UpRight** *(Clement et al., SOSP 2009)* | Clear separation of crash tolerance $c = N - Q$ (Durability/Liveness) and Byzantine safety tolerance $b = 2Q - N - 1$ (Integrity), enforcing $2Q - N \ge 2$ on every valid cluster config and using **`b + 1 = 2Q - N`** for all Byzantine authenticity thresholds (`RepairManifestQC`, `forgot`, early `done`, Bracha timeout amplification). | Defaults to symmetric $3f + 1$ tiers (`4 / 7 / 10`) where $c = b = f$, while still allowing higher-safety quorums (e.g., `N = 5, Q = 4` where $c = 1, b = 2$). |
| **MonsterFt v0.9.x** *(existing codebase)* | Deterministic SQLite `Apply` with Session Extension `patchsetHash` + `outcomes` agreement (`SYNC`), cache-bypassing background `DB2` scrubbing (`PRAGMA shrink_memory` + Linux `POSIX_FADV_DONTNEED`), and per-group (`1,024`-page) quorum-voted `DB2` online repair + `finalizeRepair`. | Eliminates local 3-Proc TMR (`Gate` + `procA`/`procB`/`procC` + local IPC + 4-core pinning) and upgrades `DB1` repair from single-leader trust to hash-chained `SyncQC`-anchored reconstruction (`>= b + 1` quorum confirmation). |

**Why it is closer to VSR / PBFT / 2-Chain HotStuff than Raft on the consensus layer:**  
Raft's two defining crash-fault shortcuts — unverified `(lastTerm, lastSeq)` election comparisons and 1-phase `AppendEntries` — both break when a single server can behave Byzantine. Replacing them with signed `PrepareQC` locking and `TimeoutQC` / `NewView` makes Layer 1 structurally **2-chain VSR/HotStuff**, while keeping MonsterFt's sequential SQLite `DB1` log, `CMD` / `SYNC` execution model, scrubbing, and page-level repair on top.

---

## 2. Recommended Cluster Tiers & Modeled Reliability

### Scope & Assumptions
- **In scope:** Independent hardware faults across servers **including complete single-host common-mode hardware faults** (cosmic rays and silent defects hitting CPU cores, CPU uncore, shared L3 cache, memory controller, PCIe/NVMe controller, DRAM, NVMe media bit-rot, and zero-bug Linux kernel RAM on any server).
- **No 3-Proc local TMR & no RAID-1 required:** Every server runs a **single MonsterFt node** (`1` `DB1` + `1` `DB2` on a single unmirrored NVMe drive, zero 4-physical-core pinning, zero 3-inode binary tricks).
- **Out of scope:** Hypothetical software bugs in MonsterFt, Linux, or SQLite; multi-node correlated failures (same-batch NVMe firmware cliffs, simultaneous multi-AZ outages, operator mistakes).
- **Workload, runtime & scrub defaults:** 100 GiB `DB2`, `scrubPages = 4_096` / `scrubIntervalCmd = 0` / `scrubIntervalMs = 4_000` (`4.0 MiB/s`, $T_{\text{scrub}} = 7.14\text{ hr}$), `90%` partial (`5 min`) / `10%` full (`20 min`) online repairs, exponential serial hardware replacement (`MTTR_HW` = `6 / 12 / 24 hr`). *(As in `MODEL.md`, the `T_det = 3.57 hr` cold-`DB1` and cold-`DB2` durability figures assume the **Rust production runtime on Linux** with `POSIX_FADV_DONTNEED`, not the JS reference prototype where `PRAGMA shrink_memory` cannot evict clean OS page-cache pages.)*
- **Consensus-plane Byzantine rate (`λ_active`) & detection window (`T_det`):** Cold `DB2` disk bit-rot (`1.85%/yr`) cannot forge consensus votes (divergent `DB2` hashes fail closed into Durability, not SDC). Active CPU + uncore + L3 + MC + active RAM faults (`λ_active = 2e-3 / srv-yr` baseline; even at `5×` higher `λ_active = 1e-2 / srv-yr` for the expanded uncore/kernel scope, flagship `N = 10` remains `1 in 1.76e15` transient / `1 in 9.65e11` at `24h` serial, while `N = 7` scales by $5^3 = 125\times$ to `~1 in 5.74e10` transient / `~1 in 6.34e8` at `24h` and `N = 4` by $5^2 = 25\times$ to `~1 in 2.05e6` / `~1 in 3.04e5`) affecting execution, `DB2`, or `DB1` are exposed automatically on commands, background `DB2` scrubs, and local `DB1` scrubs (**parallel self-fencing transient baseline: `T_det = 3.57 hr`** average scrub half-cycle, cleared by self-fencing + online repair; consensus-only faults without `DB2`/`DB1` divergence are bounded by the `24h` / `7d` / `60s` columns below). **Cold `DB1` protection (local non-consensus `DB1` scrubber & row checksums):** Both `bft_state` and `monsterft_meta` carry `XXH3-128` `row_hash` checksums plus cross-field safety invariants verified on boot and scrub. Because v2 removes local 3-Proc `DB1` mirroring, each node independently runs a lightweight local background `DB1` scrubber (`Db1Scrubber`) paced automatically to **1 full `DB1` sweep per `DB2` scrub cycle** (subject to the `rpcMax` per-step row cap so tiny `DB2`s with full `400,000`-row `DB1`s still stay bounded per tick) using the existing scrub options (`scrubPages`, `scrubIntervalMs`, `scrubIntervalCmd` — zero extra user configs; `scrubPages = 0` disables both). It evicts clean SQLite `PCache` via `PRAGMA shrink_memory` (plus Linux `POSIX_FADV_DONTNEED` on `DB1`/`DB1-wal` in Rust), verifies `bft_state` `row_hash`, cryptographic QCs, and `monsterft_meta` `row_hash` + `applied_entry_hash` at cycle start, and walks `bft_log` backwards from `commit_qc.entryHash` verifying `XXH3-128` row hashes and `prev_hash` linkage (`~64 KiB/s` on `1.6 GiB DB1` / `100 GiB DB2`), keeping cold-`DB1` `T_det = 3.57 hr` (`< 1e-18` on `N = 10`, `< 1e-12` on `N = 7`) and self-fencing any single damaged node into `REPAIR_CORRUPT` before rot can accumulate. **Persistent hardware defects** (failing DIMMs / mercurial cores) or consensus-only faults without `DB2`/`DB1` divergence assume operators wire `SyncQC` self-fencing, `DB2`/`DB1` scrubbing, peer `SIG_INVALID` / `QC_INVALID` / equivocation `warn` events (since silent CPU SDC does not trigger `EDAC`/`MCE`), and host `EDAC`/`MCE` monitoring into alerting/replacement within the **`24h` serial `MTTR_HW` baseline** (`7d` footnote). The tighter **`60s`** column applies strictly to observable wire-fault modes (`SIG_INVALID` / `QC_INVALID` / equivocation `warn` events) acted on by an external automated quarantine controller (invalid peer frames are logged and dropped rather than auto-fencing the sender).
- **Ingress, egress & read-path user contract:** Achieving `1e-11` end-to-end integrity requires the same hardened client contract as v0.9: callers must include an off-host input checksum or client signature verified inside `apply()` plus a **unique per-request client nonce/idempotency key** inside **every** command requiring real-time freshness — including non-idempotent mutations, idempotent writes, and **BFT-verified reads** (`appendWithProof`) — so a single-host fault on the ingress server cannot corrupt, alias, or replay an older committed `SyncQC` on a lagging replica; remote clients requiring single-host common-mode egress protection must use `appendWithProof` / `appendBatchWithProof` and verify `verifySyncQc(..., items)` off-host. Because `appendWithProof(buf)` throws `outcome.reason` without returning `syncQc` on application rejection, callers requiring cryptographically verified **rejections** (not just fulfilled replies) must use `appendBatchWithProof([buf])` (or return structured fulfilled results) and treat thrown `appendWithProof` errors as unproved/retryable. Without local 3-Proc TMR, single-host SQLite reads have no single-host common-mode protection; BFT-verified reads currently go through consensus (`appendWithProof` with a unique per-request nonce) or app-level quorum reads across `>= b + 1` replicas (a dedicated linearizable read-only quorum RPC is out of v2.0 scope).

### Recommended 3-Tier Cluster Ladder (`3f + 1`, No Local TMR, No RAID)

| Tier | Config `(N, Q)` | Tolerates (`f` arbitrary or dead hosts) | **Integrity (SDC / cluster-yr)** *(`λ_active = 2e-3/yr`: transient `3.57h` · persistent `24h` serial · auto-quarantine `60s`)* | **Durability — Transient** *(100 GiB, silent → 100% UECC)* | **Durability — Whole-Server `2%–3%` AFR** *(single NVMe, `6h` / `12h` / `24h` serial)* |
| :--- | :---: | :---: | :--- | :--- | :--- |
| **Minimal (Entry BFT)** | **`N = 4, Q = 3`** | `f = 1` | `1 in 5.12e7` · `24h`: `1 in 7.60e6` · `60s`: `1 in 1.10e10` | `1 in 5.22e5` | `6h`: `1 in 112K–70.9K` · `12h`: `1 in 67.1K–39.9K` · `24h`: `1 in 37.2K–21.3K` |
| **High-Assurance** | **`N = 7, Q = 5`** | `f = 2` | **`1 in 7.18e12`** · `24h`: `1 in 7.93e10` *(12h: `3.17e11`)* · `60s`: **`1 in 3.29e17`** | **`1 in 1.16e11`** – `7.7e9` *(>`1e11` at `16 MiB/s`)* | `6h`: `1 in 466M–197M` · `12h`: `1 in 140M–55.4M` · `24h`: `1 in 38.8M–14.8M` |
| **Primary (Flagship)** | **`N = 10, Q = 7`** | `f = 3` | **`1 in 1.10e18`** · `24h`: **`1 in 6.03e14`** *(7d: `1.76e12`)* · `60s`: **`1 in 1.08e25`** | **`1 in 1.26e16`** – **`1.23e14`** | `6h`: **`1 in 1.4T–399B`** · `12h`: **`1 in 213B`** (`2%`) – `56.2B` (`3%`) · `24h`: `1 in 29.5B–7.5B`\* |

*\*`N = 4` is the entry BFT tier (`1 in 51.2M` transient / `1 in 7.60M` persistent `24h`; reaches `> 1 in 10B` only with `60s` automated host quarantine). On flagship `N = 10`, Integrity exceeds `1 in 100B` even under `24h` serial hardware replacement (`1 in 6.03e14`) and `7d` unalerted persistent faults (`1 in 1.76e12`); for Whole-Server Durability, strict memoryless exponential serial swaps exceed `1 in 100B` at `6h` (`2%–3%` AFR) and `12h` (`2%` AFR), while parallel whole-server swaps (`~4.8×–5.3×` tighter in the combined CTMC) push `12h` at `3%` AFR (`~1 in 269B`) and `24h` at `2%` AFR (`~1 in 145B`) above `1 in 100B` (whereas `24h` at `3%` AFR reaches `~1 in 39.7B`); deployments requiring strict memoryless `24h` serial replacement or `3%` AFR `24h` at `>= 1 in 100B` can size up to `N = 13, Q = 9` (`f = 4`).*

**Hardware efficiency note:** Moving from v0.9's 7-node local-TMR cluster (`7 × 4 = 28` pinned physical cores, `21` `DB1` files) to v2's flagship **`N = 10, Q = 7`** cluster (`10 × 2 = 20` ordinary vCPUs/cores, `10` `DB1` files) uses **fewer total CPU cores**, requires **no core pinning and no RAID-1**, and closes single-host kernel/uncore/L3/MC common-mode faults to `< 1e-14` Integrity and `> 1 in 100B` Durability (`6h` / `12h@2%` serial or bounded/parallel `24h` swaps).

**Operational caveats:**
- **Same-host auto-repair vs. persistent hardware defects:** `Supervisor` auto-repairs onto the same physical host; operators should cap repeated auto-repairs per host in `beforeRepair` (e.g., quarantine/halt if a host triggers `>= 2` repairs in 24 h) so a failing DIMM/CPU does not cycle back into quorum indefinitely.
- **Single-pass repair duration:** Transient durability assumes single-pass repairs (`5 min` partial / `20 min` full); sustained view thrashing or network partitions during repair extend exposure accordingly.
- **`Db1Scrubber` vs. high write rates:** On busy clusters (`>= 100 CMD/s`), `prune()` can advance `log.begin` past `Db1Scrubber`'s backward cursor, ending a cycle early with `cycleCheckedRows < keepTarget` (harmless for cold-`DB1` durability because pruned rows lived well under `T_det`, and `bft_state`/`monsterft_meta` QCs are still verified every cycle).

---

## 3. Cryptography & Quorum Certificates (`libsodium` + `XXH3-128`)

### Primitives
- **Signatures (`libsodium` Ed25519) & Homogeneous Cluster Scope:** **`libsodium-wrappers`** in JS (`src2/`) and **`libsodium-rs`** in Rust (`rust/`, including Ed25519 batch verification), isolated behind `src2/crypto.js`. Detached Ed25519 signatures (`crypto_sign_detached` / `crypto_sign_verify_detached`, 32-byte public key, 64-byte secret key, 64-byte signature). **Homogeneous runtime requirement:** All JS cluster nodes must run the same Node.js version, OS, and SQLite version, and all Rust cluster nodes must run the same binary, OS, and SQLite version (mixed JS/Rust or cross-version clusters are out of scope).
- **Hashing (`XXH3-128`, Hardware-Fault BFT Scope):** Retain native **`XXH3-128`** (`xxhash-addon` in JS, `xxhash-rust` in Rust; 16-byte digests) for `prevHash`, `prevDigest`, `entryHash`, `patchsetHash`, `outcomesHash` (domain-tagged with recursive sorted plain-object keys; `apply()` return values are restricted to plain MessagePack-round-trip-safe types — primitives, `Buffer`/`Uint8Array`, `Date`, `Array`, and plain `Object`s — rejecting `Map`, `Set`, `RegExp`, non-`Uint8Array` TypedArrays, fulfilled `Error`s, custom class instances, and own `__proto__` keys; deterministic values are the user's responsibility), `localDigest`, and `db2GroupHash`. Keeping native `XXH3-128` avoids WASM hashing overhead in JS, preserves fast 100 GiB `DB2` scrubbing/repair, keeps `bft_log` digests compact, and gives $2^{-128} \approx 2.9 \times 10^{-39}$ accidental collision probability against MonsterFt's **hardware-fault / cosmic-ray (non-adversarial-collision) BFT threat model** (while `libsodium` Ed25519 internally applies SHA-512 over the small signed consensus preimages).
- **Cluster-Scoped Domain Separation:** Every Ed25519 signing preimage is encoded as `"monsterft:bft:v1:" || clusterId (16 B) || ":" || tag || "\0" || msgpack(fields)`, where **`clusterId`** is automatically derived as `XXH3_128("monsterft:cluster:v1\0" || sorted (nodeId || "\0" || pubKey32)...)` (node IDs forbid `\0`), so a signature from one RPC/phase or one cluster roster can never replay in another (zero public API change).
- **Signed Raw RPC Frames:** Every network RPC frame is transmitted as `[sig64 || msgpack(msg)]` where `sig64 = Ed25519(domain(clusterId, "frame"), [msg.from, XXH3_128(payload)])`. The node ingress verifies the frame signature against `pubKeys.get(msg.from)` before dispatching any RPC (with sign-once broadcast caching per turn). Ad-hoc point-to-point `sig` fields are unnecessary; only transferable QC/embedded signatures (`PrepareVote`, `SyncVote`, `TimeoutVote`, `RepairRequest`, `RepairReport`) carry inner Ed25519 signatures.

### Quorum Certificates (`QC`)
A `QC` bundles a certified statement with **$Q$ distinct valid Ed25519 signatures** (`Array<[nodeId, sig64]>` sorted by `nodeId`). Validation enforces `isSafeQuorum(N, Q)` ($2Q - N \ge 2$) and rejects duplicate signers, unknown `nodeId`s, `< Q` entries, or any invalid signature.

1. **`PrepareQC`** *(Round 1 — Order & Lock Proof):*
   - Signed statement: `("prepare", view, seq, prevHash, prevDigest, entryHash)`
   - Proves $Q$ servers verified the proposal payload, checked non-equivocation for `(view, seq)`, persisted the entry in `DB1`, and locked `(view, seq, entryHash)`. Unlocks **staged (uncommitted)** `Apply` execution on `DB2` inside an open SQLite transaction (`DB2 COMMIT` is deferred until `SyncQC`; if a view change supersedes `seq`, `DB2` cleanly executes `ROLLBACK`).
2. **`SyncQC`** *(Round 2 — Commit + Execution-Agreement Proof, MonsterFt's upgrade over generic `CommitQC`):*
   - Signed statement: `("sync", view, seq, entryHash, localDigest)` where `localDigest = XXH3_128("monsterft:cmd:v1\0" || msgpack([entryView, seq, entryHash, patchsetHash, outcomesHash]))` (for genesis DDL setup `seq === 0n`, `Apply` runs without a SQLite Session and sets `localDigest = ZERO_HASH`).
   - Proves $Q$ servers locked and committed `(view, seq, entryHash)` **and** independently executed `Apply` on SQLite `DB2` producing the exact same `patchsetHash` and `outcomes`. Receipt of `SyncQC` triggers `DB2 COMMIT` on every agreeing replica.
   - *(Note: Standalone Layer 1 `BftEngine` tests without `Apply` use `localDigest = null`, functioning identically to a pure `CommitQC`; Layer 2 `MonsterEngine` enforces `allowNullDigest = false`.)*
3. **`NoQuorumProof`** *(Fail-Closed Divergence Proof):*
   - Bundles the matching **`PrepareQC`** together with valid non-null signed `SyncVote`s for `(view, seq, entryHash)` such that **for every distinct `localDigest` $d$, at least $N - Q + 1 = c + 1$ valid signed votes carry a digest $\neq d$** (proving no digest can reach $Q$ votes for an actually prepared entry).
   - On symmetric $3f + 1$ tiers ($c = b = f$), $\le f$ Byzantine hosts can never forge $f + 1$ conflicting votes and every verified `NoQuorumProof` durably fences `REPAIR_NO_QUORUM`. On higher-safety UpRight configs ($b > c$, e.g., `N = 5, Q = 4`), `c + 1 <= conflicts < b + 1` halts the node transiently (rolling back staged `DB2` and leaving `repair_state = 0` and `node.repairNeeded = false` so `Supervisor` restarts intact nodes without trapping them in `RepairTarget`; if `c + 1` hosts have *persistent* corruption rather than a transient fault, repeated transient `REPAIR_NO_QUORUM` halts require operator inspection/replacement of the faulty hosts), while `>= b + 1` (`2Q - N`) conflicts durably fence `REPAIR_NO_QUORUM`.
4. **`TimeoutQC`** *(View-Change Proof):*
   - Signed statement: `("timeout", view, highQcRef)` where `highQcRef = (highQc.view, highQc.seq, highQc.entryHash) | null` (each voter attaches its actual `highQc` object in the `TimeoutVote` message, and `TimeoutQC` preserves the single highest `highQc` plus the $Q$ signed `(view, highQcRef)` tuples).
   - Proves $Q$ servers exited `view` and authorizes `leader(view + 1)` to start `view + 1` extending the highest `PrepareQC` seen across the quorum.

---

## 4. Consensus & Execution RPC Types (Layers 1 & 2)

Every wire message is framed as `[sig64 || msgpack({ from, type, ... })]` (bounded depth & size) and authenticated at ingress via Ed25519 (`C.decodeSignedFrame`) before dispatch; transferable votes and QCs additionally carry inner Ed25519 signatures. *Repair RPC types are deferred to Section 7.*

### Hot-Path Sequence (2 Network RTTs)

```mermaid
sequenceDiagram
    participant C as Client
    participant L as Leader (view v)
    participant R as Replicas (Q-1 peers)

    C->>L: Forward / local append(items)
    L->>R: Propose(v, seq, entry, parentQc, [newView])
    R->>R: Verify lock & non-equivocation, write DB1
    R->>L: PrepareVote(v, seq, entryHash, sig)
    L->>L: Assemble PrepareQC (Q sigs), lock DB1
    L->>R: Prepare(PrepareQC)
    par All Q+ nodes
        L->>L: Lock DB1, stage Apply(DB2) uncommitted, compute localDigest
        R->>R: Verify PrepareQC, lock DB1, stage Apply(DB2) uncommitted
    end
    R->>L: SyncVote(v, seq, entryHash, localDigest, sig)
    L->>L: Assemble SyncQC (Q matching sigs), COMMIT DB2
    L-->>C: ClientReply(cmdSeq, outcomes, SyncQC)
    L->>R: Commit(SyncQC)  %% replicas verify SyncQC and COMMIT DB2
```

### Layer 1 RPCs — Log Replication & View Consensus (`BftEngine`)

| RPC `type` | Direction | Key Fields | Purpose & Verification Rule |
| :--- | :--- | :--- | :--- |
| **`propose`** | Leader → Replicas | `view`, `seq`, `entryView`, `prevHash`, `prevDigest`, `entry`, `entryHash`, `parentQc`, `newView?`, `lockQc?` | Proposes an entry at `seq`. Replicas verify `from === leader(view)`, `timeoutView < view`, decoded payload validity (`isValidProposedEntry`), non-equivocation at `(view, seq)`, hash-chain `(prevHash, prevDigest)`, `entryView` bounds, and the safe locking rule against `bestQc = max(validLockQc, validNewView?.highQc)` (rejecting `seq < bestQc.seq`; requiring `entryHash === bestQc.entryHash` whenever `bestQc.seq === seq`; and if locked at `seq`, requiring `entryHash === lockedQc.entryHash` or `bestQc.seq === seq && bestQc.view > lockedQc.view && entryHash === bestQc.entryHash`). Whenever a leader or replica unlocks a lower-view `lockedQc` at `seq` via a verified higher-view `PrepareQC` and overwrites `bft_log[seq]`, it atomically advances and persists `locked_qc = bestQc` in the same `DB1` transaction so `bft_log[seq]` always matches `lockedQc`. Leaders attach `lockQc` only when `lockQc.view < view` and their own `lockedQc` outranks `newView.highQc` (rotating cleanly to `view + 1` on same-view restart with uncommitted `lockedQc` or unrecoverable `voted_*`), and persist `last_timeout_qc` across restarts. |
| **`prepare_vote`** | Replica → Leader | `view`, `seq`, `entryHash`, `sig` | Round 1 signed vote. Persisted to `DB1` (`bft_state.voted_*`) before sending so a crash-restart can never double-sign a conflicting proposal in `(view, seq)`. |
| **`prepare`** | Leader → Replicas | `prepareQc` | Delivers the assembled `PrepareQC` ($Q$ `prepare_vote` sigs). Replicas verify `timeoutView < prepareQc.view` and `prepareQc`, atomically persist `locked_qc = prepareQc` in `DB1`, and trigger the `onPrepared()` hook (timed-out nodes ignore `prepare` so `TimeoutVote(v)` remains immutable; `viewTimer` resets only on a new `PrepareQC` lock). If a replica receives a valid `Prepare(PrepareQC)` for `(view, commitSeq + 1)` without the matching local `bft_log` row, it caches the verified `PrepareQC` and sends a `retryMs`-throttled **`propose_req`** (`view, seq, entryHash`) to `leader(view)` (suppressed on same-view equivocation or pending async `Apply`, re-triggered once `appliedSeq === commitSeq`). The leader replies with **`Propose` only** (preventing feedback loops), and the replica uses the cached higher-view `PrepareQC` to unlock any stale lower-view `lockedQc` and apply immediately on arrival. |
| **`commit`** | Leader → Replicas | `syncQc` *(or `commitQc`)* | Delivers the finalized Round 2 `SyncQC` (also piggybacked as `parentQc` on the next `propose` or on `heartbeat` to save messages). Replicas verify $Q$ signatures, advance `commitSeq` (and `view` if `syncQc.view > view`), and commit their staged `DB2` transaction. |
| **`timeout`** | Replica → All / Next Leader | `view`, `highQc`, `highEntry?`, `commitQc?`, `sig` | Sent when `viewTimeout` expires without leader progress (or when a replica observes valid `timeout`s from $b + 1 = 2Q - N$ peers — Bracha/Jolteon amplification, guarded by `view < MAX_INT`). Sets `timeoutView = max(timeoutView, view)` and persists its immutable signed `TimeoutVote(view)` in `DB1` (`bft_state.timeout_vote`) so it can never equivocate in `view` even across crash-restart, and rejects any message advertising an uncommitted `highQc.seq > commitSeq` without a hash-verified `highEntry` (unless already in local `bft_log` or covered by `commitQc`). |
| **`new_view`** | Next Leader → Replicas | `view`, `timeoutQc`, `highEntry?`, `commitQc?` | Starts `view` (`leader(view)`) carrying `TimeoutQC(view - 1)` (which embeds `highQc`, persisted across leader restarts) plus mandatory hash-verified `highEntry` whenever `highQc.seq > commitSeq`. May be embedded directly in the first `propose` of `view`. |
| **`view_advance`** | Leader → Replicas | `view`, `peer?` | Voluntary step-down signal from `leader(view)` (strictly verified `from === leader(view)`). When a single honest peer persists `timeout_view = view` after a transient partition and retries `timeout(view)` past `2 * viewTimeout`, the sticky leader helps it catch up and (outside active repair sessions) broadcasts `view_advance(view, peer)` + `timeout(view)` so the cluster rotates cleanly to `view + 1` and un-exiles the peer. All nodes record cluster-wide exponential backoff per `peer` (`8× viewTimeout` up to `60 s`, clearing symmetrically across all nodes on committed `SyncQC` participation after cooldown or time decay) so a persistently faulty host cannot thrash leadership across views. |
| **`heartbeat` / `heartbeat_ack`** | Leader ↔ Replicas | `view`, `commitSeq`, `commitQc` ↔ `view`, `commitSeq`, `applying` | Leader heartbeats propagate the latest `SyncQC` (enforcing `commitQc.view <= msg.view` and requiring `commitQc.view === msg.view` to advance `view`); replicas reply with `heartbeat_ack` so a sticky idle leader maintains liveness and accurate `node.replicas` once `>= Q - 1` acks arrive. Replicas do **not** reset `viewTimer` on `heartbeat` if `commitView < view`, if an entry in `view` is unresolved (`voted`, `lockedQc`, or `pendingPrepareQc` ahead of `commitSeq`, except while actively executing `Apply` or within bounded post-apply peer-skew grace — finite proportional grace even under `applyTimeout: null`), or if client/repair work is stalled (`hasStalledClientWork()`), preventing Byzantine silent-heartbeat freezes. |
| **`catchup_req`** | Lagging Replica → Peer | `cid`, `toSeq`, `maxEntries`, `maxBytes` | **Backward hash-chain catch-up** (using CSPRNG `cid`): after verifying a target `commitQc(targetSeq)` (from `heartbeat` or `propose`), requests pages backwards from `toSeq` (`SELECT ... FROM bft_log WHERE seq <= ? ORDER BY seq DESC LIMIT ?`). |
| **`catchup_res`** | Peer → Lagging Replica | `cid`, `entries`, `forgot` | Returns raw `bft_log` rows `(seq, entryView, prevHash, prevDigest, entry, entryHash)` with **zero per-row `SyncQC` signatures**. The requester immediately walks `entryHash` → `prevHash` backwards from its verified `commitQc(targetSeq)` down to `commitSeq + 1` (rejecting any Byzantine mismatch on arrival), streams each verified page straight into a `bft_catchup_stage` table in `DB1` (O(`rpcMaxBytes`) RAM regardless of gap size), atomically promotes the staged rows into `bft_log` via `INSERT ... SELECT` once linked to `commitSeq`, and replays `Apply` forward checking each step against `row(seq + 1).prevDigest` (and `commitQc.localDigest` at head). If pruned past `log.begin`, returns `forgot: true` over the signed wire frame (`>= b + 1 = 2Q - N` distinct peers required for `REPAIR_NO_REPL`). |

### Key Layer 1 Operational Invariants
- **Sticky leader & offline nodes during rotation:** Leadership is sticky during normal operation (`leader(view)` remains leader as long as it makes progress or receives `>= Q - 1` signed `heartbeat_ack`s while idle). During a view change, deterministic round-robin (`leader(view) = nodes[view % N]`) avoids split votes completely: if `leader(view)` is offline, live replicas time out of `view`, form `TimeoutQC(view)`, and step to `view + 1` until landing on the first online leader (bounded at most `c` skipped offline views; view-change rotation uses a strictly derived `viewChangeTimeout = floor(viewTimeout / 3)` — `500 ms` at default `1_500 ms` — and each node bounds pending timeout-vote memory strictly to O(`N`) by retaining at most one highest future-view timeout per peer).
- **Genesis `seq === 0n` & post-view-change no-op:** On cold boot (`view = 0`), `leader(0)` immediately proposes an empty genesis entry at `seq === 0n`; once `PrepareQC(0, 0n)` forms, every replica invokes `apply(db, null, 0n, 0n, 0)` so the application creates its deterministic SQLite tables before completing `SyncQC(0n)`. After any subsequent `NewView`, if `highQC` has an uncommitted locked `CMD`, the new leader re-proposes and finishes it first; otherwise it proposes a lightweight empty no-op so `commitView === view` advances immediately and `awaitLeader(true)` preserves v0.9 semantics.
- **Zero per-row `SyncQC`s in `bft_log` (why backward catch-up wins):** Across view changes, two honest replicas can legally commit the same `seq` with different valid `Q`-signer subsets in `SyncQC`. Keeping `bft_log` completely free of `SyncQC` blobs — storing only the single latest `locked_qc`, `commit_qc`, and `last_timeout_qc` in the singleton `bft_state` row — keeps logical `bft_log` rows 100% identical across honest nodes, avoids `~188 MiB` of QC bloat, eliminates all `rpcMax`/byte-threshold heuristics, and powers both normal catch-up and logical `DB1` repair reconstruction directly from `commitQc.entryHash`.

### Layer 2 RPCs — Execution Agreement & Client Forwarding (`MonsterEngine`)

| RPC `type` | Direction | Key Fields | Purpose & Verification Rule |
| :--- | :--- | :--- | :--- |
| **`sync_vote`** | Replica → Leader | `view`, `seq`, `entryHash`, `localDigest`, `sig` | Round 2 signed vote emitted by `MonsterEngine` after `Apply` stages its uncommitted `DB2` transaction (`DB2 COMMIT` executes once `SyncQC` commits; suppressed if `timeoutView >= view`). `localDigest` hashes `(entryView, seq, entryHash, patchsetHash, outcomesHash)` — independent of current `view` so a view change mid-`CMD` lets already-executed replicas re-sign `sync_vote` in `view + 1` **without re-running `apply()`** (and cleanly `ROLLBACK` `DB2` if superseded). |
| **`no_quorum`** | Leader → Replicas | `proof` | Delivers a cryptographically verifiable `NoQuorumProof` (matching `PrepareQC` + $N - Q + 1$ valid non-null conflicting `sync_vote`s against every candidate digest). Replicas verify signatures before halting (and durably writing `REPAIR_NO_QUORUM` when `conflicts >= b + 1`). |
| **`forward`** | Replica → Leader | `cid`, `view`, `items` | Forwards an `append` / `appendBatch` submitted to a non-leader replica to `leader(view)`, retrying every `retryMs` with bounded per-view leader deduplication keyed by `(from, cid)` (caching the reply so dropped `forward` or `forward_ack` frames recover without duplicate execution). Pending forwarded commands fail fast with `VIEW_DIFF` on leader change or `VIEW_CHANGE` entry, and suppress heartbeat timer resets until commit progress resumes. *(Clients experiencing `APPEND_TIMEOUT` should retry across `>= b + 1` distinct replicas rather than sticking solely to the leader or one replica, ensuring Bracha timeout amplification breaks any silent-heartbeat leader freeze. For end-to-end ingress integrity and freshness against a faulty leader, callers include an app input CRC / client signature plus a unique per-request nonce inside `apply()`.)* |
| **`forward_ack` / `forward_err`** | Leader → Replica | `cid`, `view`, `cmdSeq`, `results`, `syncQc` *(or `cid`, `view`, `error`)* | Returns the command outcome **together with `syncQc`** (including `prevHash`/`prevDigest`). The receiving replica enforces `cmdSeq > submittedCommitSeq`, rejects duplicate `cmdSeq` reuse across pending forwards, advances local commit via `syncQc`, verifies `syncQc` locally, and binds `forward_err` to the pending `(leader, view)` before resolving or rejecting the caller's `append()` promise! |

---

## 5. Public API: What Stays, What Changes, What Goes Away

### A. What Stays (Core MonsterFt Ergonomics)
- **Transport-agnostic networking (`send` + `localSend`):** `send(toPeer, frame)` (ordered, lossy allowed, `Buffer` frames) with built-in TCP helpers (`TcpCluster`, `tcpServer`, `tcpClient`), plus `localSend(toRole, frame)` (ordered, reliable, `toRole` in `'super' | 'node' | 'apply'`) with built-in Unix Domain Socket helpers (`UdxRouter`, `udxServer`, `udxClient`). Both `MonsterNode.onReceive(frame, from?)` and `MonsterApply.onReceive(frame, from)` work identically over UDS across child processes or over a 3-line in-process `Map` for concise single-process examples.
- **Command methods & semantics:**
  - `await node.append(buffer)` → `[cmdSeq, value]` (throws application error on item rejection).
  - `await node.appendBatch(buffers)` → `[cmdSeq, outcomes]` (`Promise.allSettled`-style outcomes, per-item savepoint rollback).
  - `await node.open()`, `await node.close()`, `node.stop()`, `await node.drainCmd()`, `await node.awaitLeader(commit?)`, `await node.awaitEvent(type, matches?)`.
  - `await node.prepareAutoRepair()`, `await node.repair(context)`.
- **Public events:** `change`, `commit`, `cmd`, `sync`, `warn`, `error`, `close`.
- **`apply()` callback contract:** Sync or async SQLite transaction callback returning deterministic plain values (primitives, `Buffer`/`Uint8Array`, `Date`, `Array`, plain `Object`s; `Map`/`Set`/`RegExp`/class instances rejected with `APPLY_ERROR`), `seq === 0n` schema setup convention (DDL only — `seq === 0n` runs without a SQLite Session and sets `localDigest = ZERO_HASH`, so seed DML rows should execute at `seq >= 1n`), SQLite Session Extension patchset rules (declared non-NULL `PRIMARY KEY`, `main` DB, deterministic SQL), running on homogeneous OS + runtime + SQLite versions across all nodes.
- **Retention, scrubbing, and repair options & defaults:** `keepTarget` (`400_000`), `keepTrigger` (`410_000`), `scrubPages` (`4_096`), `scrubIntervalCmd` (`0`), `scrubIntervalMs` (`4_000`), `repairPages` (`1_024`), `repairTimeout` (`3_600_000`), `beforeRepair`, `firstEver` / `FT_FIRST_EVER`.
- **`ErrorWithCode` & `ErrorCodes`:** Structured error codes preserved (with `TERM_DIFF` → `VIEW_DIFF`, `RAFT_ILLEGAL` → `BFT_ILLEGAL`, `HEARTBEAT_TIMEOUT` and `REPL_FORGOT` dropped, and `SIG_INVALID` / `QC_INVALID` added).

### B. What Changes
- **Two clean local actors (`MonsterNode` + `MonsterApply`, zero `Gate` / zero 3-Proc TMR):** Replaces wiring 5 objects (`Gate` + 3 `MonsterProc` + `MonsterApply`) with 2 transport-agnostic actors communicating directly via `localSend`:
  ```js
  const node = new MonsterNode(id, peers, secretKey, send, localSendNode, databasePath, opts)
  const applyProc = new MonsterApply(id, localSendApply, databasePath, apply, opts)
  ```
  - `MonsterNode` owns `DB1`, BFT consensus, cluster transport, `RepairTarget`, and exposes `append()`/`appendBatch()`/`appendWithProof()` directly to the user's app inside the `'node'` process (no separate `Gate` or `supervisor.append` proxy). Co-located `append()` inside `'node'` protects `DB1`/`DB2` state integrity but shares that single host's common-mode failure domain on client egress; callers requiring full `1e-11` end-to-end client-reply immunity against single-host egress faults must run clients off-host using `appendWithProof`/`appendBatchWithProof` + `verifySyncQc(..., items)`.
  - `MonsterApply` owns `DB2`, SQLite Session `apply()` execution, `DB2` scrubbing, and `RepairDb2` snapshot donation in an isolated child process so slow sync/async `apply()` calls (e.g., `10 s`) never block BFT timers/heartbeats (while `BftEngine` keeps a `PrepareQC`-locked `CMD` alive via heartbeats up to `applyTimeout`), and `MonsterNode` detects `APPLY_TIMEOUT` cleanly.
  - `peers`: `Record<string, Uint8Array>` (or `Map<string, Buffer>`) mapping each cluster node ID (`N >= 4`) to its 32-byte Ed25519 public key.
  - `secretKey`: this node's 64-byte `libsodium` Ed25519 secret key (plus exported `generateKeyPair()` helper).
  - `quorum` option defaults to `N - Math.floor((N - 1) / 3)` (`3` for `N=4`, `5` for `N=7`, `7` for `N=10`) and rejects any value where `2 * quorum - N < 2` (`b < 1`).
  - `node.isOpen`, `node.isStopped`, and `node.repairNeeded` mirror lifecycle state consistently with `MonsterApply` and `Supervisor`.
- **Consensus vocabulary on public state, events, and options:**
  - `node.term` / `node.commitTerm` → **`node.view` / `node.commitView`**
  - `node.state`: `'replica' | 'view_change' | 'leader'` (replacing `'follower' | 'candidate' | 'leader'`)
  - `node.followers` → **`node.replicas`** (active peers with recent signed heartbeats/votes)
  - `ChangeEvent`: `{ state, leader, view, seq, commitSeq, commitView, replicas }`
  - `SyncEvent`: adds **`syncQc`** (`{ view, seq, entryHash, localDigest, signatures, entryView?, prevHash?, prevDigest?, patchsetHash? }`). *(Because `bft_log` stores zero per-row `SyncQC`s, intermediate caught-up slots below the catch-up head emit `{ quorum: true, agree: [], syncQc: null }`, while the catch-up head and live commits include full `syncQc` and `agree`.)*
  - `opts.electionTimeout` → **`opts.viewTimeout`** (default `1_500` ms)
  - `apply(db, data, view, seq, index)`: receives immutable `entryView` (not `term`), and drops the Raft-specific `matchIndex` parameter.
- **Client cryptographic proof APIs (new):**
  - `await node.appendWithProof(buffer)` / `await node.appendBatchWithProof(buffers)` → `[cmdSeq, valueOrOutcomes, syncQc]`, plus standalone **`verifySyncQc(peers, quorum, cmdSeq, outcomes, syncQc, items)`** (for single-item `appendWithProof`, pass `outcomes = [{ status: 'fulfilled', value }]` and `items = [buffer]`; to prove application rejections off-host, use `appendBatchWithProof([buffer])` since `appendWithProof` throws `outcome.reason` without `syncQc`) so remote clients cryptographically bind both the submitted `items` payload and `outcomes` to `syncQc` off-host using only the cluster's $N$ public keys. *(BFT-verified reads use `appendWithProof` with a unique per-request client nonce — or app-level quorum reads across `>= b + 1` replicas; a dedicated read-only quorum RPC is out of v2.0 scope.)*
- **Database file layout:**
  - Single **`<base>1`** (`DB1`) + single **`<base>2`** (`DB2`) + `<base>.repair` / `<base>.installed` markers (replacing `1a` / `1b` / `1c` / `2`).
- **`Supervisor` (`'super'` role):** Supervises 2 child processes (`'node'` and `'apply'`) via `localSend` (UDS or custom transport) with bidirectional heartbeats (`heartbeatInterval` default `1_000 ms`, derived `heartbeatTimeout = heartbeatInterval * 3`, extended to `applyTimeout + heartbeatTimeout` — or unlimited when `applyTimeout: null` — for `'apply'` while `sup_busy: true`; unless explicitly overridden via `opts.applyTimeout`, `Supervisor` automatically adopts `'node'`'s `applyTimeout` reported in `sup_hello`) so both sides detect stalls and fail closed with `SUPERVISOR_ERROR`. On repairable faults, `Supervisor` kills both children, spawns `'node'` only, sends `sup_repair` over `localSend`, and restarts the pair cleanly with `firstEver: false` once repair completes.

### C. What Goes Away
- `Gate`, `MonsterProc`, `ProcRole`, and 3-Proc `procA`/`procB`/`procC` roles.
- Local 3-Proc split-checksum verification, local 2-of-3 `DB1` reconciliation, `LOCAL_DISAGREE`, `LOCAL_TIMEOUT`, and 3-Proc `Hello`/`Open`/`Ready` startup handshakes.
- 4-physical-core CPU pinning and 3-distinct-binary-inode deployment requirements.

---

## 6. JS Implementation Organization (`src2/` and `test2/`)

The JavaScript implementation lives cleanly alongside v0.9 in `src2/` and `test2/` (with npm scripts `test2` and `test2nix` using `./nix/run.sh`) so we can iterate and review it thoroughly before touching `rust/`.

### Layered Protocol Engine Hierarchy

Just like `src/` (`RaftEngine` → `MonsterEngine` → `RepairEngine`), the protocol engine is strictly synchronous inside a single-threaded deterministic `Executor` + `DB1` SQLite transaction, built in **three clean inheritance/composition layers**:

```
Layer 1 (Base):      BftEngine      (src2/bft.js)
                       • Views, deterministic leader(view), Propose, PrepareVote/PrepareQC
                       • CommitVote/CommitQC, Timeout/TimeoutQC/NewView, Heartbeat, Catchup
                       • Hash-chained DB1 log + persistent bft_state safety invariants
                       • Hook: onPrepared(seq, entryView, entryHash, entry, prepareQc)
                           ▲
Layer 2 (Execution): MonsterEngine  (src2/monster.js)
                       • Single-in-flight CMD lifecycle (CMD → Apply → SyncVote → SyncQC)
                       • Overrides onPrepared() to dispatch Apply and bind localDigest into SyncQC
                       • Unforgeable NoQuorumProof, client forwarding + SyncQC verification
                       • Log retention (keepTarget / keepTrigger) & drainCmd()
                           ▲
Layer 3 (Repair):    RepairEngine   (src2/repair/repair-engine.js)
                       • Background DB2 scrub scheduling (scrubPages / scrubIntervalMs / scrubIntervalCmd)
                       • RepairBegin committed through BftEngine/MonsterEngine
                       • >= b+1 (2Q-N) signed RepairReport voting for DB2 (RepairManifestQC)
                       • Donor snapshot pinning, page serving, self-verifiable repair_nominee chaining
```

### Directory & File Layout

```text
src2/
  index.js              # Public exports (MonsterNode, MonsterApply, Supervisor, TcpCluster, UdxRouter, udx*, crypto helpers, ErrorCodes)
  index.d.ts            # Public TypeScript definitions
  crypto.js             # libsodium-wrappers Ed25519 sign/verify, XXH3-128 hash, clusterId, signed RPC frames, QC verification
  error.js              # ErrorCodes, ErrorWithCode, corruption classifiers
  util.js               # Quorum math (defaultQuorum, validateQuorum, byzantineTolerance, crashTolerance) & deterministic leaderOf(nodes, view)
  wire.js               # MessagePack encode/decode, bounded depth & frame size
  executor.js           # Deterministic timer & task queue (enables deterministic simulation testing)
  log.js                # Hash-chained SQLite bft_log (seq, entry_view, prev_hash, prev_digest, entry, entry_hash) — zero per-row QCs
  storage.js            # Single DB1 (bft_log, bft_state w/ generation + locked_qc + commit_qc, monsterft_meta) + DB2 (monsterft_generation, monsterft_meta_apply); generation fencing -> GENERATION_DIFF
  bft.js                # Layer 1: BftEngine (log replication, locking, view change, catch-up)
  monster.js            # Layer 2: MonsterEngine extends BftEngine (CMD/Apply/SyncQC, retention, drain, forward)
  apply.js              # Public MonsterApply (DB2 owner, SQLite Session patchsets, scrub, RepairDb2, localSend IPC + 'super' heartbeats)
  dbpage.js             # Canonical sqlite_dbpage normalization for DB2 (generation/freelist/header) & scrubbing
  node.js               # Public MonsterNode wrapper (DB1 owner, tick clock, send + localSend ingress, RepairEngine + RepairTarget + supervise())
  supervisor.js         # 2-child ('node' + 'apply') process supervisor with bidirectional 'super' heartbeats & localSend repair orchestration
  wal/
    checkpoint.js       # Background PASSIVE WAL checkpointer
    worker.js           # Worker-thread SQLite WAL checkpoint runner
  net/
    stream.js           # Framed stream (reused)
    transport.js        # Base transport (reused)
    tcp.js              # tcpServer / tcpClient (reused)
    tcpcluster.js       # TcpCluster (reused)
    udx.js              # udxServer / udxClient Unix Domain Socket helpers (ported from v1)
    udxrouter.js        # UdxRouter local UDS router for Supervisor ('node' + 'apply')
  repair/
    repair-engine.js    # Layer 3: RepairEngine extends MonsterEngine (deduplicated RepairManifestQC)
    scrub-db1.js        # Local non-consensus DB1 scrubber (cycle-coupled to DB2 scrub options)
    repair-db1.js       # Pinned read-only logical DB1 bft_log snapshot reader
    repair-db2.js       # Pinned read-only physical DB2 snapshot & group-inventory reader
    repair-pages.js     # RepairImage, RepairWriter, repair marker, logical DB1 rebuild + DB2 finalizeRepair
    repair-target.js    # Offline target admission, RepairManifestQC verification, logical DB1 + DB2 install
    utilr.js            # Repair & scrub option validation / schemas

test2/
  crypto.js             # libsodium Ed25519, clusterId domain separation, signed RPC frames, QC forgery rejection
  log.js                # SQLite bft_log hash-chain, bft_state persistence, requireExisting guard
  bft.js                # Layer 1 standalone: Propose/PrepareQC/CommitQC, hash chain, catch-up
  bft-viewchange.js     # Layer 1: TimeoutQC, NewView, lock/unlock liveness, leader rotation
  bft-byzantine.js      # Layer 1: Byzantine leader equivocation, double-vote, fake QC, N=4/7/10 matrix
  monster.js            # Layer 2: CMD -> Apply -> SyncQC, NoQuorumProof, view change mid-CMD (once-only apply!)
  client-proof.js       # Layer 2: forward_ack SyncQC verification, verifySyncQc, appendBatch savepoints
  public.js             # Public exports, MonsterNode lifecycle, ErrorCodes, options validation
  retention.js          # Layer 2: DB1 pruning, drainCmd
  scrub.js              # Layer 3: DB2 scrub cadence, corruption detection -> REPAIR_OUTSIDE
  repair-pages.js       # Layer 3: canonical DB1/DB2 digests, partial/full install, finalizeRepair
  repair-engine.js      # Layer 3: online repair lifecycle, blank-disk recovery, nominee chaining
  repair-byzantine.js   # Layer 3: Byzantine leader attempting poisoned DB1 or DB2 donation (rejected by >= f+1 QC)
  sim.js                # Deterministic simulation: partitions, drops, crashes, Byzantine host fault injection
  cluster.js            # End-to-end TCP cluster (N=4, N=7) + Supervisor restart/repair tests
  supervisor.js         # 2-child Supervisor + UdxRouter lifecycle, bidirectional heartbeat, stall & repair tests
  fixtures/             # Child-process fixtures (sup-node.js, sup-apply.js) for Supervisor integration tests
```

---

## 7. Repair Protocol & Repair RPC Types (Layer 3)

Building directly on Layers 1 and 2, online repair removes v0.9's last single-leader trust boundary (**single-leader `DB1` donation**) while handling the crucial structural difference between `DB1` and `DB2`:
- **`DB2` IS physically identical across honest survivors** (executes strictly sequential `Apply` transactions staged on `PrepareQC` and committed **only after `SyncQC`**, cleanly rolling back aborted proposals, and pauses at `RepairBegin` before pinning) → repaired via **`>= b + 1` (`2Q - N`)-certified physical page-group diffs** (`repair_read_db2`).
- **`DB1` is NOT guaranteed physically identical across honest survivors** (aborted view-change proposals can leave different SQLite freelist/overflow page layouts, and catch-up/`prune()` batching can produce different B-tree splits across valid peers), **but its logical `bft_log` rows are already a self-verifying `XXH3-128` hash chain anchored by `Q`-signed `boundarySyncQc`** → continuously verified locally by each node's non-consensus `Db1Scrubber` (paced to 1 full `bft_log` + `bft_state` QC sweep per `DB2` scrub cycle via the existing `scrubPages`/`scrubIntervalMs`/`scrubIntervalCmd` options, with zero consensus traffic) and repaired via **logical hash-chained `bft_log` reconstruction** (`repair_read_db1_log`) into a clean, unfragmented `DB1` file!

### How Quorum-Verified Repair Works Under BFT
1. **Committed Boundary (`RepairBegin` via `PrepareQC` → `SyncQC`):**
   - The offline target discovers the current `view` leader via `repair_discover` (requiring cryptographically verified `commitQc`/`timeoutQc` — unverified candidates are ignored) and sends signed `repair_request`. If a faulty sticky leader stalls/rejects `repair_request` (`RPC_TIMEOUT`, `REPAIR_BUSY`, `REPAIR_FAILED`, `NOT_LEADER`, malformed ack) or drops/corrupts `repair_status` (`QC_INVALID` / `RPC_ILLEGAL` / `REPAIR_FAILED` — rotating to a fresh `attempt` UUID on `REPAIR_FAILED` so retired attempts never deadlock; resetting sticky error flags once a clean `pending: true` arrives so transient drops never collapse scaled inventory grace), the target escalates its signed `repair_request` to all replicas (tracking stall timers per view and probing peers in parallel), which forward `repair_forward` to `leader(view)` and apply per-target exponential backoff (`8× viewTimeout` up to `60 s`, cleared on completed repair) before suppressing heartbeat timer resets (`hasStalledClientWork()`) past `viewTimeout` (scaling the `pending: true` inventory-skew grace window with `DB2` size while skipping lagging replicas) so the cluster rotates cleanly to `view + 1` without letting a faulty target thrash honest leaders.
   - The leader drains any in-flight `CMD` and commits an internal `Entry::RepairBegin { session, repairPages, requestSig }` (embedding the target's signed `repair_request` so replicas verify target authorization and `repairPages` match before voting) through the normal 2-round `PrepareQC` → `SyncQC` path.
   - Right after committing `RepairBegin` at `boundary = (seq, hash, syncQc, receipt, scrubMeta)` (while `applyBlocked()` prevents `DB2` from executing `boundary.seq + 1`), every online survivor synchronously pins read-only snapshots of its `DB1` (logical `bft_log` reader; live `DB1` `prune()` continues unobstructed) and `DB2` (physical `sqlite_dbpage` reader, guarded by a local `repairTimeout` timer; pinned donor snapshots hold back SQLite WAL truncation while a repair session is active, so operators should size disk headroom for write load × repair duration), then unblocks normal writes immediately.
2. **Signed `RepairReport` & Deduplicated `RepairManifestQC` (`>= b + 1 = 2Q - N` Threshold):**
   - Each online survivor computes canonical `DB2` format + `db2GroupHashes` (`1,024`-page groups) on its pinned `DB2` snapshot and signs **`RepairReport { session, receipt, scrubMeta, db2Info, db2GroupHashes, sig }`** with its Ed25519 key (zero `db1Digest` / zero `db1GroupHashes`, and `scrubMeta` excludes local-restart-dependent `pageCount`, which is derived canonically from `db2Info.pageCount` in `finalizeRepair`).
   - **Why `>= b + 1` (`2Q - N`) agreeing signatures suffices and is always reachable:**
     - Under UpRight's liveness bound (1 target repairing and up to `c - 1` other faulty hosts, where `c = N - Q`), at least `N - c = Q = c + b + 1 >= b + 1` honest survivors remain online.
     - Conversely, $\le b = 2Q - N - 1$ Byzantine hosts can **never** produce `b + 1` agreeing signatures (even on higher-safety asymmetric quorums like `N = 5, Q = 4` where `b = 2, b + 1 = 3 > c + 1 = 2`).
     - Therefore, any `(receipt, scrubMeta, db2Info)` and per-group `db2GroupHash[g]` backed by **`>= b + 1` valid distinct signed `RepairReport`s** is **100% authentic**.
   - **Deduplicated `RepairManifestQC` wire encoding:** Instead of repeating `db2GroupHashes` `R` times inside `repair_status`, the leader sends **one** `sharedHashes` buffer plus a compact `signers: Array<{ from, sig, diffs }>` list — including all zero-diff agreeing signers first and omitting unnecessary full-diff dissenters once `>= b + 1` covers every group (so a single full-diff dissenter never bloats `repair_status`). `RepairTarget` reconstructs each signer's exact preimage locally and verifies all `>= b + 1` Ed25519 signatures and `boundarySyncQc.view === session.view`.
   - **Single-RPC `64 MiB` (`FT_MAX_FRAME_BYTES`) size ceiling:** With `16 B` (`XXH3-128`) per group and default `repairPages = 1,024` (`4 MiB / group` at `4 KiB` SQLite pages, i.e. `400 KiB` per `100 GiB` `DB2`), deduplicating `RepairManifestQC` keeps `repair_status` at **`~402 KiB` for `100 GiB` `DB2`** even on `N = 10` (vs `1.6–3.6 MiB` naive) and raises the 1-RPC `DB2` ceiling to **`< 16.0 TiB`** (`~15.999 TiB` after framing overhead, matching SQLite's `4 KiB`-page ceiling) independent of `N`. Logical `DB1` reconstruction uses **0 bytes** of this hash budget and has no 1-RPC size limit. At startup `MonsterNode.open()` enforces `repairPages * (pageSize + 64) + 4_096 <= FT_MAX_FRAME_BYTES - 64` (so e.g. `64 KiB` SQLite pages require `repairPages <= 512` or a larger `FT_MAX_FRAME_BYTES`, avoiding mid-repair `FRAME_CORRUPT` failures).
   - **View-bound simplicity (matching v0.9):** Online repair sessions remain bound to `session.view` through donor fetching (once all donor fetches complete, `finalizeRepair` continues across view changes). If a view change aborts an in-flight partial `DB2` write (`journal_mode=OFF` for zero double-write amplification), the target retries automatically in the new view (falling back to full rebuild if local `DB2` was partially overwritten).
   - **Single-nominee chaining (`repair_nominee`):** After `repair_installed` confirms the target finished installing and releases snapshots, the leader notifies **at most one** dissenting survivor (preferring a non-leader dissenter first, and only when `>= Q` **currently live** survivors remain in `this.replicas` + `this.id` so fencing one nominee preserves cluster quorum; triggering any `advanceView` before a self-fencing leader halts) via a self-verifiable **`repair_nominee`** RPC carrying `{ session, boundarySyncQc, manifestQc }`. The recipient checks it against its own local `RepairReport` and self-fences (`REPAIR_OUTSIDE`) only if its own `DB2` actually diverged (eliminating any unauthenticated leader kill-switch while preventing simultaneous multi-dissenter quorum loss).
3. **Target Self-Verification & Direct Donor Fetching (`RepairTarget`):**
   - `repair_status` (using `bulkTimeout = rpcTimeout * 20` alongside exponential backoff capped at `bulkTimeout` on `repair_report` retries) delivers `boundary`, `boundarySyncQc`, and the deduplicated `manifestQc`.
   - `RepairTarget` **independently verifies `boundarySyncQc` (`Q` sigs) and `manifestQc` (`>= b + 1` sigs on every `DB2` group)** before writing a single byte!
   - **Logical `DB1` reconstruction (`repair_read_db1_log`, multi-peer, O(`rpcMaxBytes`) RAM):** Target pulls `bft_log` rows backwards from `boundary.seq` directly from survivors (verifying every row's `XXH3-128` hash chain backwards from `boundarySyncQc.entryHash` on arrival, streaming each verified batch straight into a fresh `DB1` SQLite file via `openDb1LogWriter`, rotating across peers on any stall or tampering, and requiring `>= b + 1 = 2Q - N` peers to confirm early `done: true` before stopping above `seq = 0`). Both bulk transfer RPCs (`repair_read_db1_log` and `repair_read_db2`) also use `bulkTimeout = rpcTimeout * 20` (`9_000 ms` at default `viewTimeout = 1_500 ms`, capped by remaining repair deadline).
   - **Direct Target → Agreeing Donor `DB2` fetching (`repair_read_db2`, multi-peer):** Target computes its local `DB2` inventory (if readable), diffs against `sharedHashes`, and fetches **only differing groups** directly from agreeing donors in `groupDonors[g]` (striping across donors, verifying `XXH3-128` immediately, and failing over on mismatch/stall).
   - `finalizeRepair` (which continues uninterrupted through any coincidental `VIEW_DIFF` once all donor fetches have completed, since `boundarySyncQc` and `RepairManifestQC` remain permanently valid) validates the full logical `DB1` chain, claims a fresh `monsterft_generation` and verifies every `DB2` group hash + boundary receipt on disk, validates any `preservedState` from an old `DB1` via `PRAGMA quick_check` + `bft_state.row_hash` + range/QC checks (never falling through an interrupted `.repair` marker to half-written `DB1`, discarding `preservedState` unconditionally on `REPAIR_CORRUPT`, and **never** trusting unauthenticated `timeout_view` or `voted_*` from any faulted disk; `MonsterNode` with `firstEver: false` fails closed with `REPAIR_CORRUPT` on 0-byte or uninitialized `DB1`/`DB2` files), atomically builds a fresh `DB1` with verified `bft_log`, certified `monsterft_meta` (`scrub_page_count = db2.pageCount`, with fresh `row_hash`), and safe `bft_state` (`current_view = max(preservedView, boundarySyncQc.view)`, always enforcing **`timeout_view = view`** and clearing `voted_*` so a repaired node can never equivocate in `view` even when `view > boundarySyncQc.view`, `commit_qc = boundarySyncQc`, preserving verified justifying `last_timeout_qc` only when `justifyTimeoutQc.view + 1 === view`, and preserving our own cryptographically verified `timeout_vote` for `view` on non-corrupt repair so reopening into `VIEW_CHANGE(view)` re-sends the exact same vote instead of re-signing `TimeoutVote(view, null)`), atomically writes `<base>.installed` before removing `<base>.repair` (so a crash before `open()` still delivers `repair_installed`), notifies the leader (`repair_installed`, always setting `blankDisk: true` to request voluntary view advance), and rejoins normally. For every verified completed repair session in `view`, the leader broadcasts `repair_release({ session, advanceView: v })` and honest peers perform a voluntary `v -> v + 1` view advance so the repaired node immediately rejoins `v + 1` as a full voting `REPLICA` without stalling on `timeout_view = v`. *(Post-repair `TimeoutVote(v, null)` safety: `RepairBegin` committed at `(v, S)` strictly after the target stopped, which guarantees no `TimeoutQC(v)` existed before `RepairBegin` prepared—otherwise `>= Q - b` honest nodes would already have `timeout_view >= v` and refuse to prepare `RepairBegin`—and any pre-death `PrepareQC` at `seq < S` is already committed by `boundarySyncQc(v, S)`, so signing `TimeoutVote(v, null)` on reopen after blank-disk/corrupt repair cannot hide any uncommitted lock; survivors also suppress false-positive `equivocation` `warn`s on `TimeoutVote(v, null)` when the previously cached `highQc.seq <= commitSeq`.)*

### Repair RPC Types

| RPC `type` | Direction | Key Fields | Purpose |
| :--- | :--- | :--- | :--- |
| **`repair_discover`** | Target → Peers | `cid` | Queries peers for their current `(view, leader)` + signed `commitQc`/`timeoutQc` hint so the target locates the real leader without trusting a single Byzantine peer. |
| **`repair_request` / `repair_forward`** | Target → Leader / Peers → Leader | `cid`, `view`, `attempt`, `repairPages`, `sig`, `escalate?` | Signed admission request into a repair session (inner `sig` embedded in `RepairBegin` so all replicas verify authorization); replicas forward escalated requests via `repair_forward` and suppress heartbeat resets if a faulty sticky leader stalls repair. |
| **`repair_report` / `repair_report_ack`** | Survivor ↔ Leader | `cid`, `session`, `report: { from, receipt, scrubMeta, db2Info, db2GroupHashes, sig }` ↔ `cid`, `session`, `stale` | Signed survivor `DB2` inventory + boundary metadata at the committed `RepairBegin` boundary, acknowledged with `cid`-bound `repair_report_ack` (over signed raw frames). |
| **`repair_status`** | Target ↔ Leader | `cid`, `view`, `attempt` → `pending \| { session, boundary, boundarySyncQc, manifestQc }` | Readiness poll; once `>= b + 1` signed reports agree, returns `boundarySyncQc` and deduplicated `manifestQc` (`sharedHashes` + compact `signers`). |
| **`repair_nominee`** | Leader → Dissenting Survivors | `session`, `boundarySyncQc`, `manifestQc` | Self-verifiable divergence notice sent after `repair_installed` to any survivor whose signed `RepairReport` disagreed with the `>= b + 1` `manifestQc`; recipient verifies both QCs against its own local report before self-fencing (`REPAIR_OUTSIDE`). |
| **`repair_read_db1_log`** | Target → Survivor | `cid`, `session`, `toSeq`, `maxEntries`, `maxBytes` | Direct transfer of logical hash-chained `bft_log` rows backwards from `boundary.seq` (verified row-by-row against `boundarySyncQc.entryHash`; immune to physical `DB1` page drift; multi-peer failover). |
| **`repair_read_db2`** | Target → Agreeing Donor | `cid`, `session`, `group` | Direct donor transfer of canonical `DB2` pages for one differing group (target verifies `sharedHashes[group]` immediately and fails over to another agreeing donor on bad bytes/stall; stripes across donors). |
| **`repair_installed`** | Target → Leader | `cid`, `session`, `blankDisk?` | Notifies the leader that `finalizeRepair` succeeded and the target is rejoining; leader broadcasts `repair_release` (with `advanceView` when `blankDisk: true`) to release survivor snapshots and trigger any post-blank-disk view bump, then notifies dissenters. |
| **`repair_release` / `repair_cancel`** | Leader ↔ Survivors / Target | `cid`, `session`, `advanceView?` | Releases pinned `DB1`/`DB2` WAL snapshots cleanly on completion, timeout, cancellation, or view change (and triggers voluntary `advanceView -> advanceView + 1` rotation after blank-disk repair). |

---

## 8. Phased Implementation Plan (`src2/` First, Rust Second)

1. **Phase 1 — Foundations & Crypto (`src2/crypto.js`, `wire.js`, `error.js`, `executor.js`, `log.js`, `storage.js`):**
   - Integrate `libsodium-wrappers` Ed25519 + native `XXH3-128` (`xxhash-addon`), canonical domain-separated signing, `QC` validation, pure hash-chained `bft_log` (with `prev_hash` + `prev_digest`, zero per-row QCs), and single-owner `DB1`/`DB2` schemas + `test2/crypto.js`.
2. **Phase 2 — Layer 1 `BftEngine` (`src2/bft.js` + `test2/bft*.js`):**
   - Implement 2-round `Propose` / `PrepareVote` / `PrepareQC` / `CommitVote` / `CommitQC`, sticky leader + deterministic round-robin `Timeout` / `TimeoutQC` / `NewView`, genesis `seq === 0n` + post-view-change no-op, `Heartbeat`, and backward hash-chain `Catchup`.
   - Verify with unit tests + Byzantine fault-injection tests (equivocation, double-vote, stale locks, forged QCs, offline leader rotation) across `N = 4, 7, 10`.
3. **Phase 3 — Layer 2 `MonsterEngine` & `Apply` (`src2/monster.js`, `apply.js`, `node.js` + `test2/monster.js`, `client-proof.js`, `retention.js`):**
   - Hook `onPrepared()` → `Apply` (including `seq === 0n` schema setup) → `SyncVote` → `SyncQC`, `NoQuorumProof`, view-change mid-`CMD` once-only execution, `append`/`appendBatch`/`appendWithProof`/`verifySyncQc`, forwarding, retention, and `drainCmd()`.
4. **Phase 4 — Layer 3 `RepairEngine` & Scrubbing (`src2/dbpage.js`, `src2/repair/*`, `src2/supervisor.js` + `test2/scrub.js`, `repair-*.js`):**
   - Port `DB2` scrubbing and canonical page readers (`DB1` + `DB2`), implement `>= b + 1` (`2Q - N`) signed `RepairReport` / `RepairManifestQC` voting + direct target → agreeing donor `repair_read_db1_log`/`repair_read_db2` fetching + self-verifiable `repair_nominee` chaining, and test Byzantine leader/donor attempts to poison `DB1` or `DB2`.
5. **Phase 5 — Deterministic Simulation, TCP Cluster & Review (`test2/sim.js`, `test2/cluster.js`):**
   - Run deterministic simulation testing (partitions, drops, crashes, Byzantine host flips) and end-to-end TCP + `Supervisor` tests (`N = 4` and `N = 7`).
   - **Review checkpoint:** Gather feedback on `src2/` protocol, ergonomics, and tests before beginning the 1-to-1 Rust port (`rust/` with `libsodium-rs` + `xxhash-rust` + Linux `POSIX_FADV_DONTNEED` on scrub & `finalize_repair`) and updating `MODEL.md`.
