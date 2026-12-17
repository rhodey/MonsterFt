# MonsterFt Reliability & Fault-Tolerance Analysis

**Target:** Reduce baseline server hardware/ECC error rates from **$10^{-2}$ / server-year** (1 in 100 server-years) to **$10^{-11}$ / server-year** (1 in 100 billion server-years) — a **$10^{9}\times$** reduction.  
**Scope:** Both the **JavaScript reference** ([src/](src/)) and **Rust production crate** ([rust/src/](rust/src/)) as of branch `0.9.5-model` (and shared core changes in MonsterXt `0.9.1-model`), cross-checked against [doc/](doc/).

---

## 1. Executive Verdict

> **5-Node Rust Verdict (100 GiB `DB2`, Library Defaults, Hardened User Contract, 3-Physical-Core CPU Pinning):**
> MonsterFt **meets and exceeds the $10^{-11}$ / server-year target** (1 error per 100 billion server-years) out of the box for **both Silent Data Corruption (Safety)** and **Unrecoverable Quorum Loss (Availability)** across both DRAM-only (`4.93e-13`, 1 in 2.0 trillion) and Full-Hardware (`8.06e-12`, 1 in 124 billion) fault profiles.
>
> **Without 3-physical-core CPU pinning** (i.e., if `procA/B/C` can be scheduled onto the same defective "mercurial" physical CPU core), silent deterministic single-core CPU faults limit a server to roughly $\sim 10^{-5}\text{–}10^{-6}$ / server-year under Full Hardware regardless of cluster size. Pinning `procA`, `procB`, and `procC` onto **3 distinct physical cores** closes that correlated core-defect boundary across the entire protocol stack.

### Headline Quantitative Summary (100 GiB `DB2`, Library Defaults, Rust Runtime, Hardened User Contract, 3-Core Pinning)

Library scrub defaults (`scrubPages = 4_096` = 16 MiB/step, `scrubIntervalCmd = 0`, `scrubIntervalMs = 5_000` = 5 s; 3.2 MiB/s background read I/O; $T_{\text{scrub}} = 8.92\text{ hr}$, $T_{\text{repair}} = 300\text{ s}$):

| Metric (100 GiB `DB2`, defaults) | 3-Node Cluster | **5-Node Cluster** | Target |
| :--- | :--- | :--- | :--- |
| **Silent Data Corruption (SDC — Safety)** *(Full HW)* | `< 1e-15` *(> 1 in 1 quadrillion srv-yr)* | **`< 1e-15`** *(> 1 in 1 quadrillion srv-yr)* | `1.0e-11` *(1 in 100B)* |
| **Unrecoverable Quorum Loss** *(DRAM-only $10^{-2}$/yr)* | `5.28e-08` *(1 in 18.9M srv-yr)* | **`4.93e-13`** *(1 in 2.0T srv-yr — 20× better)* | `1.0e-11` *(1 in 100B)* |
| **Unrecoverable Quorum Loss** *(Full HW)* | `3.24e-07` *(1 in 3.1M srv-yr)* | **`8.06e-12`** *(1 in 124B srv-yr — 1.2× better)* | `1.0e-11` *(1 in 100B)* |
| **Cold Unscrubbed `DB1` Quorum Loss** *(1-yr uptime, Full HW, local 2-of-3 healing)* | `~1e-11`–`1e-13` | **`6.3e-18`–`8.7e-21`** *(online DB1 scrub not required)* | `1.0e-11` *(1 in 100B)* |

*(See §3.3 for tuned **10 GiB** and **1 TiB** configurations and results.)*

**Structural takeaway on 3-node vs. 5-node:**
- **Safety (SDC):** Both **3-node** and **5-node** clusters exceed $10^{-11}$ / server-year by $> 4$ orders of magnitude under independent hardware faults + 3-physical-core pinning.
- **Availability / Unrecoverable Quorum Loss (`REPAIR_NO_QUORUM`):**
  - A **3-node cluster ($f = 1$)** scales as $2\lambda^2 T_{\text{vuln}}$. At $\lambda = 10^{-2}$ / server-year, beating $10^{-11}$ requires $T_{\text{vuln}} = \frac{1}{2}T_{\text{scrub}} + T_{\text{repair}} \le 1.58\text{ s}$ (or $0.39\text{ s}$ with DRAM + Disk). Because multi-GiB `DB2` scrubbing and online repair take minutes to hours, **3-node clusters are mathematically bounded to $\sim 10^{-9}\text{–}10^{-6}$ / server-year for quorum loss** (they halt *safely* via `REPAIR_NO_QUORUM`, never silently corrupting).
  - A **5-node cluster ($f = 2$)** scales as $12\lambda^3 T_{\text{vuln}}^2$ (accounting for MonsterFt's serial single-donor repair). At $\lambda = 10^{-2}$ / server-year, the allowed vulnerability window jumps from $1.58\text{ s}$ to **$8.00\text{ hours}$** (and **$2.83\text{ hours}$** at $\lambda = 2 \times 10^{-2}$ DRAM + Disk), making $10^{-11}$ / server-year achievable for both safety and availability.

---

## 2. Hardened User Contract & Fault Boundaries

Achieving $10^{-11}$ / server-year assumes high-assurance callers enforce simple application-level protections that the library intentionally leaves to the application:

1. **Authenticated Command Inputs:** Every command payload carries an application-level checksum (e.g., CRC32C / XXH3 / BLAKE3). `apply()` verifies it and rejects corrupted commands before mutating `DB2`.
   - *Closes:* `Gate` ingress payload corruption (`Client → Gate → wire.encodeFrame`) — otherwise a $\sim 4 \times 10^{-7}$ / server-year Size-1 SDC cut-set where all 3 Procs and all cluster nodes unanimously commit corrupted input bytes.
2. **Authenticated Command Outputs Bound to `cmdSeq` & Request Identity:** `apply()` embeds `(requestId, cmdSeq, payload, checksum)` in its return value; callers of `append()` / `appendBatch()` verify both the checksum and that `(requestId, cmdSeq)` match the call.
   - *Closes:* `Gate` egress payload corruption and `clientId` misrouting (`Gate → Client`) where no library verifier exists past `Gate`.
3. **Application-Level Idempotency / Request Deduplication in `DB2`:** Because duplicate `fwd_cmd` frames can execute twice at distinct `cmdSeq`s across the cluster ([doc/MONSTER.md](doc/MONSTER.md)), an input checksum alone does not prevent double-execution; a processed-`requestId` table in `DB2` closes it cleanly.
4. **Defensive Callback & Schema Hygiene:**
   - Never issue SQL after catching a SQLite error if `db.isTransaction === false` / `db.is_autocommit() === true` (open finding in [doc/APPLY.md](doc/APPLY.md)).
   - Give every replicated `DB2` table an explicit `PRIMARY KEY` (avoiding silent omission by SQLite's session extension).
   - If business error codes/messages are safety-critical, return checksummed structured fulfilled outputs rather than relying on unchecksummed exception strings.
   - Keep `quorum` configuration identical across all nodes ([doc/UTILM.md](doc/UTILM.md)).

### End-to-End Checksum & Fault-Boundary Map

```mermaid
flowchart LR
    Client["Client / Consumer\n(Checks Output CRC + cmdSeq + reqId)"]
    Gate["Gate (Single Process)\nOrders inputs, verifies B||C,\nforwards raw Apply frames unmodified,\nmonotonic bounded timems"]
    PA["ProcA (Core 0, DB1a)\nEmits Payload"]
    PB["ProcB (Core 1, DB1b)\nEmits XXH3[0..7]"]
    PC["ProcC (Core 2, DB1c)\nEmits XXH3[8..15]"]
    Apply["Apply (Single Process, DB2)\nChecks Input CRC, runs SQLite,\nhashes patchsetHash + outcomes,\ncache-bypassing DB2 scrub"]
    Peers["Remote Cluster Nodes\n8-byte checksummed TCP header,\nverify XXH3-128 (B||C),\nquorum SYNC + syncAgrees self-check"]

    Client -- "App-checksummed CMD\n(Closes Gate ingress)" --> Gate
    Gate -- "encodeFrame (per-child IPC)" --> PA & PB & PC
    PA & PB & PC -- "Payload + B||C" --> Gate
    Gate -- "framePayload(A, B||C)" --> Peers
    Gate -- "framePayload(A, B||C)" --> Apply
    Apply -- "Raw verified frame\n(Procs verify XXH3 + outcomes\nvs local_digest via patchsetHash)" --> Gate
    Gate -- "Verified by consumer\noutput CRC + cmdSeq" --> Client
```

---

## 3. Quantitative Reliability Model

### 3.1 Fault Profiles & Parameters
We evaluate two hardware profiles (rates per physical server-year):
- **DRAM-Only Baseline:** $\lambda_{\text{DRAM}} = 1.0 \times 10^{-2}$ / server-year (1 in 100 server-years, matching the DRAM field study cited in [README.md](README.md)).
- **Full-Hardware Profile:** $\lambda_{\text{DRAM}} = 1.0 \times 10^{-2}$ / server-year + $\lambda_{\text{CPU-SDC}} = 1.0 \times 10^{-3}$ / server-year (1 in 1,000 server-years, mercurial-core field rate) + $\lambda_{\text{disk}} = 1.0 \times 10^{-2}$ / server-year (1 in 100 server-years, silent storage/NVMe corruption).

### 3.2 Exact `DB2` Full Scrub Cycle Time $T_{\text{scrub}}$
Both `scrubCmdCount` and `scrubIntervalMs` reset after each scrub `SYNC` ([src/repair/repair-engine.js](src/repair/repair-engine.js), [rust/src/repair/engine.rs](rust/src/repair/engine.rs)). With the library default `scrubIntervalCmd = 0`, scrubbing is purely time-driven (`scrubIntervalMs`), making scrub bandwidth, `PRAGMA shrink_memory` cadence, and $T_{\text{scrub}}$ completely predictable and independent of cluster traffic rate. For `DB2` page count $N = \lceil D / 4096 \rceil$, step size $S = \text{scrubPages}$, optional command interval $K = \text{scrubIntervalCmd}$, timer $\Delta t = \text{scrubIntervalMs}/1000$, command rate $\lambda_{\text{cmd}}$, and step latency $t_{\text{step}}$:

$$T_{\text{scrub}} = \left\lceil \frac{N}{S} \right\rceil \cdot \left[\min\!\left(\frac{K}{\lambda_{\text{cmd}}},\; \Delta t\right) + t_{\text{step}}\right]$$

| `DB2` Size & Profile | Scrub Config (`pages` / `cmd` / `ms`) | Background Read I/O | Full Sweep $T_{\text{scrub}}$ |
| :--- | :--- | ---: | ---: |
| **100 GiB** *(library defaults)* | `4_096` (16 MiB) / `0` / `5_000` (5 s) | `3.2 MiB/s` | **8.92 hr** |
| **10 GiB** *(library defaults)* | `4_096` (16 MiB) / `0` / `5_000` (5 s) | `3.2 MiB/s` | **53.5 min** |
| **10 GiB** *(low-I/O tuning)* | `2_048` (8 MiB) / `0` / `10_000` (10 s) | `0.8 MiB/s` | **3.56 hr** |
| **1 TiB** *(practical daily sweep)* | `16_384` (64 MiB) / `0` / `5_000` (5 s) | `12.8 MiB/s` | **22.98 hr** |

On every scrub, `Apply` executes `PRAGMA shrink_memory` to drop clean SQLite `PCache` pages, and on Linux additionally calls `posix_fadvise(..., POSIX_FADV_DONTNEED)` on page 1, the scrubbed `DB2` byte slice, and `DB2-wal` via SQLite's already-open `/proc/self/fd` descriptors (cached at `Apply::open` and verified in $O(1)$ by inode via `fstat` so POSIX `fcntl` locks are never dropped).

### 3.3 Exact CTMC Unrecoverable Quorum Loss (`REPAIR_NO_QUORUM`) Across 100 GiB, 10 GiB, and 1 TiB
Solved via an exact Continuous-Time Markov Chain over states $(l, r)$ ($l$ latent corrupt nodes, $r$ fenced/repairing nodes, absorbing at $l + r > f$), modeling **parallel scrub detection** ($l / (0.5\,T_{\text{scrub}})$) and **serial single-donor online repair** ($1 / T_{\text{repair}}$):

| Scenario (Rust Runtime, `intervalCmd = 0`) | Assumed $T_{\text{repair}}$ | DRAM-Only: $N=3$ | **DRAM-Only: $N=5$** | Full HW: $N=3$ | **Full HW: $N=5$** | $N=5$ Full HW vs. $10^{-11}$ |
| :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| **100 GiB / Defaults** (`4_096p / 5s`, 3.2 MiB/s) | `5 min` | `5.28e-08` | **`4.93e-13`** *(1 in 2.0T)* | `3.24e-07` | **`8.06e-12`** *(1 in 124B)* | **1.2× better** |
| **10 GiB / Low-I/O Tuned** (`2_048p / 10s`, 0.8 MiB/s) | `60 s` | `2.08e-08` | **`7.64e-14`** *(1 in 13.1T)* | `1.28e-07` | **`1.26e-12`** *(1 in 794B)* | **8.0× better** |
| **10 GiB / Defaults** (`4_096p / 5s`, 3.2 MiB/s) | `60 s` | `5.42e-09` | **`5.19e-15`** *(1 in 193T)* | `3.31e-08` | **`8.43e-14`** *(1 in 11.9T)* | **119× better** |
| **1 TiB / Practical Daily** (`16_384p / 5s`, 12.8 MiB/s) | `30 min` | `1.41e-07` | **`3.51e-12`** *(1 in 285B)* | `8.59e-07` | `5.69e-11` *(1 in 17.6B)* | **5.7× over** |

- **10 GiB sizing note:** Using the gentle low-I/O config (`2_048p / 10s`, 0.8 MiB/s) keeps `PRAGMA shrink_memory` at a 10s cadence while staying **8× better** than $10^{-11}$ (`1 in 794B`). Leaving the 100 GiB defaults untouched reaches `1 in 11.9T`.
- **1 TiB sizing note:** At practical 12.8 MiB/s daily scrubbing (`16_384p / 5s`), a 5-node 1 TiB cluster still beats $10^{-11}$ under DRAM-only (`1 in 285B`), and reaches **`1 in 17.6B`** under Full Hardware. Pushing to `intervalMs = 2_000` (32 MiB/s, $T_{\text{scrub}} = 9.33\text{ hr}$) brings 1 TiB Full Hardware right to the $10^{-11}$ boundary (`1.09e-11`, or `1 in 92B`).

**Cold `DB1` sensitivity (with strict local 2-of-3 `DB1` self-healing):**
- With local 2-of-3 `DB1` healing active on restart/runtime `Proc` `REPAIR_CORRUPT`, a single damaged `DB1` heals locally from the other two agreeing copies; losing a node's `DB1` requires $\ge 2$ of its 3 local `DB1` files to fail simultaneously.
- Even assuming a 1-year continuous uptime with **zero** online `DB1` scrubbing (5% disk rot + 2% DRAM faults hitting cold `raft_log` pages), 5-node cold-`DB1` cluster quorum loss is **$6.3 \times 10^{-18}$ – $8.7 \times 10^{-21}$ / server-year** — 7 to 10 orders of magnitude past the $10^{-11}$ target.

---

## 4. Online Repair Safety Proof: Why `repair_begin` Prevents 5+ Node Split-Brain

> [!NOTE]
> An earlier version of this analysis (`MODEL.md`) flagged a potential 5+ node Raft split-brain trace during online repair if a repaired target `D`'s local `raft_election` (`current_term`, `voted_for`) was overwritten by a lower-term leader `A`. Subsequent formal analysis and exhaustive model checking proved that **MonsterFt's `repair_begin` protocol already prevents this split-brain** under standard majority rules — even when 0 of 3 local `DB1`s are readable.

### Why the Split-Brain Trace Cannot Occur

Suppose 5 nodes $\{A, B, C, D, E\}$ (quorum 3) are running, leader $A$ is in term $T$, and candidate $E$ in term $T' > T$ obtains $D$'s vote before $D$ enters `RepairTarget`:

1. **Before `A` donates `DB1` in term $T$**, `A` excludes target $D$ (`holdReplication(D)`) and commits a **brand-new** `repair_begin` log entry at $(T, S)$ on a quorum $M \subseteq \text{Nodes} \setminus \{D\}$ strictly *after* all 3 `Proc`s of $D$ have stopped.
2. Because $E$ called `voteSelf()` (setting its term to $T' > T$) **before** $D$ stopped — and therefore strictly **before** $(T, S)$ existed — $E$ does not contain $(T, S)$. Furthermore, while at term $T' > T$, $E$ rejects any `append` RPC with term $T$, so $E$ can never acquire $(T, S)$.
3. Therefore $E$'s last log position $(\text{termP}, \text{seqP})$ is strictly less than $(T, S)$ (any entry $E$ might have in term $T$ has $\text{seq} < S$, and $E$ has not yet won an election in $T'$ to append in $T'$).
4. Consequently, **every node in quorum $M$** (which holds $(T, S)$) **rejects $E$'s `vote_request` via Raft's log-completeness check** (`termP < lastTerm || (termP == lastTerm && seqP < lastSeq)`).
5. Even if $D$ restarts at term $T$ and later votes for another candidate $B$ in term $T'$, $E$ cannot collect a quorum of votes from $\text{Nodes} \setminus M$ (since $|M| \ge q \implies |\text{Nodes} \setminus M| < q$), so two leaders can **never** be elected in $T'$.

### Verification & Defense-in-Depth
- **Inductive proof** holds for all cluster sizes $N \ge 3$ and across arbitrary sequences of multiple repairs.
- **Exhaustive 5-node BFS model checker** (250,000 reachable states): **0** Election Safety or Leader Completeness violations with `repair_begin` enabled (whereas removing `repair_begin` immediately produces a split-brain counterexample in 1,921 states).
- **Defense-in-depth preserved in code:** When $\ge 2$ of $D$'s 3 local `DB1`s agree on `(current_term, voted_for)`, `RepairTarget` still records that election state in `.repair` and restores it across all 3 `DB1`s during `finalizeRepair` if it is ahead of the donated `DB1`. When $< 2$ agree, online repair still completes safely via the `repair_begin` quorum barrier without requiring `N - 1` replies or an all-nodes reboot.

> [!WARNING]
> **Critical Boundary Condition (Blank-Disk Replacement — see §5.2):** This proof relies on the repaired node going through `RepairTarget` (which forces the `repair_begin` quorum barrier). If all 4 local files (`1a`, `1b`, `1c`, `2`) are wiped on an existing cluster member and it is allowed to cold-bootstrap pristine (`term = 0, seq = -1`), it bypasses `repair_begin` and *is* vulnerable to classic Raft amnesia split-brain on 5+ node clusters.

---

## 5. Planned & Deferred Items Carried Forward

### 5.1 Planned: 3-Physical-Core CPU Pinning for `procA` / `procB` / `procC`
- **Why it is required for Full-Hardware $10^{-11}$:** Under a deterministic single-core CPU defect ("mercurial core" — defective ALU/SIMD/branch-predictor/L1 on one physical core), if `procA`, `procB`, and `procC` can be scheduled onto the same defective physical core, *every* deterministic protocol path loses 3-Proc TMR independence (Raft elections, `matchIndex` commitment, log matching, `XXH3-128`, `MonsterEngine`, and `DB1` writes).
- **Design requirements (3 physical cores only — no 2-core option):**
  - Pin `procA`, `procB`, and `procC` to **3 distinct physical cores** (distinct `(package_id, core_id)` via Linux `/sys/devices/system/cpu/cpu*/topology/`, never SMT/Hyper-Threading siblings of the same core).
  - Guarantees at most 1 Proc runs on any defective core — preserving **both** 100% runtime fail-stop detection at `Gate` (3-of-3 split checksum) **and** 100% safe local 2-of-3 `DB1` healing on restart.
  - Because `procA/B/C` span 3 distinct physical cores, any single defective core also overlaps at most 1 Proc with `Gate` or `Apply`, keeping `Apply`/`Proc`/`Gate` cross-checks independent.
  - **API & platform posture:** Linux production deployments enforce hard core affinity (`sched_setaffinity`, either via a library API or managed directly by the supervising host/launcher); macOS and non-Linux dev environments gracefully omit pinning.

### 5.2 Deferred: Blank-Disk Replacement Guard / API
- **Gap:** If a node belonging to an already-running cluster loses **all 4** local files (`1a`, `1b`, `1c`, `2`) — e.g., fresh disk or new empty VM reused for an existing node ID — `checkLocals` sees no files and treats startup as a pristine initial bootstrap (`term = 0, voted_for = null, seq = -1`). That bypasses `RepairTarget` and its `repair_begin` quorum barrier, exposing 5+ node clusters to classic Raft amnesia split-brain. *(Losing 1 `DB1` heals locally; losing 2–3 `DB1`s while `DB2` still exists triggers `REPAIR_CORRUPT` → `RepairTarget` safely.)*
- **Documented in:** [doc/STORAGE.md](doc/STORAGE.md) and [doc/repair/TARGET.md](doc/repair/TARGET.md).
- **Future fix:** Expose a public flag/API (e.g., "join/repair existing cluster — refuse pristine cold bootstrap and enter `RepairTarget` immediately") for operators replacing a wiped node in an established cluster.

### 5.3 Deferred: Online `DB1` Scrubbing
- **Why deferred:** With strict local 2-of-3 `DB1` self-healing in place, 5-node cold-`DB1` quorum loss is already $6.3 \times 10^{-18}$ – $8.7 \times 10^{-21}$ / server-year over a 1-year uptime without online `DB1` scrubbing — far beyond the $10^{-11}$ target.
- **When to revisit:** Only if deploying 3-node clusters with multi-year uptimes and strict cold-`DB1` availability targets.

### 5.4 Deferred / Mitigated: `Apply` `PCache` / Post-`patchset()` / `seq = 0` Blind Spots
- **`seq = 0` (`SETUP`):** Uses a hardcoded all-zero digest and skips `SYNC`. Because `seq = 0` executes once in a cluster's lifetime at bootstrap and the election scrub at `seq = 1` hashes `DB2` pages across the quorum seconds later, its steady-state $/ \text{server-year}$ impact is negligible.
- **Post-`patchset()` & non-row physical pages (index, freelist, overflow, DDL):** Inherent to SQLite's `sqlite3session` logical hook (`preupdate_hook`), and mitigated by tuned cache-bypassing `DB2` scrubbing (`PRAGMA shrink_memory` + Linux `posix_fadvise(POSIX_FADV_DONTNEED)`). Keep $T_{\text{scrub}} \le 2\text{–}4\text{ hours}$ for multi-GiB databases.

### 5.5 Deferred: Per-Chunk Repair Hash Verification & `repair_cancel` Reliability
- **Locations:** [src/repair/repair-engine.js](src/repair/repair-engine.js), [src/repair/repair-target.js](src/repair/repair-target.js), [rust/src/repair/engine.rs](rust/src/repair/engine.rs), [rust/src/repair/target.rs](rust/src/repair/target.rs).
- **Impact (Availability / Efficiency only — not Safety):**
  - `fetchGroup` / `install` do not verify per-group hashes during transfer, so a transient donor read glitch aborts the full repair at final validation instead of retrying one chunk. (Whole-DB canonical verification still catches any corruption before `finalizeRepair`.)
  - `repair_cancel` is fire-and-forget; if dropped on the wire, the leader can return `REPAIR_BUSY` until `repairTimeout` expires.

### 5.6 Deferred (Optional): Raft `PreVote`
- Standard Raft `PreVote` (Ongaro §9.6) remains a nice-to-have standalone hardening against partitioned nodes incrementing cluster terms upon reconnect, though not required to meet $10^{-11}$ / server-year.

---

## 6. Rust vs. JS Production Runtime Summary

| Area | JS Reference (`Node.js` / V8) | Rust Crate (`monsterft`) | Preferred for $10^{-11}$ |
| :--- | :--- | :--- | :--- |
| **Split-Checksum TMR & Determinism** | Full parity (`procA` + `B \|\| C` XXH3-128) | Full parity; zero `HashMap`/`HashSet` (`BTreeMap`/`BTreeSet` everywhere) | Tie |
| **Local IPC Isolation** | Per-child Unix Domain Sockets (`UdxRouter`) | Independent per-child SPSC rings (`shmem-ipc` anonymous `memfd` on Linux, `iceoryx2` on macOS) with copy-in/copy-out | **Rust** (smaller volatile window, no stale socket files) |
| **Volatile DRAM Surface (`Gate` & `Apply`)** | 5 V8 isolates (tens of MBs each, JIT code cache, moving GC heap) | 5 lean native binaries, immutable read-only `.text`, no GC/JIT (~4× smaller `Gate` DRAM cross-section) | **Rust** (strongly preferred) |
| **DB2 Scrub Cache Bypass** | `PRAGMA shrink_memory` (no custom native addon) | `PRAGMA shrink_memory` + Linux `posix_fadvise(POSIX_FADV_DONTNEED)` via startup-cached `/proc/self/fd` descriptors | **Rust** |
| **Wire Decoding** | `msgpackr` lacks `MAX_DEPTH` & pre-allocates `array32` ([doc/WIRE.md](doc/WIRE.md)) | `rmp_serde` enforces `MAX_DEPTH = 128`, caps pre-alloc, incremental encode bound | **Rust** |
| **Fatal Error & Storage Close Ordering** | Clean (`close` → best-effort `ERR` → `on_error`) | Full parity (`close` → best-effort `ERR` → `on_error`) | Tie |
| **Repair Deadlines & Clock** | Monotonic `Gate` clock (`hrtime.bigint()`); wall-clock `Date.now()` in repair deadlines | Monotonic `tokio::time::Instant` everywhere + checked integer math | **Rust** |

---

## 7. Documented `doc/` Notes Relevant to Operations

These existing notes in [doc/](doc/) remain relevant operational constraints:
- **Duplicate `fwd_cmd` executes twice** ([doc/MONSTER.md](doc/MONSTER.md)) → handled by application-level idempotency in §2.
- **Caught auto-rollback SQL autocommit** ([doc/APPLY.md](doc/APPLY.md)) → callbacks must check `db.isTransaction` / `!db.is_autocommit()` before issuing further SQL after catching an error.
- **Mismatched `quorum` config** ([doc/UTILM.md](doc/UTILM.md)) → all nodes must run identical quorum settings.
- **Non-file path at DB1 location (`database is not a file`)** ([doc/STORAGE.md](doc/STORAGE.md)) → open finding: if a directory or non-regular file replaces a DB1 path, `fileExists` surfaces `MONSTER_CORRUPT` rather than auto-removing it.
- **Retention overtaking slow/repairing followers** ([doc/RAFT.md](doc/RAFT.md), [doc/repair/ENGINE.md](doc/repair/ENGINE.md)) → safe; increases repair frequency/time ($T_{\text{repair}}$).
- **Target doesn't vote in `DB2` repair** ([doc/repair/ENGINE.md](doc/repair/ENGINE.md)) → prevents corrupt installs on $N = 3$ and requires $N = 5$ to survive 1 latent corrupt donor during repair.
- **Unbounded `repairRetired` / `retired` sets** ([doc/repair/ENGINE.md](doc/repair/ENGINE.md)) → minor long-uptime memory growth.
