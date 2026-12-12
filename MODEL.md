# MonsterFt Reliability & Fault-Tolerance Analysis

**Target:** Reduce baseline server ECC/hardware error rates from **$10^{-2}$ / server-year** (1 in 100) to **$10^{-11}$ / server-year** (1 in 100 billion) — a **$10^{9}\times$** reduction.  
**Scope:** Both the **JavaScript reference** ([src/](file:///Users/mike/dev/nitro/monsterft/src)) and **Rust production crate** ([rust/src/](file:///Users/mike/dev/nitro/monsterft/rust/src)), cross-checked against all review notes in [doc/](file:///Users/mike/dev/nitro/monsterft/doc).  
**Reproducible Model:** [reliability_model.py](file:///Users/mike/.gemini/antigravity/brain/ec7a8f60-83a2-455c-91d0-fc953241d247/scratch/reliability_model.py).

---

## 1. Executive Verdict: How Close Is MonsterFt to $10^{-11}$ / Server-Year?

> [!IMPORTANT]
> **Architectural verdict:** MonsterFt's core design — 5-process split-checksum TMR (`procA` payload, `procB`/`procC` complementary XXH3-128 halves), commit-before-release `DB1`, cluster `SYNC` agreement over `DB2` outcomes, `sqlite_dbpage` scrubbing, and online repair — **is structurally capable of exceeding the $10^{-11}$ / server-year target** on a **5-node cluster** (under the hardened user contract).
>
> **Current AS-IS verdict:** Today, MonsterFt is **~3 to 5 orders of magnitude away** ($10^{-6}$ to $10^{-8}$ / server-year) because of a small set of **concrete, fixable single-fault cut-sets and protocol gaps** present in both JS and Rust — most critically a **5-node online-repair Raft split-brain bug**, a **permanent follower WAL-pin leak**, **unverified `apply_result` decoding in Gate**, a **permanent `timems` clock-freeze**, **unscrubbed cold `DB1`**, and **broken local 2-of-3 `DB1` healing**.

### Headline Quantitative Summary (Rust Production Runtime, Hardened User Contract)

| Metric (events / server-year) | 3-Node AS-IS | 5-Node AS-IS | 3-Node Hardened | **5-Node Hardened** | Target |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **Silent Data Corruption (SDC — Safety)** *(Full HW)* | `1.5e-08` | **`2.1e-06`** *(repair split-brain)* | `< 1e-15` *(quorum: `7.7e-22`)* | **`< 1e-15`** *(quorum: `2.9e-30`)* | **`1.0e-11`** |
| **Unrecoverable Quorum Loss** *(10 GiB idle, DRAM-only $10^{-2}$/yr)* | `1.2e-07` | `2.7e-12` *(DB2 only)* | `1.2e-07` | **`2.7e-12`** *(3.7× better)* | **`1.0e-11`** |
| **Unrecoverable Quorum Loss** *(10 GiB idle, Full HW, defaults)* | `7.6e-07` | `4.4e-11` *(DB2 only)* | `7.6e-07` | `4.4e-11` *(4.4× over)* | **`1.0e-11`** |
| **Unrecoverable Quorum Loss** *(10 GiB idle, Full HW, tuned scrub)* | `3.3e-08` | `8.5e-14` *(DB2 only)* | `3.3e-08` | **`8.5e-14`** *(118× better)* | **`1.0e-11`** |
| **Unrecoverable Quorum Loss** *(100 GiB idle, Full HW, tuned scrub)* | `3.2e-07` | `8.1e-12` *(DB2 only)* | `3.2e-07` | **`8.1e-12`** *(1.2× better)* | **`1.0e-11`** |
| **Cold Unscrubbed `DB1` Quorum Loss** *(1-yr uptime, Full HW)* | `4.4e-06` | `1.4e-08` | `5.2e-10` *(1h DB1 scrub)* | **`1.9e-16`** *(1h DB1 scrub)* | **`1.0e-11`** |
| **Permanent Silent Node Wedge** (`gate.timems` bit-flip) | `1.5e-07` | `1.5e-07` | `0` *(eliminated)* | **`0`** *(eliminated)* | **`1.0e-11`** |

**Key structural takeaway on 3-node vs. 5-node:**
* **For Safety (SDC):** Both **3-node** and **5-node** clusters can beat $10^{-11}$ / server-year by $> 4$ orders of magnitude once Size-1 cut-sets are closed (independent hardware assumption).
* **For Availability / Unrecoverable Quorum Loss (`REPAIR_NO_QUORUM`):**
  * A **3-node cluster ($f=1$)** scales as $2 \lambda^2 T_{\text{vuln}}$. At $\lambda = 10^{-2}$ / server-year, beating $10^{-11}$ requires $T_{\text{vuln}} = \frac{1}{2}T_{\text{scrub}} + T_{\text{repair}} \le \mathbf{1.58\text{ seconds}}$ (or $\mathbf{0.39\text{ seconds}}$ with DRAM + Disk). Because online repair and multi-GB DB2 scrubbing take minutes to hours, **3-node clusters are mathematically bounded to $\sim 10^{-9}\text{–}10^{-6}$ / server-year for quorum loss** (they fail *safely* via `REPAIR_NO_QUORUM`, not silently).
  * A **5-node cluster ($f=2$)** scales as $12 \lambda^3 T_{\text{vuln}}^2$ (accounting for MonsterFt's **serial single-donor** repair). At $\lambda = 10^{-2}$ / server-year, the allowed vulnerability window jumps from **1.58 seconds to 8.00 hours** (and **2.83 hours** at $\lambda = 2 \times 10^{-2}$ DRAM + Disk) — making $10^{-11}$ / server-year achievable for **both** SDC and unrecoverable quorum loss!

---

## 2. Assumed Hardened User Contract & Trust Boundaries

The analysis explicitly incorporates your assumption that high-assurance users enforce simple application-level protections that the library intentionally leaves out:

1. **Authenticated Command Inputs:** Every command payload carries an application-level checksum (e.g., CRC32C/XXH3/BLAKE3); `apply()` verifies it and rejects corrupted commands before touching `DB2`.
   * *Eliminates:* `Gate` ingress payload corruption (`Client → Gate → wire.encodeFrame`) — otherwise a $\sim 4 \times 10^{-7}$ / server-year Size-1 SDC cut-set where all 3 Procs and all cluster nodes unanimously commit corrupted bytes.
2. **Authenticated Command Outputs Bound to `cmdSeq` & Request Identity:** `apply()` embeds `(requestId, cmdSeq, payload, checksum)` into its return value; consumers of `append()`/`appendBatch()` verify both the checksum and that `(requestId, cmdSeq)` match the call.
   * *Eliminates:* `Apply` post-`digestCmd` and `Gate` egress payload corruption (`_clientResult`, `apply_result` decode/re-encode for fulfilled results) and `clientId` misrouting inside `Gate`.
3. **Application-Level Idempotency / Request Deduplication in `DB2`:** Because `[Documented]` duplicate `fwd_cmd` frames execute twice at different `cmdSeq`s across the entire cluster ([MONSTER.md](file:///Users/mike/dev/nitro/monsterft/doc/MONSTER.md#L250-L257)), an input checksum alone cannot stop double-execution; a processed-`requestId` table in `DB2` closes it cleanly.
4. **Defensive Error & Transaction Hygiene:** Never issue SQL after catching a SQLite error if `db.isTransaction === false` / `db.is_autocommit() === true` (`[Documented]` Open finding in [APPLY.md](file:///Users/mike/dev/nitro/monsterft/doc/APPLY.md#L63-L71)); give every replicated table an explicit `PRIMARY KEY` (avoiding `sqlite3session` silent omission); and if rejected error messages/codes are safety-critical, encode/checksum business errors as structured fulfilled outputs rather than raw thrown exceptions.

### End-to-End Checksum & Fault-Boundary Map

```mermaid
flowchart LR
    Client["Client / Consumer\n(Checks Output CRC + cmdSeq + reqId)"]
    Gate["Gate (Single Process)\nOrders inputs, verifies B||C,\nnever synthesizes outgoing CRC"]
    PA["ProcA (DB1a)\nEmits Payload"]
    PB["ProcB (DB1b)\nEmits XXH3[0..7]"]
    PC["ProcC (DB1c)\nEmits XXH3[8..15]"]
    Apply["Apply (Single Process, DB2)\nChecks Input CRC, runs SQLite,\nhashes patchset+outcomes"]
    Peers["Remote Cluster Nodes\nVerify XXH3-128 (B||C)\nQuorum SYNC on digestCmd"]

    Client -- "App-checksummed CMD\n(Gap if Gate corrupts\nwithout app CRC)" --> Gate
    Gate -- "encodeFrame (per-child IPC)" --> PA & PB & PC
    PA & PB & PC -- "Payload + B||C" --> Gate
    Gate -- "framePayload(A, B||C)" --> Peers
    Gate -- "framePayload(A, B||C)" --> Apply
    Apply -- "GAP: Gate decodes & re-encodes\napply_result; outcomes not\nchecked vs local_digest" --> Gate
    Gate -- "GAP: to==='gate' has no\nverifier past Gate\n(Closed by consumer CRC)" --> Client
```

---

## 3. Quantitative Reliability Model Details

### 3.1 Fault Profiles & Parameters
We evaluate two hardware profiles (per physical server-year):
* **DRAM-Only Baseline:** $\lambda_{\text{DRAM}} = 1.0 \times 10^{-2}$ / server-year (matching the Google DRAM field study cited in [README.md](file:///Users/mike/dev/nitro/monsterft/README.md#L191-L195)).
* **Full-Hardware Profile:** $\lambda_{\text{DRAM}} = 1.0 \times 10^{-2}$ + $\lambda_{\text{CPU-SDC}} = 1.0 \times 10^{-3}$ (Google/Meta mercurial-core field rates, with 10% deterministic same-core host correlation $\beta_{\text{host}}$) + $\lambda_{\text{disk}} = 1.0 \times 10^{-2}$ (silent storage/NVMe corruption).

### 3.2 Exact `DB2` Full Scrub Cycle Time $T_{\text{scrub}}$
From [repair-engine.js](file:///Users/mike/dev/nitro/monsterft/src/repair/repair-engine.js#L77-L130) (and matching Rust `repair/engine.rs`), both `scrubCmdCount` and the `scrubIntervalMs` timer reset after each scrub `SYNC`. For DB page count $N = \lceil D / 4096 \rceil$, step size $S = \text{scrubPages}$, command interval $K = \text{scrubIntervalCmd}$, timer $\Delta t = \text{scrubIntervalMs}/1000$, user command rate $\lambda_{\text{cmd}}$, and step latency $t_{\text{step}}$:

$$T_{\text{scrub}} = \left\lceil \frac{N}{S} \right\rceil \cdot \left[\min\!\left(\frac{K}{\lambda_{\text{cmd}}},\; \Delta t\right) + t_{\text{step}}\right]$$

| DB2 Size | Default Idle ($\le 3.3\text{ cmd/s}$, `1024p / 30s`) | Default Busy (`100 cmd/s`) | Tuned Fast Idle (`4096p / 5s`) |
| :--- | ---: | ---: | ---: |
| **100 MiB** | 13.0 min | 26.5 s | 35.1 s |
| **1 GiB** | 2.13 hr | 4.4 min | 5.4 min |
| **10 GiB** | 21.35 hr | 43.5 min | 53.5 min |
| **100 GiB** | **8.89 days** | 7.25 hr | 8.92 hr |

### 3.3 Exact CTMC Unrecoverable Quorum Loss (`REPAIR_NO_QUORUM`)
Solved via exact Continuous-Time Markov Chain over states `(l, r)` (`l` = latent corrupt nodes, `r` = fenced/repairing nodes, absorbing at `l + r > f`), explicitly modeling **parallel scrub detection** ($l / (0.5\,T_{\text{scrub}})$) and MonsterFt's **serial single-donor online repair** ($1 / T_{\text{repair}}$, because `this.donor` is singular in [repair-engine.js](file:///Users/mike/dev/nitro/monsterft/src/repair/repair-engine.js#L458-L459)):

| Scenario (Rust Runtime) | DRAM-Only: $N=3$ | **DRAM-Only: $N=5$** | Full HW: $N=3$ | **Full HW: $N=5$** | $N=5$ Full HW vs $10^{-11}$ |
| :--- | ---: | ---: | ---: | ---: | :--- |
| **100 MiB / Idle** *(defaults, 15s repair)* | `1.32e-09` | `3.06e-16` | `8.05e-09` | **`5.00e-15`** | 2,000× better |
| **1 GiB / Idle** *(defaults, 30s repair)* | `1.25e-08` | `2.74e-14` | `7.65e-08` | **`4.50e-13`** | 22× better |
| **10 GiB / Idle** *(defaults, 60s repair)* | `1.23e-07` | `2.69e-12` | `7.59e-07` | `4.43e-11` | **4.4× over** |
| **10 GiB / Busy 100 cmd/s** *(defaults)* | `4.46e-09` | `3.52e-15` | `2.72e-08` | **`5.70e-14`** | 176× better |
| **100 GiB / Idle** *(defaults, 300s repair)* | `1.23e-06` | `2.68e-10` | `7.57e-06` | `4.42e-09` | **442× over** |
| **100 GiB / Busy 100 cmd/s** *(defaults)* | `4.32e-08` | `3.30e-13` | `2.65e-07` | **`5.39e-12`** | 1.9× better |
| **10 GiB / Tuned** (`4096p / 5s`, idle) | `5.42e-09` | `5.20e-15` | `3.31e-08` | **`8.45e-14`** | 118× better |
| **100 GiB / Tuned** (`4096p / 5s`, idle) | `5.29e-08` | `4.93e-13` | `3.24e-07` | **`8.07e-12`** | 1.2× better |

**Cold `DB1` sensitivity (because `DB1` is never scrubbed online):**
* Assuming just 5% of disk rot + 2% of DRAM faults hit cold `raft_log` pages (default `keepTarget = 100,000`) over a 1-year uptime without restart:
  * **AS-IS (no online DB1 scrub):** $N=3 \to 4.39 \times 10^{-6}$ / server-yr; $N=5 \to \mathbf{1.38 \times 10^{-8}}$ / server-yr (Full HW) or $3.23 \times 10^{-10}$ (DRAM-only).
  * **With 1-hour online DB1 scrub:** $N=5$ drops to **$1.93 \times 10^{-16}$** / server-yr!

---

## 4. Newly Discovered Fault Cut-Sets & Reliability Gaps (`[New]`)

All items below were verified in source code and cross-checked against [doc/](file:///Users/mike/dev/nitro/monsterft/doc) to ensure they are **not** already listed as accepted/deferred/open findings.

### Tier 1 — Critical Safety & Availability Blockers (Both JS & Rust)

#### 1. `[New — CRITICAL SAFETY]` Online Repair Rolls Back `current_term` / `voted_for` → Raft Split-Brain in 5+ Node Clusters
* **Locations:** JS [repair-target.js](file:///Users/mike/dev/nitro/monsterft/src/repair/repair-target.js#L34), [L152-L175](file:///Users/mike/dev/nitro/monsterft/src/repair/repair-target.js#L152-L175); Rust [target.rs](file:///Users/mike/dev/nitro/monsterft/rust/src/repair/target.rs#L125), [L317-L349](file:///Users/mike/dev/nitro/monsterft/rust/src/repair/target.rs#L317-L349).
* **Mechanism:** `RepairTarget` initializes `observedTerm = -1`, never reads `raft_election.current_term` from its local DB1s, and `admit()` skips `repair_discover` replies where `leader === null` (candidates in higher terms) without advancing `observedTerm`.
* **Exact Split-Brain Trace (5 nodes `{A,B,C,D,E}`, quorum 3):**
  1. `{A,B,C}` are in term $T$ (`A` is leader). `E` starts an election in term $T+1$ and obtains `D`'s vote (`D` persists `term=T+1, votedFor=E`; `E` now holds 2 votes `{E, D}`).
  2. `D` faults (`REPAIR_OUTSIDE`/`REPAIR_CORRUPT`) and starts `RepairTarget` (`observedTerm = -1`).
  3. On `repair_discover`, `E` replies `{leader: null, term: T+1}` (ignored!), while `{A,B,C}` reply `{leader: A, term: T}`.
  4. `{A,B,C}` (quorum 3) commit `repair_begin` in term $T$ and donate `A`'s DB1 `(term=T, votedFor=A)` to `D`, **overwriting and erasing `D`'s term $T+1$ vote**.
  5. `D` restarts at term $T$. `E` collects a 3rd vote from `C` (`{E, D_prior, C}` → **`E` elected leader in $T+1$**), while `B` runs in term $T+1$ and collects `{B, A, D_repaired}` → **`B` also elected leader in $T+1$**.
* **Model impact:** Dominates 5-node AS-IS SDC at $\sim 10^{-6}$ / server-yr (5 orders of magnitude above $10^{-11}$).
* **Fix:** (a) Update `observedTerm` from **all** `repair_discover` replies regardless of `leader === null`; (b) read `max(current_term)` across any readable local DB1s before repair and refuse any donation with `donor_term < max(local_term, observedTerm)`; (c) if all 3 local DB1s are unreadable/wiped, require the cluster to advance to a fresh term (or fence/rejoin via term bump) so the repaired node can never re-vote in a term it may have previously voted in.

#### 2. `[New — CRITICAL AVAILABILITY]` Permanent Follower WAL-Checkpoint Pin Leak
* **Locations:** JS [repair-engine.js](file:///Users/mike/dev/nitro/monsterft/src/repair/repair-engine.js#L196-L209), [L499-L530](file:///Users/mike/dev/nitro/monsterft/src/repair/repair-engine.js#L499-L530); Rust [engine.rs](file:///Users/mike/dev/nitro/monsterft/rust/src/repair/engine.rs).
* **Mechanism:** The leader stops retrying `repair_release` to followers after `MAX_RELEASE_ATTEMPTS = 8` or `2 × electionTimeout` (3 seconds). Followers have **no local deadline timer** on `this.localRepair`. If a follower is transiently unreachable for >3 seconds when repair completes and the leader's term continues, its pinned `DB1` (`1a/1b/1c`) and `DB2` read transactions remain open indefinitely — permanently blocking SQLite WAL checkpointing until the disk fills (`SQLITE_FULL`).
* **Related waste:** Followers also pin all three `DB1` files on `repair_begin` ([repair-engine.js](file:///Users/mike/dev/nitro/monsterft/src/repair/repair-engine.js#L201)) even though only the leader ever donates `DB1`.
* **Fix:** Arm a local follower expiration timer (`repairTimeout`) on `localRepair`, stop pinning follower `DB1`s, and consider piggybacking the active/last retired repair session on heartbeats.

#### 3. `[New — HIGH SDC / SEU]` `Gate` Decodes & Re-Encodes `apply_result`, and `Procs` Never Verify `outcomes` Against `local_digest`
* **Locations:** JS [gate.js](file:///Users/mike/dev/nitro/monsterft/src/gate.js#L440-L463), [L503](file:///Users/mike/dev/nitro/monsterft/src/gate.js#L503), [L583](file:///Users/mike/dev/nitro/monsterft/src/gate.js#L583), [monster.js](file:///Users/mike/dev/nitro/monsterft/src/monster.js#L380-L422), [repair-engine.js](file:///Users/mike/dev/nitro/monsterft/src/repair/repair-engine.js#L156-L160); Rust [gate.rs](file:///Users/mike/dev/nitro/monsterft/rust/src/gate.rs), [monster.rs](file:///Users/mike/dev/nitro/monsterft/rust/src/monster.rs#L709-L780).
* **Mechanism:** Unlike `cluster_message` (where `Gate` forwards the raw verified frame so all 3 Procs independently call `wire.verifyFrame`), `Gate` decodes `Apply`'s reply into heap objects and re-encodes it for `procA/B/C`. Additionally, `MonsterEngine.receiveApply` never receives `patchset`, so it cannot recompute `digestCmd` to check `reply.outcomes` against `receipt.local_digest`.
* **Residual exposure even under the hardened user contract:**
  * Unchecksummed **rejected error outcomes** (`[1, message, code, sqlCode]`) can be silently corrupted in `Apply` (post-`digestCmd`) or `Gate` (`~1.5e-08` Rust / `~1.2e-07` JS per server-yr).
  * **Internal scrub `result.pageCount`** ([repair-engine.js](file:///Users/mike/dev/nitro/monsterft/src/repair/repair-engine.js#L156-L160)) can be silently corrupted on all 3 Procs identically, shrinking `cycleEnd` so high DB2 pages go unscrubbed or inflating it to `0xfffffffe`.
  * A bit-flip in `receipt.local_digest` inside `Gate` persists a bogus digest into all 3 `DB1`s, triggering unnecessary `REPAIR_OUTSIDE` / `REPAIR_NO_QUORUM` and permanent DB1/DB2 digest mismatch on restart.
  * Same decode/re-encode gap exists for `ready.pageCount` and `repair_db2_*_result`.
* **Fix:** Forward `Apply`'s raw signed/checksummed `frame` inside `apply_result`, `ready`, and `repair_db2_*_result` so all 3 Procs call `wire.verifyFrame` independently; optionally have `Apply` return `patchsetDigest = hash(patchset)` and define `digestCmd(term, seq, patchsetDigest, outcomes)` so all 3 Procs can verify `outcomes` against `local_digest`!

#### 4. `[New — HIGH LIVENESS]` Single Upper-Bit Flip in `gate.timems` Permanently Freezes the Node Clock
* **Locations:** JS [gate.js](file:///Users/mike/dev/nitro/monsterft/src/gate.js#L543); Rust [gate.rs](file:///Users/mike/dev/nitro/monsterft/rust/src/gate.rs#L1230).
* **Mechanism:** `this.timems = Math.max(this.timems, Date.now())` (JS `float64` up to $2^{53}-1$) and `self.timems = self.timems.max(now)` (Rust `u64` up to `i64::MAX`). A single bit-flip in the upper 12 bits (JS) or 22 bits (Rust) jumps `timems` years into the future. All 3 Procs accept it (`timems >= executor.timems`), `max()` permanently pins `gate.timems`, periodic `tick`s keep feeding the frozen value (keeping Proc watchdogs alive!), and **no Executor timer ever fires again** (silent zombie node, $\sim 1.5 \times 10^{-7}$ / server-yr).
* **Fix:** Advance `timems` from a monotonic clock delta (e.g., `Instant` / `hrtime.bigint()`) bounded per tick, and have Procs reject implausible forward single-step jumps (e.g., `> 60s` or `> 10 × electionTimeout`) as fatal restartable errors.

#### 5. `[New — HIGH RELIABILITY]` Broken Local 2-of-3 `DB1` Self-Healing & Zero Online `DB1` Scrubbing
* **Locations:** JS [storage.js](file:///Users/mike/dev/nitro/monsterft/src/storage.js#L115-L148), [L260](file:///Users/mike/dev/nitro/monsterft/src/storage.js#L260), [L286-L299](file:///Users/mike/dev/nitro/monsterft/src/storage.js#L286-L299), [gate.js](file:///Users/mike/dev/nitro/monsterft/src/gate.js#L614-L616); Rust [storage.rs](file:///Users/mike/dev/nitro/monsterft/rust/src/storage.rs#L856), [L887-L902](file:///Users/mike/dev/nitro/monsterft/rust/src/storage.rs#L887-L902).
* **Mechanism:**
  * `checkLocals`, `ProtocolStore.open`, and `ProtocolStore.capture` require **all 3** DB1 files to exist, open cleanly, claim generation, and pass `PRAGMA integrity_check`. If even **1 of 3** DB1s has a structural SQLite header/B-tree corruption or is missing, startup aborts with `REPAIR_CORRUPT` instead of healing it locally from the 2 healthy DB1s!
  * Likewise, at runtime, a single Proc hitting `REPAIR_CORRUPT` sets `gate._repairReason`, escalating straight to full cluster online repair instead of a local 2-of-3 restart.
  * Cold `raft_log` pages in `DB1` are **never** scrubbed while online.
* **Fix:** Tolerate 1 unreadable/corrupt/missing DB1 during startup `open`/`capture` whenever the other 2 DB1s agree on canonical `readDb1Image` digest; attempt one local restart/reconcile on single-Proc `REPAIR_CORRUPT` before escalating to cluster repair; add lightweight periodic online `DB1` page scrubbing across `procA/B/C`.

---

### Tier 2 — High/Medium SEU & Protocol Hardening Gaps (Both JS & Rust)

| Finding | Locations (JS / Rust) | Impact & Fix |
| :--- | :--- | :--- |
| **`Apply` `PCache` / post-`patchset()` / `seq=0` blind spots** | [apply.js](file:///Users/mike/dev/nitro/monsterft/src/apply.js#L193-L260), [apply.rs](file:///Users/mike/dev/nitro/monsterft/rust/src/apply.rs#L309-L381) | `seq === 0n` uses hardcoded all-zero digest and skips `SYNC`. `sqlite3session` only captures logical PK row changes via `preupdate_hook` — index/freelist/overflow pages, DDL, PRAGMAs, and post-`patchset()` pre-`COMMIT` `PCache` SEUs pass `SYNC` cleanly and stay latent until scrubbed. **Fix:** Hash `DB2` canonical image on `seq=0` and run `SYNC`; rely on tuned scrubbing (plus periodic disk-level readback) for physical `PCache`/WAL pages. |
| **OS page cache / SQLite `PCache` masks disk rot from scrub** | [apply.js](file:///Users/mike/dev/nitro/monsterft/src/apply.js#L303), [dbpage.js](file:///Users/mike/dev/nitro/monsterft/src/dbpage.js#L154-L223) | Long-lived `Apply` connection reads scrub pages from RAM caches rather than media; silent NVMe/SSD bit-rot on cached pages stays hidden until eviction/restart. **Fix:** Periodically scrub via a fresh read-only handle with `posix_fadvise(DONTNEED)` (or rely on ZFS/btrfs/NVMe end-to-end protection + periodic `PRAGMA shrink_memory`). |
| **~4,060 unchecked bytes on `monsterft_generation` page & unread `FREE_LEAF` pages** | [generation.js](file:///Users/mike/dev/nitro/monsterft/src/generation.js#L57-L72), [dbpage.js](file:///Users/mike/dev/nitro/monsterft/src/dbpage.js#L211-L215) | `canonicalGenerationPage` ignores freeblock/unallocated bytes on the generation page; `readDb2Range` skips reading `FREE_LEAF` pages from disk (missing `IOERR` sectors). **Fix:** Validate remaining generation-page header/zero bytes; read `FREE_LEAF` pages (still hashing zeros) to surface media `IOERR`. |
| **`REPAIR_CORRUPT` exit-vs-IPC race** | [proc.js](file:///Users/mike/dev/nitro/monsterft/src/proc.js#L156-L160), [supervisor.js](file:///Users/mike/dev/nitro/monsterft/src/supervisor.js#L125-L129) | Unlike stored fences (`_fenced = true`), `REPAIR_CORRUPT` closes immediately and emits `'error'` right after `_sendBestEffort`; if `SIGCHLD` or UDS/IPC EOF reaches Gate first, `repairNeeded` stays `false` and Supervisor infinite-loops restarting a corrupt DB. **Fix:** Keep Proc alive (`_fenced = true`) until Gate closes it, or persist a local corrupt marker. |
| **`commandBytes` vs `maxFrameBytes()` boundary poison-pill** | [utilm.js](file:///Users/mike/dev/nitro/monsterft/src/utilm.js#L253-L254), [wire.js](file:///Users/mike/dev/nitro/monsterft/src/wire.js#L48) | `commandBytes` checks against `maxFrameBytes()` without subtracting `HASH_BYTES` (16) and `append` RPC envelope overhead (~200+ bytes + node IDs). A command near 64 MiB passes `submit()` and crashes all 3 Procs in `proc.output()` (or commits on short-ID peers and crash-loops replicating to a longer-ID peer). **Fix:** Reserve full envelope + node-ID margin in `commandBytes`. |
| **`syncAgrees` trusts `entry.agree` without checking `localDigest`** | [monster.js](file:///Users/mike/dev/nitro/monsterft/src/monster.js#L171-L176) | Under a deterministic leader-host fault (mercurial core) forging `SYNC`, followers listed in `entry.agree` return `true` without checking `digest.equals(entry.digest)`. **Fix:** Always verify `digest.equals(entry.digest)` on every node and throw `MONSTER_CORRUPT` on conflict. |
| **Single-server `DB1` donation & no per-chunk verification in repair** | [repair-engine.js](file:///Users/mike/dev/nitro/monsterft/src/repair/repair-engine.js#L568-L611), [repair-target.js](file:///Users/mike/dev/nitro/monsterft/src/repair/repair-target.js#L246-L256) | `DB1` is donated solely by the leader (TMR-checked on that server, but not cross-node quorum-voted); `fetchGroup`/`install` don't check per-group hash on transfer, so a transient donor read glitch aborts the whole repair at `validateRepair`. Also `repair_cancel` is fire-and-forget, risking a 10-min `REPAIR_BUSY` lockout. |
| **`reconcileReceipt` skips check when `receipt.seq < first.seq`** | [utils.js](file:///Users/mike/dev/nitro/monsterft/src/utils.js#L244-L248) | After log pruning, a bit-flip lowering `DB2.monsterft_meta_apply.seq` below `first.seq` passes startup reconciliation silently. |
| **TCP framing desync & unauthenticated `TcpCluster`** | [stream.js](file:///Users/mike/dev/nitro/monsterft/src/net/stream.js#L81-L90), [tcpcluster.js](file:///Users/mike/dev/nitro/monsterft/src/net/tcpcluster.js#L133-L135), [gate.js](file:///Users/mike/dev/nitro/monsterft/src/gate.js#L566-L571) | Unchecksummed 4-byte length prefix desyncs TCP on bit-flip and Gate doesn't close the socket (10s+ `bodyTimeout` stall). Plaintext TCP + seed-0 XXH3-128 + predictable `xoroshiro128+` `cid` requires mTLS/VPN isolation against active network adversaries. |
| **Startup `mailboxCapacity` exhaustion** | [gate.js](file:///Users/mike/dev/nitro/monsterft/src/gate.js#L671-L676) | Busy cluster traffic filling `queue` to 1024 during `open()` fails `start` instead of evicting a droppable `cluster_message`. |

---

### Tier 3 — Rust-Specific Parity & Hardening Findings (`[New]`)

1. **`[High — Parity Bug]` Fatal `ERR` reply & `DB2` close run *after* local `on_error` listeners:**
   * [apply.rs](file:///Users/mike/dev/nitro/monsterft/rust/src/apply.rs#L225-L233) calls `self.diagnostics.borrow_mut().error(&error)` (`L230`) **before** `self.close()` (`L232`), and both `Apply` and `Proc` ([proc.rs](file:///Users/mike/dev/nitro/monsterft/rust/src/proc.rs#L451-L458)) send best-effort fatal `LocalReply::Err` **after** `on_error` listeners — violating [rust/AGENTS.md](file:///Users/mike/dev/nitro/monsterft/rust/AGENTS.md#L65-L66). Because example child owners call `std::process::exit(1)` synchronously inside `on_error`, `DB2` is not closed cleanly and fatal `ERR` replies (including `RepairCorrupt`) are dropped.
2. **`[Medium — Uncaught Panic]` Two `.expect()` calls on frame-bounded `value(...)` in `RepairDb2`:**
   * [repair/db2.rs](file:///Users/mike/dev/nitro/monsterft/rust/src/repair/db2.rs#L255), [L274](file:///Users/mike/dev/nitro/monsterft/rust/src/repair/db2.rs#L274) call `.expect(...)` outside `catch_unwind` on `wire::encode_payload`-bounded serialization, risking an uncaught crash of `Apply` on near-limit inventories or error payloads.
3. **`[Medium — Hardening]` `SQLITE_DBCONFIG_DEFENSIVE` depends solely on `.cargo/config.toml`:**
   * Cargo ignores `.cargo/config.toml` of dependencies ([.cargo/config.toml](file:///Users/mike/dev/nitro/monsterft/rust/.cargo/config.toml#L1-L4)). Downstream Rust users omitting `SQLITE_DEFAULT_DEFENSIVE` lose defensive mode silently because neither [log.rs](file:///Users/mike/dev/nitro/monsterft/rust/src/log.rs#L149-L151) nor [storage.rs](file:///Users/mike/dev/nitro/monsterft/rust/src/storage.rs#L639-L641) calls `db.set_db_config(DbConfig::SQLITE_DBCONFIG_DEFENSIVE, true)?`.
4. **`[Low — Parity]` `Gate::await_event` bypasses `FT_MAX_WAITERS` for non-`Close` events:**
   * [gate.rs](file:///Users/mike/dev/nitro/monsterft/rust/src/gate.rs#L435-L456) only enforces `max_waiters` on `EventKind::Close`.

---

## 5. Rust vs. JS Fault-Exposure & Parity Summary

| Area | JS Reference (`Node.js` / V8) | Rust Crate (`monsterft` 0.5.4) | Winner for $10^{-11}$ |
| :--- | :--- | :--- | :--- |
| **Split-Checksum TMR & Determinism** | Full parity (`procA` + `B \|\| C` XXH3-128) | Full parity; zero `HashMap`/`HashSet` (`BTreeMap`/`BTreeSet` everywhere) | Tie |
| **Local IPC Isolation** | Per-child Unix Domain Sockets (`UdxRouter`) | **Verified independent** per-child SPSC rings (`shmem-ipc` anonymous `memfd` on Linux, `iceoryx2` on macOS) with copy-in/copy-out (zero shared cross-Proc ring!) | **Rust** (smaller volatile window, no stale socket files) |
| **Volatile DRAM Surface (Gate & Apply)** | 5 V8 isolates (tens of MBs each, JIT code cache, moving GC heap) | 5 lean native binaries, immutable read-only `.text`, no GC/JIT (~4× smaller Gate DRAM cross-section) | **Rust** (strongly preferred) |
| **Wire Decoding** | `msgpackr` lacks `MAX_DEPTH` & pre-allocates `array32` (`[Documented]` [WIRE.md](file:///Users/mike/dev/nitro/monsterft/doc/WIRE.md#L36-L37)) | `rmp_serde` enforces `MAX_DEPTH=128`, caps pre-alloc, incremental encode bound | **Rust** |
| **Repair Deadlines & Arithmetic** | Wall-clock `Date.now()` (NTP jump risk) | Monotonic `tokio::time::Instant` + checked integer math | **Rust** |
| **Fatal Error Ordering & Panics** | Clean order (`close` → `best-effort ERR` → `on_error`); no uncaught panics | Currently has Tier-3 Findings #1 & #2 above (`on_error` ordering + 2 `.expect()`s) | **JS** (until Rust Findings #1–#2 are patched) |
| **`unsafe` Surface** | N/A (V8 + `node:sqlite` C++) | 23 `unsafe` blocks, all confined to `net/` FFI (`lifeline`, `shmem`, `iceoryx`, `tcp`); all audited sound on 64-bit | Clean |

---

## 6. Documented `doc/` Findings Factored Into Reliability

These existing findings from [doc/](file:///Users/mike/dev/nitro/monsterft/doc) were **not** re-reported as new bugs, but directly affect reliability modeling:
* `[Documented]` **Duplicate `fwd_cmd` executes twice** ([MONSTER.md](file:///Users/mike/dev/nitro/monsterft/doc/MONSTER.md#L250-L257)) → requires app-level idempotency in the hardened user contract.
* `[Documented]` **Caught auto-rollback SQL autocommit** ([APPLY.md](file:///Users/mike/dev/nitro/monsterft/doc/APPLY.md#L63-L71)) → open documentation/contract item; must check `db.isTransaction`/`!db.is_autocommit()`.
* `[Documented]` **Mismatched `quorum` config** ([UTILM.md](file:///Users/mike/dev/nitro/monsterft/doc/UTILM.md#L196-L201)) → operational requirement; mismatched quorums cause `MONSTER_CORRUPT` on peers.
* `[Documented]` **Retention overtaking slow/repairing followers & delayed `replCancelled` re-fencing** ([RAFT.md](file:///Users/mike/dev/nitro/monsterft/doc/RAFT.md#L206-L222), [ENGINE.md](file:///Users/mike/dev/nitro/monsterft/doc/repair/ENGINE.md#L268-L271)) → safe, increases repair frequency/time (`T_repair`).
* `[Documented]` **Target doesn't vote in DB2 repair** ([ENGINE.md](file:///Users/mike/dev/nitro/monsterft/doc/repair/ENGINE.md#L233-L236)) → prevents corrupt installs on $N=3$, and requires $N=5$ to survive 1 latent corrupt donor during repair.
* `[Documented]` **Unbounded `repairRetired`/`retired` sets** ([ENGINE.md](file:///Users/mike/dev/nitro/monsterft/doc/repair/ENGINE.md#L290)) → minor long-uptime memory growth.

---

## 7. Prioritized Roadmap to Reach $10^{-11}$ / Server-Year

1. **Fix the 5-node online-repair term-rollback split-brain** (`repair-target.js` / `repair/target.rs`) — immediately removes the $10^{-6}$ / server-yr safety cliff on 5-node clusters.
2. **Forward raw verified `Apply` frames through `Gate`** (`apply_result`, `ready`, `repair_db2_*_result`) + optionally verify `outcomes` against `local_digest` via `patchsetDigest` — closes the last `Gate` Size-1 SDC cut-set (including `scrub.pageCount` and rejected errors).
3. **Eliminate the `gate.timems` clock-freeze** (monotonic delta + bounded jump check in Procs) — eliminates the $1.5 \times 10^{-7}$ / server-yr silent zombie-node failure mode.
4. **Fix the permanent follower WAL-pin leak** (add local `repairTimeout` timer on followers + stop pinning follower `DB1`s) and **fix Rust `Apply`/`Proc` fatal-error ordering + `RepairDb2` `.expect()`s + runtime `SQLITE_DBCONFIG_DEFENSIVE`**.
5. **Add lightweight online `DB1` scrubbing** and **repair local 2-of-3 `DB1` healing** (tolerate 1 corrupt/missing DB1 during `open`/`capture`, plus keep `Proc` fenced on `REPAIR_CORRUPT`) — drops cold `DB1` quorum-loss risk from $1.4 \times 10^{-8}$ to $1.9 \times 10^{-16}$ / server-yr on $N=5$.
6. **Deploy on 5-node Rust clusters with tuned `DB2` scrub parameters** sized to keep $T_{\text{scrub}} \le 2\text{–}4\text{ hours}$ for your DB size (e.g., `scrubPages = 4096`, `scrubIntervalMs = 5000` keeps even a 100 GiB idle DB under $10^{-11}$ / server-yr on Full HW), plus periodic cache-bypassing readback or filesystem checksumming (ZFS/NVMe E2E) so media rot cannot hide behind RAM caches, and mTLS/VPN for `TcpCluster`.

