# MonsterFt Reliability & Fault-Tolerance Analysis

> **5-Node Rust Verdict (100 GiB `DB2`, Library Defaults, Hardened User Contract, 3-Physical-Core CPU Pinning):**
> MonsterFt separates **Integrity (Safety)** and **Data Durability** from **Operational Availability** (analogous to AWS S3's 11-nines durability vs. 4–5-nines uptime):
> - **Integrity (No Silent Data Corruption):** **`< 5e-15` / cluster-year** (`> 14 nines`, `> 1 in 200T` cluster-years; `< 1e-15` / server-year) for both **3-node** and **5-node** clusters.
> - **Data Durability (No Unrecoverable Quorum Loss):** Achieves **11-nines durability ($\sim 10^{-11}$ / cluster-year, ~1 in 100 billion cluster-years)** out of the box on a **5-node cluster** across DRAM-only (`1.17e-12`, `1 in 855B` cluster-years) and Full-Hardware under the realistic **90% partial (`5 min`) / 10% full (`20–30 min`) repair mix** (`1.01e-11`–`1.04e-11`, **`1 in 99B`–`96B` cluster-years**; `2.02e-12`–`2.08e-12` / server-year; `1 in 102B` for 100% partial repairs). Under an extreme stress bound where *every* fault forces a full 100 GiB blank-disk rebuild (`20–30 min`), durability is `1.32e-11`–`1.60e-11` (`1 in 76B`–`63B` cluster-years).
> - **Operational Availability (Uptime):** Single-node faults, failovers, reboots, and maintenance are masked online without data loss; end-to-end service uptime is governed by network redundancy and operations (typically 4–5 nines) rather than the 11-nines durability floor.

---

## 1. Headline Quantitative Summary (100 GiB `DB2`, Library Defaults, Rust Runtime, Hardened User Contract, 3-Core Pinning)

Library scrub defaults (`scrubPages = 4_096` = 16 MiB/step, `scrubIntervalCmd = 0`, `scrubIntervalMs = 2_000` = 2 s; `8.0 MiB/s` background read I/O; $T_{\text{scrub}} = 3.59\text{ hr}$; `repairTimeout = 1_800_000` = 30 min, `keepTarget = 400_000` / `keepTrigger = 410_000`). Realistic repairs are modeled as a **90% partial (`5 min`) / 10% full (`20–30 min`)** 2-phase mixture (single-page DRAM/NVMe bit flips require partial 4 MiB group transfers; full rebuilds occur only on whole-disk failures or blank-disk replacements).

All headline rates are reported **per cluster-year** (the actual annual failure probability of one deployed $N$-node cluster, with per-server-year $\lambda_{\text{server}} = \lambda_{\text{cluster}} / N$ shown in parentheses where helpful for comparison against the $10^{-2}$ / server-year ECC baseline):

| Metric (100 GiB `DB2`, defaults) | 3-Node Cluster | **5-Node Cluster** | Target |
| :--- | :--- | :--- | :--- |
| **Integrity: Silent Data Corruption (SDC)** *(Full HW)* | `< 3e-15` *(> 14 nines)* | **`< 5e-15`** *(> 14 nines; `< 1e-15` / srv-yr)* | `1.0e-11` *(11 nines)* |
| **Durability: No Quorum Loss** *(DRAM-only `1e-2`/srv-yr, 90/10 mix)* | `1.18e-07` *(1 in 8.5M clus-yr)* | **`1.17e-12`** *(1 in 855B clus-yr — 8.6× better)* | `1.0e-11` *(1 in 100B)* |
| **Durability: No Quorum Loss** *(Full HW, **90/10 mix: `5m` / `20–30m`**)* | `4.97e-07`–`5.02e-07` | **`1.01e-11`–`1.04e-11`** *(**1 in 99B–96B** clus-yr; `2.02e-12`/srv-yr)* | `1.0e-11` *(1 in 100B)* |
| **Durability: No Quorum Loss** *(Full HW, 100% partial `5 min`)* | `4.90e-07` *(1 in 2.0M clus-yr)* | **`9.78e-12`** *(1 in 102B clus-yr; `1.96e-12`/srv-yr)* | `1.0e-11` *(1 in 100B)* |
| **Durability: Stress Bound** *(Full HW, 100% full rebuild `20–30 min`)* | `5.62e-07`–`6.10e-07` | `1.32e-11`–`1.60e-11` *(1 in 76B–63B clus-yr)* | Stress bound |
| **Durability: Cold Unscrubbed `DB1`** *(1-yr uptime, Full HW, 2-of-3 healing)* | `6.9e-13`–`5.7e-11` | **`8.0e-16`–`1.1e-18`** *(online DB1 scrub not required)* | `1.0e-11` *(1 in 100B)* |
| **Operational Availability** *(Failovers, reboots, network/ops)* | Ops-bound *(typically 3–4 nines)* | Ops-bound *(typically 4–5 nines)* | Separate from durability |

*(See §3.3 for persistent CPU-core hardware-swap `6 / 12 / 24 hr` sensitivity and tuned **10 GiB** / **1 TiB** configurations.)*

**Why Durability ≠ Operational Availability (and why 5 nodes are required for 11-nines durability):**
- **Integrity (Safety — SDC):** Both **3-node** and **5-node** clusters exceed $10^{-11}$ / cluster-year by $> 3$ orders of magnitude under the independent-component fault model (excluding common-mode kernel, uncore, and shared-`.text` faults) with 3-physical-core pinning.
- **Data Durability (`REPAIR_NO_QUORUM`):**
  - A **3-node cluster ($f = 1$)** scales as $6\lambda^2 T_{\text{vuln}}$ per cluster-year. At $\lambda = 10^{-2}$ / server-year, beating $10^{-11}$ / cluster-year requires $T_{\text{vuln}} = \frac{1}{2}T_{\text{scrub}} + T_{\text{repair}} \le 0.53\text{ s}$ (or $0.13\text{ s}$ with DRAM + Disk). Because multi-GiB `DB2` scrubbing and online repair take minutes to hours, **3-node clusters are mathematically bounded to $\sim 10^{-8}\text{–}10^{-6}$ / cluster-year for quorum durability** (they halt *safely* via `REPAIR_NO_QUORUM`, never silently corrupting).
  - A **5-node cluster ($f = 2$)** scales as $30\lambda^3 (\frac{1}{2}T_{\text{scrub}})^2$ per cluster-year when parallel scrub detection dominates ($0.5\,T_{\text{scrub}} \gg T_{\text{repair}}$), transitioning toward $60\lambda^3 T_{\text{repair}}^2$ for MonsterFt's serial leader-coordinated online repair when $T_{\text{repair}}$ dominates. At $\lambda = 10^{-2}$ / server-year, the allowed mean scrub dwell $\frac{1}{2}T_{\text{scrub}}$ jumps from $0.53\text{ s}$ to **$5.06\text{ hours}$** ($T_{\text{scrub}} \le 10.12\text{ hr}$), and at $\lambda = 2 \times 10^{-2}$ (DRAM + Disk) to **$1.79\text{ hours}$** ($T_{\text{scrub}} \le 3.58\text{ hr}$). The `4_096p / 2_000 ms` default ($T_{\text{scrub}} = 3.59\text{ hr}$) sits right at the **11-nines durability** knee (`1 in 99B`–`96B` cluster-years under the 90/10 mix; operators wanting extra margin under 100% full rebuilds can lower `scrubIntervalMs` to `1_500`).
- **Operational Availability:** Brief write pauses during leader elections (`~1.5 s`), host reboots, or rolling maintenance affect *uptime* (4–5 nines) without endangering *durability* or *integrity*. Scrubbing (`4_096p / 2_000 ms`) is strictly a **durability** control — it bounds how long latent silent corruption can sit undetected on disk or in page cache.

---

## 2. Hardened User Contract & Fault Boundaries

Achieving `< 5e-15` / cluster-year integrity assumes high-assurance callers enforce simple application-level protections that the library intentionally leaves to the application:

1. **Authenticated Command Inputs:** Every command payload carries an application-level checksum (≥ 64-bit recommended, e.g., XXH3-64 / BLAKE3), plus an application idempotency key for non-idempotent mutations. `apply()` verifies it and rejects corrupted (or duplicate) commands before mutating `DB2`.
   - *Closes:* `Gate` ingress payload corruption (`Client → Gate → wire.encodeFrame`) and duplicate submission — otherwise a $\sim 4 \times 10^{-7}$ / cluster-year Size-1 SDC cut-set on the active leader where all 3 Procs and all cluster nodes unanimously commit corrupted input bytes.
2. **Authenticated Command Outputs:** `apply()` embeds an application-level checksum (≥ 64-bit recommended, e.g., XXH3-64 / BLAKE3) bound to the caller's `(requestId, cmdSeq)` in its return value; callers of `append()` / `appendBatch()` verify both the checksum and identity before trusting the result.
   - *Closes:* `Gate` egress payload corruption and `client_id` misrouting (`Gate → Client`) where no library verifier exists past `Gate`.
3. **Defensive Callback & Schema Hygiene:**
   - Follow the `db.isTransaction` / `db.is_autocommit()` guidance in [PRODUCTION.md](PRODUCTION.md#4-final-notes).
   - Give every replicated `DB2` table an explicit `PRIMARY KEY` (avoiding silent omission by SQLite's patchsets).
   - If business error codes/messages are safety-critical, return checksummed structured fulfilled outputs rather than relying on unchecksummed exception strings.
   - Keep `quorum` configuration identical across all nodes.

### End-to-End Checksum & Fault-Boundary Map

```mermaid
flowchart LR
    Client["Client / Consumer\n(Checks Output CRC)"]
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
    Gate -- "Verified by consumer\noutput CRC" --> Client
```

---

## 3. Quantitative Reliability Model

### 3.1 Fault Profiles & Parameters
We evaluate two independent-server hardware profiles (rates per physical server-year, Linux Rust runtime):
- **DRAM-Only Baseline:** $\lambda_{\text{DRAM}} = 1.0 \times 10^{-2}$ / server-year (1 in 100 server-years, matching [DRAM Errors in the Wild](https://research.google/pubs/dram-errors-in-the-wild-a-large-scale-field-study/)). On a dedicated database server whose `DB2` meets or exceeds host RAM (e.g., 100 GiB `DB2` on a 64 GiB host), we model **90% latent** (`0.0090` / yr hitting `DB2` OS page cache / `PCache`, caught by scrubbing) and **10% immediate** (`0.0010` / yr hitting active `Gate`/`Proc`/`Apply`/kernel memory, caught immediately on active execution) with **0% dropped**.
- **Full-Hardware Profile:** Adds $\lambda_{\text{CPU-SDC}} = 1.0 \times 10^{-3}$ / server-year (1 in 1,000 server-years, mercurial-core field rate; 100% immediate under 3-core pinning) + $\lambda_{\text{disk}} = 1.0 \times 10^{-2}$ / server-year (1 in 100 server-years, silent storage/NVMe corruption; 95% latent `DB2` = `0.0095` / yr, with the remaining disk share hitting `DB1` covered separately by local 2-of-3 self-healing) $\implies \lambda_{\text{lat}} = 0.0185$ / yr, $\lambda_{\text{imm}} = 0.0020$ / yr.

### 3.2 Exact `DB2` Full Scrub Cycle Time $T_{\text{scrub}}$
Both `scrubCmdCount` and `scrubIntervalMs` reset after each scrub `SYNC`. With the library default `scrubIntervalCmd = 0`, scrubbing is purely time-driven (`scrubIntervalMs`), making scrub bandwidth, `PRAGMA shrink_memory` cadence, and $T_{\text{scrub}}$ completely predictable and independent of cluster traffic rate. For `DB2` page count $N = \lceil D / 4096 \rceil$, step size $S = \text{scrubPages}$, optional command interval $K = \text{scrubIntervalCmd}$, timer $\Delta t = \text{scrubIntervalMs}/1000$, command rate $\lambda_{\text{cmd}}$, and step latency $t_{\text{step}}$:

$$T_{\text{scrub}} = \left\lceil \frac{N}{S} \right\rceil \cdot \left[\min\!\left(\frac{K}{\lambda_{\text{cmd}}},\; \Delta t\right) + t_{\text{step}}\right]$$

| `DB2` Size & Profile | Scrub Config (`pages` / `cmd` / `ms`) | Background Read I/O | Full Sweep $T_{\text{scrub}}$ |
| :--- | :--- | ---: | ---: |
| **100 GiB** *(library defaults)* | `4_096` (16 MiB) / `0` / `2_000` (2 s) | `8.0 MiB/s` | **3.59 hr** |
| **10 GiB** *(library defaults)* | `4_096` (16 MiB) / `0` / `2_000` (2 s) | `8.0 MiB/s` | **21.5 min** |
| **10 GiB** *(low-I/O tuning)* | `2_048` (8 MiB) / `0` / `10_000` (10 s) | `0.8 MiB/s` | **3.56 hr** |
| **1 TiB** *(practical daily sweep)* | `16_384` (64 MiB) / `0` / `5_000` (5 s) | `12.8 MiB/s` | **22.98 hr** |
| **1 TiB** *(11-nines high-I/O NVMe)* | `32_768` (128 MiB) / `0` / `1_000` (1.0 s) | `128.0 MiB/s` | **2.50 hr** |

On every scrub, `Apply` executes `PRAGMA shrink_memory` to drop clean SQLite `PCache` pages, and on Linux additionally calls `posix_fadvise(..., POSIX_FADV_DONTNEED)` on page 1, the scrubbed `DB2` byte slice, and `DB2-wal` via SQLite's already-open `/proc/self/fd` descriptors (cached at `Apply::open` and verified in $O(1)$ by inode via `fstat` so POSIX `fcntl` locks are never dropped).

### 3.3 Exact CTMC Data Durability (`REPAIR_NO_QUORUM`) Across 100 GiB, 10 GiB, and 1 TiB
Solved via an exact Continuous-Time Markov Chain over states $(l, r, \phi)$ ($l$ latent corrupt nodes, $r$ fenced/repairing nodes, active repair phase $\phi \in \{\text{partial}, \text{full}\}$, absorbing at $l + r > f$), modeling **parallel scrub detection** ($l / (0.5\,T_{\text{scrub}})$ — mathematically equivalent to sequential $\text{Uniform}[0, T_{\text{scrub}}]$ dwell time for the dominant $N=5$ latent term via $M/G/\infty$ insensitivity) and **serial leader-coordinated online repair** (quorum-voted `DB2` with multi-node `RepairFetch` fallback; single-leader 3-Proc-TMR `DB1` donation; preserving the exact second-moment tail of mixed partial/full repairs rather than replacing them with a mean). All values are **per cluster-year** (divide by $N$ for per-server-year):

| Scenario (Rust Runtime, `intervalCmd = 0`, 90% DRAM / 95% Disk Lat.) | Assumed $T_{\text{repair}}$ | DRAM-Only: $N=3$ | **DRAM-Only: $N=5$** | Full HW: $N=3$ | **Full HW: $N=5$** | $N=5$ Full HW vs. $10^{-11}$ |
| :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| **100 GiB / Defaults — 90/10 mix** (`4_096p / 2s`, 8.0 MiB/s) | `90% 5m / 10% 20m` | `1.18e-07` | **`1.17e-12`** *(1 in 855B)* | `4.97e-07` | **`1.01e-11`** *(**1 in 99B**)* | **At target (`~1.0×`)** |
| **100 GiB / Defaults — 90/10 mix** (`4_096p / 2s`, 8.0 MiB/s) | `90% 5m / 10% 30m` | `1.19e-07` | **`1.20e-12`** *(1 in 833B)* | `5.02e-07` | **`1.04e-11`** *(**1 in 96B**)* | **At target (`~1.0×`)** |
| **100 GiB / Defaults — 100% partial** (`4_096p / 2s`, 8.0 MiB/s) | `5 min` | `1.16e-07` | **`1.13e-12`** *(1 in 885B)* | `4.90e-07` | **`9.78e-12`** *(1 in 102B)* | **1.02× better** |
| **100 GiB / Defaults — 100% full stress** (`4_096p / 2s`, 8.0 MiB/s) | `20 min` | `1.33e-07` | **`1.53e-12`** *(1 in 655B)* | `5.62e-07` | `1.32e-11` *(1 in 76B)* | *Extreme stress bound* |
| **100 GiB / Defaults — 100% full stress** (`4_096p / 2s`, 8.0 MiB/s) | `30 min` | `1.45e-07` | **`1.85e-12`** *(1 in 542B)* | `6.10e-07` | `1.60e-11` *(1 in 63B)* | *Extreme stress bound* |
| **10 GiB / Low-I/O Tuned** (`2_048p / 10s`, 0.8 MiB/s — partial) | `60 s` | `1.11e-07` | **`1.02e-12`** *(1 in 977B)* | `4.67e-07` | **`8.87e-12`** *(1 in 113B)* | **1.13× better** |
| **10 GiB / Defaults** (`4_096p / 2s`, 8.0 MiB/s — partial) | `60 s` | `1.22e-08` | **`1.25e-14`** *(1 in 79.9T)* | `5.14e-08` | **`1.08e-13`** *(1 in 9.2T)* | **92× better** |
| **1 TiB / Practical Daily** (`16_384p / 5s`, 12.8 MiB/s — partial) | `60 min` | `7.77e-07` | `5.07e-11` *(1 in 19.7B)* | `3.27e-06` | `4.39e-10` *(1 in 2.3B)* | **44× over** |
| **1 TiB / High-I/O NVMe** (`32_768p / 1s`, 128 MiB/s — partial) | `30 min` | `1.11e-07` | **`1.13e-12`** *(1 in 884B)* | `4.69e-07` | **`9.78e-12`** *(1 in 102B)* | **1.02× better** |

- **100 GiB partial vs. full rebuild note:** Partial repair (the dominant single-page hardware-fault case, transferring only the affected 4 MiB group) completes in ~5 min (donor `inventory()` + target `finalize_repair` re-hash and `PRAGMA integrity_check`). Full blank-disk rebuilds (`full = true`) transfer all `25,600` groups sequentially through `Apply`/`Gate`/`Proc` MessagePack serialization + `integrity_check` (CPU/IPC-bound rather than 10–25 Gbps NIC-bound), taking ~15–25 min; the library defaults (`repairTimeout = 1_800_000` = 30 min, `keepTarget = 400_000` / `keepTrigger = 410_000` = 33.3 min of Raft history at `10,000 CMD/s`) cover both partial and full 100 GiB rebuilds in one pass. Under the realistic 90/10 partial/full mix, `4_096p / 2_000 ms` (`8.0 MiB/s`) lands at **`1 in 99B`–`96B` cluster-years** (lowering `scrubIntervalMs` to `1_500` at `10.7 MiB/s` widens headroom to `1 in 167B`–`161B`, and brings even the 100%-full `20 min` stress bound to `1 in 118B`).
- **10 GiB sizing note:** Using the gentle low-I/O config (`2_048p / 10s`, `0.8 MiB/s`) keeps `PRAGMA shrink_memory` at a 10 s cadence while staying below $10^{-11}$ / cluster-year (`1 in 113B`). Leaving the 100 GiB defaults untouched reaches `1 in 9.2T` cluster-years (`1 in 8.8T` under a 90/10 `60s / 3m` mix).
- **1 TiB sizing note:** At practical `12.8 MiB/s` daily scrubbing (`16_384p / 5s`, partial $T_{\text{repair}} = 60\text{ min}$), a 5-node 1 TiB cluster reaches `1 in 19.7B` cluster-years under DRAM-only and `1 in 2.3B` under Full Hardware. Dedicated NVMe deployments that budget `128 MiB/s` for background scrubbing (`32_768p / 1s`, $T_{\text{scrub}} = 2.50\text{ hr}$, `30 min` partial) bring even a 1 TiB Full-Hardware cluster under $10^{-11}$ / cluster-year (`9.78e-12`, `1 in 102B`). Full 1 TiB blank-disk rebuilds require multi-hour `repairTimeout` and retention tuning.

**Persistent Single-Core CPU Defect (`MTTR_HW`) Sensitivity (100 GiB Defaults, 90/10 Mix, Full HW):**
If a single-core CPU defect is *persistent* ("mercurial core") rather than a transient soft error, 3-of-3 TMR halts the affected host immediately and it cannot recover via online repair alone until the host is replaced (or `procA/B/C` are moved off the bad core). Modeling persistent CPU defects ($\lambda_{\text{CPU-SDC}} = 10^{-3}$ / srv-yr) as taking the host offline for realistic hardware replacement windows (`MTTR_HW` = `6 / 12 / 24 hr`) alongside the 90/10 (`5m / 20m`) online repair mix:

| Persistent CPU `MTTR_HW` (100 GiB, `4_096p / 2s`, Full HW) | 3-Node Cluster | **5-Node Cluster** | 5-Node *(per srv-yr)* |
| :--- | ---: | ---: | ---: |
| **Transient-only baseline** *(90/10 mix above)* | `4.97e-07` | **`1.01e-11`** *(1 in 99B clus-yr)* | `2.02e-12` |
| **`MTTR_HW = 6 hr`** *(conservative: host treated as lost)* | `5.80e-07` | `1.37e-11` *(1 in 73B clus-yr)* | `2.75e-12` |
| **`MTTR_HW = 12 hr`** *(conservative: host treated as lost)* | `6.64e-07` | `1.80e-11` *(1 in 56B clus-yr)* | `3.60e-12` |
| **`MTTR_HW = 24 hr`** *(conservative: host treated as lost)* | `8.33e-07` | `2.82e-11` *(1 in 35B clus-yr)* | `5.65e-12` |

*(Durability nuance: the table above is conservative — it treats the halted node's replica as gone until swapped. Because MonsterFt is disk-backed and 3-of-3 TMR fails closed on the bad core, the halted host's on-disk `DB2` remains **intact**, so preserving or migrating its NVMe volume recovers the replica even during a longer hardware swap. Tightening `scrubIntervalMs` to `1_500` brings even the conservative `6 hr` swap row under `1 in 100B` at `1 in 117B`.)*

**Whole-Drive NVMe Failure Sensitivity (Unmirrored Single Drive):**
- Outright whole-drive failure (`0.5%–1.0% / yr` AFR on an unmirrored single NVMe) is an infrastructure hardware-swap event analogous to a persistent CPU defect: under `30 min` cloud auto-replacement + full rebuild, 5-node durability is `1 in 51B`–`69B` cluster-years (`1 in 80B`–`113B` at `scrubIntervalMs = 1_500`); under `6–24 hr` bare-metal physical swaps, `1 in 9B`–`23B` (`6 hr`) to `1 in 1B`–`4B` (`24 hr`). Deployments needing 11-nines through manual drive swaps can optionally use RAID-1 NVMe, replicated cloud volumes, or a 7-node cluster without changing library defaults.

**Cold `DB1` sensitivity (with strict local 2-of-3 `DB1` self-healing):**
- With local 2-of-3 `DB1` healing active on restart/runtime `Proc` `REPAIR_CORRUPT`, a single damaged `DB1` heals locally from the other two agreeing copies against independent NAND page/block corruption; losing a node's `DB1` requires $\ge 2$ of its 3 local `DB1` files to fail simultaneously (a shared-drive controller failure degrades cleanly to normal 1-of-5 online repair without risking SDC).
- Even assuming a 1-year continuous uptime with **zero** online `DB1` scrubbing and `keepTarget = 400_000` (10% disk rot + 2% DRAM faults hitting cold `raft_log` pages), 5-node cold-`DB1` cluster quorum loss is **$8.0 \times 10^{-16}$ – $1.1 \times 10^{-18}$ / cluster-year** (`1.6e-16`–`2.2e-19` / srv-yr) — 4 to 7 orders of magnitude past the $10^{-11}$ target.

---

## 4. Online Repair Safety Proof: Why `repair_begin` Prevents 5+ Node Split-Brain

### Why the Split-Brain Trace Cannot Occur

Suppose 5 nodes $\{A, B, C, D, E\}$ (quorum 3) are running, leader `A` is in term $T$, and candidate `E` in term $T' > T$ obtains `D`'s vote before `D` enters `RepairTarget`:

1. **Before `A` donates `DB1` in term $T$**, `A` excludes target `D` (`holdReplication(D)`) and commits a **brand-new** `repair_begin` log entry at $(T, S)$ on a quorum $M \subseteq \text{Nodes} \setminus \{D\}$ strictly *after* all 3 `Proc`s of `D` have stopped.
2. Because `E` called `voteSelf()` (setting its term to $T' > T$) **before** `D` stopped — and therefore strictly **before** $(T, S)$ existed — `E` does not contain $(T, S)$. Furthermore, while at term $T' > T$, `E` rejects any `append` RPC with term $T$, so `E` can never acquire $(T, S)$.
3. Therefore `E`'s last log position $(\text{termP}, \text{seqP})$ is strictly less than $(T, S)$ (any entry `E` might have in term $T$ has $\text{seq} < S$, and `E` has not yet won an election in $T'$ to append in $T'$).
4. Consequently, **every node in quorum $M$**, which holds $(T, S)$, **rejects `E`'s `vote_request` via Raft's log-completeness check** (`termP < lastTerm || (termP == lastTerm && seqP < lastSeq)`).
5. Even if `D` restarts at term $T$ and later votes for another candidate `B` in term $T'$, `E` cannot collect a quorum of votes from $\text{Nodes} \setminus M$ (since $|M| \ge q \implies |\text{Nodes} \setminus M| < q$), so two leaders can **never** be elected in $T'$.

### Verification & Defense-in-Depth
- **Inductive proof** holds for all cluster sizes $N \ge 3$ and across arbitrary sequences of multiple repairs.
- **Exhaustive 5-node BFS model checker** (250,000 reachable states): **0** Election Safety or Leader Completeness violations with `repair_begin` enabled (whereas removing `repair_begin` immediately produces a split-brain counterexample in 1,921 states).
- **Defense-in-depth preserved in code:** When $\ge 2$ of `D`'s 3 local `DB1`s agree on `(current_term, voted_for)`, `RepairTarget` still records that election state in `.repair` and restores it across all 3 `DB1`s during `finalizeRepair` if it is ahead of the donated `DB1`. When $< 2$ agree, online repair still completes safely via the `repair_begin` quorum barrier without requiring `N - 1` replies or an all-nodes reboot.
- **Blank-disk and partial-wipe replacement enforced by default:** When all 4 local database files (`1a`, `1b`, `1c`, `2`) are missing and `FT_FIRST_EVER` is unset (the default), `Gate` refuses pristine cold bootstrap and routes directly into `RepairTarget` (`REPAIR_OUTSIDE`), and `Gate` passes `firstEver` into `Open` so `inspect_locals` / `checkLocals` also rejects partial-wipe empty or pristine-only files into online repair (`REPAIR_CORRUPT`) unless `FT_FIRST_EVER=1`, guaranteeing every wiped member passes through the `repair_begin` quorum barrier. Leaving `FT_FIRST_EVER=1` set once all 4 database files exist fails loudly with `MONSTER_ILLEGAL`.

---

## 5. 3-Physical-Core CPU Pinning (Linux)

### Why It Is Required for Full-Hardware $10^{-11}$
- Under a deterministic single-core CPU defect ("mercurial core" — defective ALU/SIMD/branch-predictor/L1 on one physical core), if `procA`, `procB`, and `procC` can be scheduled onto the same defective physical core, *every* deterministic protocol path loses 3-Proc TMR independence (Raft elections, `matchIndex` commitment, log matching, `XXH3-128`, `MonsterEngine`, and `DB1` writes). Without 3-physical-core pinning, silent deterministic single-core CPU faults limit a cluster to roughly $\sim 10^{-5}$ / cluster-year under Full Hardware regardless of cluster size.
- Pinning `procA`, `procB`, and `procC` onto **3 distinct physical cores** (3 physical cores only — never 2 cores, and never SMT/Hyper-Threading siblings sharing a physical core) guarantees:
  - At most **1** `Proc` runs on any defective core — preserving **100%** runtime fail-stop detection at `Gate` (3-of-3 split checksum) and **100%** safe local 2-of-3 `DB1` healing on restart.
  - Any single defective core also overlaps at most 1 `Proc` with `Gate` or `Apply`, keeping `Apply`/`Proc`/`Gate` cross-checks independent.
- **Eliminating shared userspace `.text` DRAM frames:** On Linux, running `procA`, `procB`, and `procC` from the same binary inode maps their read-only `.text`/`.rodata` pages to the same physical DRAM frames. For high-assurance deployments, deploy `procA`, `procB`, and `procC` as **3 separate binary copies on disk (distinct inodes)** — ideally statically linked (e.g., `musl`) — so a single userspace code-page DRAM flip cannot affect all 3 Procs identically. (Common-mode Linux kernel and CPU uncore/L3/memory-controller faults remain outside the independent-component fault model.)

### Operator Configuration (Outside the Library)
- Because MonsterFt runs `Gate`, `procA`/`procB`/`procC`, and `Apply` as separate OS processes launched by the operator or supervisor, Linux scheduler controls handle CPU affinity cleanly outside the library (avoiding platform-specific topology code and container cgroup conflicts; macOS and non-Linux dev setups simply skip pinning).
- **1. Pick 3 distinct physical cores (`(SOCKET, CORE)` pairs):**
  ```sh
  lscpu -e=CPU,SOCKET,CORE,ONLINE
  # Or inspect sysfs directly:
  grep -H . /sys/devices/system/cpu/cpu*/topology/{physical_package_id,core_id}
  ```
  - On non-SMT hosts (e.g., AWS Graviton / `c8g` ARM64), each logical CPU is a distinct physical core (e.g., `0`, `1`, `2`).
  - On x86_64 hosts with SMT/Hyper-Threading enabled, two logical CPUs share one `(SOCKET, CORE)` — pick one CPU from each of 3 **different** physical `CORE`s (never sibling threads of the same core).
- **2. Pin each `Proc` process at launch (or via `sched_setaffinity`):**
  - Wrap `procA`, `procB`, and `procC` with `taskset -c <cpu>` in your `Supervisor` `ChildSpec` or service launcher:
    ```sh
    taskset -c 0 /path/to/procA ...
    taskset -c 1 /path/to/procB ...
    taskset -c 2 /path/to/procC ...
    ```
  - Alternatively, call `sched_setaffinity(0, ...)` (e.g., via `libc` or the `core_affinity` crate) early in `procA` / `procB` / `procC` `main()`, or combine container/cgroup `cpuset.cpus` (or systemd `CPUAffinity=`) with per-child `taskset`.
- **3. Verify live affinity:**
  ```sh
  taskset -pc <proc_pid>
  ps -eo pid,psr,comm
  ```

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
