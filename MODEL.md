# MonsterFt Reliability & Fault-Tolerance Analysis

> **7-Node, 5-Node & 3-Node Rust Verdict (100 GiB `DB2`, Library Defaults, Hardened User Contract, 4-Physical-Core CPU Pinning):**
> MonsterFt separates **Integrity (Safety)** and **Data Durability** from **Operational Availability** (analogous to AWS S3's 11-nines durability vs. 4–5-nines uptime):
> - **Integrity (No Silent Data Corruption):** **`< 7e-15` / cluster-year** (`> 14 nines`; `< 1e-15` / server-year) across **7-, 5-, and 3-node** clusters — exceeding `1 in 100 Billion` (`1e-11`, 11 nines) by over 3 orders of magnitude. Even if quorum is lost, MonsterFt fails closed (`REPAIR_NO_QUORUM`) and never commits silent corruption.
> - **Data Durability (No Unrecoverable Quorum Loss):**
>   - **7-Node Cluster (Recommended):** Exceeds **`1 in 100 Billion` (`1e-11`) cluster-years** out of the box even under **`2%–3% / yr` whole-server hardware AFR** (unmirrored single NVMe, persistent DIMM, CPU, PSU/NIC/motherboard) with manual `6–12 hr` serial swaps (**`1 in 9.4T–2.4T`** at `6 hr`, **`1 in 1.4T–337B`** at `12 hr`, **`1 in 190B`** at `24 hr` for `2%` AFR) — **no RAID-1 required** — and reaches **`1 in 75.3Q`–`675T`** against transient soft errors & disk bit-rot (from silent bit-flips down to 100% uncached media `UECC` / ECC `DUE`).
>   - **5-Node Cluster (High-Assurance):** Exceeds **`1 in 100 Billion` cluster-years** under DRAM-only (**`1 in 3.5T–221B`**) and under Full Hardware against silent or OS-page-cached corruption (**`1 in 405B–222B`**), while spanning **`1 in 41B–25.5B`** under library defaults when latent NVMe faults surface as uncached `SQLITE_IOERR_READ` / ECC `DUE` during donor inventory (tunable to **`1 in 100B`** at `8.0 MiB/s` scrubbing); sits at `1 in 30.0B–2.2B` for persistent CPU+DIMM (`6–24 hr`) and `1 in 1.8B–52M` for whole-server AFR (`6–24 hr`).
>   - **3-Node Cluster (Minimal):** Same **`> 14 nines`** integrity (`< 3e-15`); fails closed cleanly (`REPAIR_NO_QUORUM`) on simultaneous hardware loss (`1 in 1.0M` transient).
> - **Operational Availability (Uptime):** Follower faults, restarts, and rolling maintenance are masked online with zero write pause; leader elections (`~1.5 s`) and network blips govern uptime (typically 4–5 nines) without endangering data durability or integrity.

---

## 1. Headline Quantitative Summary (100 GiB `DB2`, Library Defaults, Rust Runtime, Hardened User Contract, 4-Core Pinning)

Library scrub defaults (`scrubPages = 4_096` = 16 MiB/step, `scrubIntervalCmd = 0`, `scrubIntervalMs = 4_000` = 4 s; `4.0 MiB/s` background read I/O; $T_{\text{scrub}} = 7.14\text{ hr}$; `repairTimeout = 3_600_000` = 60 min, `keepTarget = 400_000` / `keepTrigger = 410_000`). For software online repairs, we assume **90% of repair events are partial repairs (`5 min`, copying only the damaged 4 MiB group(s))** and **10% are full blank-disk rebuilds (`20–60 min`, copying all 100 GiB)**, using per-group (`1,024`-page) voting (`25,600` groups in 100 GiB); persistent hardware swaps use conservative **exponential serial** replacement (`MTTR_HW` = `6 / 12 / 24 hr`).

All headline rates are reported **per cluster-year** (the actual annual failure probability of one deployed $N$-node cluster):

| Metric (100 GiB `DB2`, library defaults, Full HW) | **7-Node Cluster (Primary)** | **5-Node Cluster** | **3-Node Cluster** |
| :--- | :--- | :--- | :--- |
| **Integrity: Silent Data Corruption (SDC)** | **`< 7e-15`** *(> 14 nines)* | **`< 5e-15`** *(> 14 nines)* | **`< 3e-15`** *(> 14 nines)* |
| **Durability — Transient Soft Errors & Disk Bit-Rot** *(90% partial / 10% full; silent/cached → 100% uncached UECC/DUE)* | **`1.33e-17`–`1.48e-15`** *(1 in 75.3Q–675T)* | **`2.47e-12`**–`3.92e-11` *(1 in 405B–25.5B)* | `9.59e-07` *(1 in 1.0M)* |
| **Durability — Persistent CPU + DIMM** *(`0.4%–0.6%/yr`, RAID-1 NVMe, `6 / 24 hr`)* | **`1 in 778T–335T`** (`6h`) / **`27.3T–9.6T`** (`24h`) | `1 in 30.0B–19.3B` (`6h`) / `4.2B–2.2B` (`24h`) | `1 in 867K–364K` |
| **Durability — Unmirrored NVMe + CPU + DIMM** *(`0.9%–1.6%/yr`, `6 / 24 hr`)* | **`1 in 94.2T–19.2T`** (`6h`) / **`2.4T–409B`** (`24h`) | `1 in 8.1B–2.9B` (`6h`) / `846M–251M` (`24h`) | `1 in 510K–110K` |
| **Durability — Whole-Server AFR** *(`2%–3%/yr`, `6 / 12 / 24 hr` serial)* | **`1 in 9.4T–2.4T`** (`6h`) / **`1.4T–337B`** (`12h`) / **`190B–45B`** (`24h`) | `1 in 1.8B–688M` (`6h`) / `145M–52M` (`24h`) | `1 in 247K–42.5K` |
| **Operational Availability** *(Leader elections, network/ops)* | Ops-bound *(typically 4–5 nines)* | Ops-bound *(typically 4–5 nines)* | Ops-bound *(typically 3–4 nines)* |

*(See §3.3 for the full 10 GiB / 100 GiB / 1 TiB transient sweep, `30 min` cloud auto-replacement, `12 hr` swap rows, and Cold `DB1` sensitivity. Under bounded/deterministic swap durations, 5-node persistent-hardware numbers tighten `2×` and 7-node tightens `6×`, bringing even `3% / yr` AFR at `24 hr` on 7-node to `~1 in 200B+`.)*

**Why Integrity ≠ Data Durability ≠ Operational Availability (and why 7 nodes stand on their own without RAID):**
- **Integrity (Safety — SDC):** **3-, 5-, and 7-node** clusters all exceed $10^{-11}$ / cluster-year by $> 3$ orders of magnitude under the independent-component fault model (excluding common-mode kernel, uncore, and shared-`.text` faults) with physical-core pinning.
- **Data Durability (`REPAIR_NO_QUORUM`) & Disk-Backed Advantage:**
  - **7-Node ($f = 3$)** tolerates 3 simultaneous host outages — clearing **`1 in 100B+`** even on bare unmirrored single NVMe drives (`1 in 94.2T–409B`) and full `2%–3% / yr` whole-server hardware AFR (`1 in 9.4T–190B` at `2%` AFR), while remaining virtually insensitive to online repair duration (`1 in 1.1Q` transient and `1 in 184B` at `2%` AFR `24 hr` even if 100% of repairs took 60 minutes).
  - **5-Node ($f = 2$)** gains a major boost from MonsterFt's **per-group repair voting** (`choose_db2_groups` votes independently across each of the `25,600` 4 MiB groups, with `donor.nominee` chaining any disagreeing survivor next) whenever a donor's latent fault is a silent bit-flip or masked by a clean page in the donor's OS page cache — shifting scaling from $\propto T_{\text{scrub}}^2$ to $\propto T_{\text{scrub}} \cdot T_{\text{repair}}$ (**`1 in 405B–222B`**). When an uncached NVMe `UECC` (`SQLITE_IOERR_READ`), ECC `DUE`, or metadata corruption aborts the donor's SQLite snapshot into `REPAIR_CORRUPT`, that voter drops out across all groups ($\propto T_{\text{scrub}}^2$), landing at **`1 in 26.8B–25.5B`** under `4.0 MiB/s` defaults (`~1 in 41B–38B` with ~60% OS page-cache residency on a 64 GiB host, and **`1 in 100B`** if scrubbed at `8.0 MiB/s`). During manual `6–24 hr` whole-server/NVMe swaps, raw quorum math ($60\lambda^3 T^2$) limits any 5-node cluster to 8–9 nines.
  - **Disk-backed nuance:** Because MonsterFt is disk-backed and 3-of-3 TMR fails closed on a bad CPU core or DIMM, a persistent CPU, DIMM, or chassis fault leaves the halted host's NVMe `DB2` **physically intact** on disk (the `MTTR_HW` figures above conservatively treat the halted host as offline for online-quorum continuity; migrating its intact NVMe volume recovers the replica). Only an unmirrored whole-drive NVMe death physically destroys a replica until replaced.
  - **3-Node ($f = 1$)** scales as $6\lambda^2 T_{\text{vuln}}$ and is mathematically bounded to $\sim 10^{-7}\text{–}10^{-6}$ / cluster-year when scrubbing multi-GiB disks (it halts *safely* via `REPAIR_NO_QUORUM`, never silently corrupting).
- **Operational Availability:** Follower faults and restarts incur no write pause; brief write pauses during leader elections (`~1.5 s`), host reboots, or rolling maintenance affect *uptime* (4–5 nines) without endangering *durability* or *integrity*. Scrubbing (`4_096p / 4_000 ms`) is strictly a **durability** control — it bounds how long latent silent corruption can sit undetected on disk or in page cache.

---

## 2. Hardened User Contract & Fault Boundaries

Achieving `< 5e-15` / cluster-year integrity assumes high-assurance callers enforce simple application-level protections that the library intentionally leaves to the application:

1. **Authenticated Command Inputs:** Every command payload carries an application-level checksum (≥ 64-bit recommended, e.g., XXH3-64 / BLAKE3), plus an application idempotency key for non-idempotent mutations. `apply()` verifies it and rejects corrupted (or duplicate) commands before mutating `DB2`.
   - *Closes:* `Gate` ingress payload corruption (`Client → Gate → wire.encodeFrame`) and duplicate submission — otherwise a $\sim 4 \times 10^{-7}$ / cluster-year Size-1 SDC cut-set on the active leader where all 3 Procs and all cluster nodes unanimously commit corrupted input bytes.
2. **Authenticated Command Outputs:** `apply()` embeds an application-level checksum (≥ 64-bit recommended, e.g., XXH3-64 / BLAKE3) bound to the caller's `(requestId, cmdSeq)` in its return value; callers of `append()` / `appendBatch()` — and any consumers of `GateEvent::Sync { outcomes }` — verify both the checksum and identity before trusting the result.
   - *Closes:* `Gate` egress payload corruption and `client_id` misrouting (`Gate → Client`) where no library verifier exists past `Gate`. For strict single-core isolation on egress, keep the output-CRC verifier **off Core 3** (e.g., on a remote client, sharing Core 0/1/2 with `procA`/`procB`/`procC`, or on a separate core; §5).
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
- **DRAM-Only Baseline:** $\lambda_{\text{DRAM}} = 1.0 \times 10^{-2}$ / server-year (1 in 100 server-years, matching [DRAM Errors in the Wild](https://research.google/pubs/dram-errors-in-the-wild-a-large-scale-field-study/)). On a dedicated database server whose `DB2` meets or exceeds host RAM (e.g., 100 GiB `DB2` on a 64 GiB host), we model **90% latent** (`0.0090` / yr hitting `DB2` OS page cache / `PCache`, caught by scrubbing) and **10% immediate** (`0.0010` / yr hitting active `Gate`/`Proc`/`Apply`/kernel memory, caught immediately on active execution) with **0% dropped**. Because *DRAM Errors in the Wild* showed that a large share of ECC DRAM UCEs are persistent DIMM hardware defects (beyond single-page faults retired by Linux `HWPOISON`), §3.3B explicitly models `30%–50%` persistent DIMMs alongside persistent CPU cores, unmirrored NVMe drive AFR, and whole-server hardware AFR.
- **Full-Hardware Profile:** Adds $\lambda_{\text{CPU-SDC}} = 1.0 \times 10^{-3}$ / server-year (1 in 1,000 server-years, mercurial-core field rate; 100% immediate under physical-core pinning) + $\lambda_{\text{disk}} = 1.0 \times 10^{-2}$ / server-year (1 in 100 server-years, silent storage/NVMe corruption; 95% latent `DB2` = `0.0095` / yr, with the remaining disk share hitting `DB1` covered separately by local 2-of-3 self-healing) $\implies \lambda_{\text{lat}} = 0.0185$ / yr, $\lambda_{\text{imm}} = 0.0020$ / yr. §3.3 evaluates both transient online-repair recovery and real-world persistent hardware-replacement windows (`MTTR_HW` = `30 min` cloud / `6 / 12 / 24 hr` manual).

### 3.2 Exact `DB2` Full Scrub Cycle Time $T_{\text{scrub}}$
Both `scrubCmdCount` and `scrubIntervalMs` reset after each scrub `SYNC`. With the library default `scrubIntervalCmd = 0`, scrubbing is purely time-driven (`scrubIntervalMs`), making scrub bandwidth, `PRAGMA shrink_memory` cadence, and $T_{\text{scrub}}$ completely predictable and independent of cluster traffic rate. For `DB2` page count $N = \lceil D / 4096 \rceil$, step size $S = \text{scrubPages}$, optional command interval $K = \text{scrubIntervalCmd}$, timer $\Delta t = \text{scrubIntervalMs}/1000$, command rate $\lambda_{\text{cmd}}$, and step latency $t_{\text{step}}$:

$$T_{\text{scrub}} = \left\lceil \frac{N}{S} \right\rceil \cdot \left[\min\!\left(\frac{K}{\lambda_{\text{cmd}}},\; \Delta t\right) + t_{\text{step}}\right]$$

| `DB2` Size & Profile | Scrub Config (`pages` / `cmd` / `ms`) | Background Read I/O | Full Sweep $T_{\text{scrub}}$ |
| :--- | :--- | ---: | ---: |
| **100 GiB** *(library defaults)* | `4_096` (16 MiB) / `0` / `4_000` (4 s) | `4.0 MiB/s` | **7.14 hr** |
| **10 GiB** *(library defaults)* | `4_096` (16 MiB) / `0` / `4_000` (4 s) | `4.0 MiB/s` | **42.9 min** |
| **10 GiB** *(low-I/O tuning)* | `2_048` (8 MiB) / `0` / `10_000` (10 s) | `0.8 MiB/s` | **3.56 hr** |
| **1 TiB** *(practical daily sweep)* | `16_384` (64 MiB) / `0` / `5_000` (5 s) | `12.8 MiB/s` | **22.98 hr** |
| **1 TiB** *(11-nines NVMe tuning)* | `16_384` (64 MiB) / `0` / `1_000` (1.0 s) | `64.0 MiB/s` | **4.78 hr** |

On every scrub, `Apply` executes `PRAGMA shrink_memory` (before `BEGIN IMMEDIATE` so Page 1 is unpinned and evicted alongside pages `2..=N`) to drop clean SQLite `PCache` pages, and on Linux additionally calls `posix_fadvise(..., POSIX_FADV_DONTNEED)` on page 1, the scrubbed `DB2` byte slice, and `DB2-wal` via SQLite's already-open `/proc/self/fd` descriptors (cached at `Apply::open` and verified in $O(1)$ by inode via `fstat` so POSIX `fcntl` locks are never dropped). On Linux, `finalize_repair` likewise flushes and calls `posix_fadvise(..., POSIX_FADV_DONTNEED)` on closed `DB1` and `DB2` (and `-wal`) files before final digest verification so newly installed pages are verified from storage media rather than the OS page cache.

### 3.3 Exact Per-Group CTMC Data Durability (`REPAIR_NO_QUORUM`)

#### A. Transient Soft Errors & Disk Bit-Rot Across 100 GiB, 10 GiB, and 1 TiB
Solved via an exact Continuous-Time Markov Chain over states $(l, r, \phi)$ ($l$ nodes with distinct-group latent corruption, $r$ fenced/repairing nodes, active repair phase $\phi \in \{\text{partial}, \text{full}\}$), modeling **parallel scrub detection** (rate $2l / T_{\text{scrub}}$), **serial leader-coordinated online repair** (quorum-voted `DB2` per `1,024`-page group with multi-node `RepairFetch` fallback and `donor.nominee` chaining; single-leader 3-Proc-TMR `DB1` donation; preserving the exact second-moment tail of mixed partial and full repair events), and **per-group repair voting** (absorbing when $r > f$, when $r = f$ and $l \ge 1$, or on a same-group latent collision across $G = \lceil D / 4\text{ MiB} \rceil$ groups). On **7-node clusters ($f = 3$)**, the 100 GiB default (90% of repairs partial / 10% full rebuilds) achieves **`1.33e-17`–`9.77e-17` (`1 in 75.3Q`–`10.2Q` cluster-years)** under silent per-group isolation and **`1.36e-15`–`1.48e-15` (`1 in 736T`–`675T`)** even if 100% of latent donor faults surface as uncached `SQLITE_IOERR_READ` / ECC `DUE` inventory aborts (`9.32e-16` silent / `2.89e-15` [`1 in 346T`] `UECC`/`DUE` at 100% 60-minute full rebuilds). All values below are **per cluster-year** (divide by $N$ for per-server-year):

| Scenario (Rust Runtime, `intervalCmd = 0`, 90% DRAM / 95% Disk Lat.) | Assumed Repair Event Mix & Duration | DRAM-Only: $N=3$ | **DRAM-Only: $N=5$** *(silent → 100% DUE)* | Full HW: $N=3$ | **Full HW: $N=5$** *(silent/cached)* | **Full HW: $N=5$** *(100% uncached UECC/DUE)* |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **100 GiB / Defaults** (`4_096p / 4s`, 4.0 MiB/s) | `90% partial (5m), 10% full (20m)` | `2.28e-07` | **`2.86e-13`–`4.31e-12`** *(3.5T–232B)* | `9.59e-07` | **`2.47e-12`** *(**1 in 405B**)* | `3.73e-11` *(1 in 26.8B)* |
| **100 GiB / Defaults** (`4_096p / 4s`, 4.0 MiB/s) | `90% partial (5m), 10% full (30m)` | `2.29e-07` | **`3.39e-13`–`4.36e-12`** *(3.0T–229B)* | `9.64e-07` | **`2.92e-12`** *(**1 in 342B**)* | `3.78e-11` *(1 in 26.5B)* |
| **100 GiB / Defaults** (`4_096p / 4s`, 4.0 MiB/s) | `90% partial (5m), 10% full (60m)` | `2.32e-07` | **`5.23e-13`–`4.52e-12`** *(1.9T–221B)* | `9.78e-07` | **`4.51e-12`** *(**1 in 222B**)* | `3.92e-11` *(1 in 25.5B)* |
| **100 GiB / Tuned 2× Scrub** (`4_096p / 2s`, 8.0 MiB/s) | `90% partial (5m), 10% full (20m)` | `1.17e-07` | **`1.50e-13`–`1.15e-12`** *(6.7T–869B)* | `4.95e-07` | **`1.29e-12`** *(**1 in 774B**)* | **`9.96e-12`** *(**1 in 100.4B**)* |
| **100 GiB / Defaults — All partial** (`4_096p / 4s`, 4.0 MiB/s) | `100% partial (5m)` | `2.26e-07` | **`2.15e-13`–`4.25e-12`** *(4.7T–236B)* | `9.52e-07` | **`1.86e-12`** *(1 in 539B)* | `3.68e-11` *(1 in 27.2B)* |
| **100 GiB / Defaults — All full stress** (`4_096p / 4s`, 4.0 MiB/s) | `100% full (20m)` | `2.43e-07` | **`9.25e-13`–`4.91e-12`** *(1.1T–204B)* | `1.02e-06` | **`7.99e-12`** *(1 in 125B)* | `4.25e-11` *(1 in 23.5B)* |
| **100 GiB / Defaults — All full stress** (`4_096p / 4s`, 4.0 MiB/s) | `100% full (30m)` | `2.54e-07` | **`1.45e-12`–`5.38e-12`** *(689B–186B)* | `1.07e-06` | `1.25e-11` *(1 in 80B)* | `4.65e-11` *(1 in 21.5B)* |
| **100 GiB / Defaults — All full stress** (`4_096p / 4s`, 4.0 MiB/s) | `100% full (60m)` | `2.89e-07` | **`3.29e-12`–`7.01e-12`** *(304B–143B)* | `1.22e-06` | `2.84e-11` *(1 in 35.2B)* | `6.06e-11` *(1 in 16.5B)* |
| **10 GiB / Low-I/O Tuned** (`2_048p / 10s`, 0.8 MiB/s — partial) | `60 s` | `1.11e-07` | **`2.11e-14`–`1.02e-12`** *(47.4T–976B)* | `4.67e-07` | **`1.82e-13`** *(1 in 5.5T)* | **`8.87e-12`** *(**1 in 113B**)* |
| **10 GiB / Defaults** (`4_096p / 4s`, 4.0 MiB/s — partial) | `60 s` | `2.32e-08` | **`4.41e-15`–`4.47e-14`** *(227T–22.4T)* | `9.76e-08` | **`3.81e-14`** *(1 in 26.3T)* | **`3.87e-13`** *(**1 in 2.6T**)* |
| **1 TiB / Practical Daily** (`16_384p / 5s`, 12.8 MiB/s — partial) | `60 min` | `7.77e-07` | **`8.87e-12`**–`5.02e-11` *(113B–19.9B)* | `3.27e-06` | `7.66e-11` *(1 in 13.1B)* | `4.34e-10` *(1 in 2.3B)* |
| **1 TiB / NVMe Tuned** (`16_384p / 1s`, 64.0 MiB/s — partial) | `30 min` | `1.82e-07` | **`1.04e-12`–`2.75e-12`** *(965B–363B)* | `7.65e-07` | **`8.95e-12`** *(1 in 112B)* | `2.38e-11` *(1 in 42.0B)* |

- **Silent / OS-cached per-group voting vs. uncached `UECC` / `DUE` inventory abort:** When a donor's latent fault is a silent ordinary-page bit-flip — or a latent NVMe media fault on a clean page still resident in the donor's Linux OS page cache (since donor `RepairImage::pin` reads through the OS page cache without `POSIX_FADV_DONTNEED`) — `RepairDb2::inventory` completes all groups and isolates the disagreement to 1 of $G$ groups. When an uncached media `UECC` (`EIO` → `SQLITE_IOERR_READ`), an ECC DRAM `DUE`, or header/freelist metadata damage is encountered during `RepairDb2::inventory`, SQLite rolls back the donor's `BEGIN` snapshot and `RepairEngine` promotes that voter to `REPAIR_CORRUPT`. Real-world 5-node Full-Hardware behavior lies between those two bounds (`~1 in 41B` at 40% uncached on a 64 GiB RAM / 100 GiB `DB2` host under `4.0 MiB/s` defaults, and **`>= 1 in 100B`** even at 100% uncached `UECC`/`DUE` at `8.0 MiB/s`), whereas 7-node clears `1 in 100B` by `> 340×`–`7,300×` across both bounds.
- **100 GiB partial vs. full rebuild note:** Partial repair (the dominant single-page hardware-fault case, transferring only the affected 4 MiB group(s) with quorum-manifest `XXH3-128` verification on finalize) completes in `~3.0–3.4 min` (`idle` `2.95 min`, `active-localized` at `~9,200 CMD/s` `3.37 min`; modeled conservatively at **`5 min`**). Under synthetic uniform-random writes across all 26.1M rows, `active-uniform` completes in `8.1–19.7 min` depending on dirty-group fraction (`8.13 min` at `6,030 CMD/s` / `1,897` dirty groups; `19.65 min` at `11,739` dirty groups; modeled at **`20–30 min`**). Blank-disk full rebuilds (`full = true`, transferring all `25,601` groups) complete in `11.2 min` (`206.7 MiB/s`) for `idle-full` (modeled at **`20 min`**) and `36.3 min` (`55.2 MiB/s`, `0` failed batches across `6.84M` live uniform-random commands) for `active-uniform-full` (modeled conservatively at **`60 min`**). The library defaults (`repairTimeout = 3_600_000` = 60 min, `keepTarget = 400_000` / `keepTrigger = 410_000` = `33.3 min` at `10,000 CMD/s` localized and `~75–150 min` at uniform-random throughput) cover all four regimes in one pass, while background `PASSIVE` WAL checkpointing (`FT_WAL_CHECKPOINT_MS`) drains post-repair donor WALs without stalling `Apply` or `Proc`. Assuming 90% of repair events are partial and 10% are full rebuilds, `4_096p / 4_000 ms` (`4.0 MiB/s`) lands at **`1 in 405B`–`222B`** (silent/cached) to **`1 in 26.8B`–`25.5B`** (100% uncached `UECC`/`DUE`) on 5-node and **`1 in 75.3Q`–`10.2Q`** (silent/cached) to **`1 in 736T`–`675T`** (100% uncached `UECC`/`DUE`) on 7-node.
- **10 GiB sizing note:** Using the gentle low-I/O config (`2_048p / 10s`, `0.8 MiB/s`) keeps `PRAGMA shrink_memory` at a 10 s cadence while reaching `1 in 5.5T` (`1 in 113B` at 100% uncached `UECC`/`DUE`) cluster-years. Leaving the 100 GiB defaults untouched reaches `1 in 26.3T` (`1 in 2.6T` at 100% uncached `UECC`/`DUE`) cluster-years.
- **1 TiB sizing note:** At practical `12.8 MiB/s` daily scrubbing (`16_384p / 5s`, partial $T_{\text{repair}} = 60\text{ min}$), a 5-node 1 TiB cluster reaches `1 in 113B`–`19.9B` under DRAM-only and `1 in 13.1B`–`2.3B` under Full Hardware. Dedicated NVMe deployments that budget `64 MiB/s` for background scrubbing (`16_384p / 1s`, $T_{\text{scrub}} = 4.78\text{ hr}$, `30 min` partial) bring a 1 TiB Full-Hardware 5-node cluster to `8.95e-12` (`1 in 112B`) silent / `2.38e-11` (`1 in 42.0B`) at 100% uncached `UECC`/`DUE` (and `1 in 6.8Q`–`1.4Q` on 7-node). Full 1 TiB blank-disk rebuilds require multi-hour `repairTimeout` and retention tuning.

#### B. Real-World Persistent Hardware Faults (`MTTR_HW` Serial Host & Drive Replacement, 100 GiB Defaults)
Any persistent hardware fault that keeps a node offline — a defective CPU core (`0.1% / yr`), a persistent bad DIMM (`30%–50%` of ECC DRAM UCEs → `0.4%–0.6% / yr` combined with CPU), an unmirrored whole-drive NVMe failure (`0.5%–1.0% / yr` AFR), or a whole-server failure (`2%–3% / yr` NVMe + DIMM + CPU + PSU/NIC/motherboard) — removes that host from online quorum until replaced (`MTTR_HW`). Solved with the exact rational CTMC (`4_096p / 4s`, $T_{\text{scrub}} = 7.14\text{ hr}$, assuming 90% of online repair events are partial and 10% are full rebuilds, strict **serial** hardware replacement; non-double-counted persistent DIMMs carved out of the `1% / yr` ECC DRAM rate):

| Persistent Hardware Maintenance Profile *(100 GiB Defaults, serial swap)* | `MTTR_HW` | **7-Node Cluster** *(clus-yr)* | **5-Node Cluster** *(clus-yr)* | **3-Node Cluster** *(clus-yr)* |
| :--- | :---: | :--- | :--- | :--- |
| **Persistent CPU Core Only** *(`0.1%/yr`, RAID-1 NVMe)* | `6 / 12 / 24 hr` | **`1 in 9.7Q`** / **`2.8Q`** / **`684T`** | **`1 in 106B`** / `56.3B` / `26.5B` | `1 in 960K` / `889K` / `773K` |
| **Persistent CPU + DIMM** *(`0.4%–0.6%/yr`, RAID-1 NVMe)* | `6 hr` | **`1 in 778T–335T`** | `1 in 30.0B–19.3B` | `1 in 867K–814K` |
| **Persistent CPU + DIMM** *(`0.4%–0.6%/yr`, RAID-1 NVMe)* | `12 hr` | **`1 in 156T–60.4T`** | `1 in 12.0B–6.9B` | `1 in 671K–577K` |
| **Persistent CPU + DIMM** *(`0.4%–0.6%/yr`, RAID-1 NVMe)* | `24 hr` | **`1 in 27.3T–9.6T`** | `1 in 4.2B–2.2B` | `1 in 462K–364K` |
| **Unmirrored NVMe + CPU + DIMM** *(`0.9%–1.6%/yr`)* | `30 min` *(cloud)* | **`1 in 15.5Q–5.6Q`** | **`1 in 129B`** – `75.1B` | `1 in 913K–804K` |
| **Unmirrored NVMe + CPU + DIMM** *(`0.9%–1.6%/yr`)* | `6 hr` | **`1 in 94.2T–19.2T`** | `1 in 8.1B–2.9B` | `1 in 510K–325K` |
| **Unmirrored NVMe + CPU + DIMM** *(`0.9%–1.6%/yr`)* | `12 hr` | **`1 in 16.1T–2.9T`** | `1 in 2.8B–895M` | `1 in 345K–197K` |
| **Unmirrored NVMe + CPU + DIMM** *(`0.9%–1.6%/yr`)* | `24 hr` | **`1 in 2.4T–409B`** | `1 in 846M–251M` | `1 in 209K–110K` |
| **Whole-Server AFR** *(`2%–3%/yr`, NVMe+DIMM+CPU+chassis)* | `6 hr` | **`1 in 9.4T–2.4T`** | `1 in 1.8B–688M` | `1 in 247K–142K` |
| **Whole-Server AFR** *(`2%–3%/yr`, NVMe+DIMM+CPU+chassis)* | `12 hr` | **`1 in 1.4T–337B`** | `1 in 529M–194M` | `1 in 145K–80K` |
| **Whole-Server AFR** *(`2%–3%/yr`, NVMe+DIMM+CPU+chassis)* | `24 hr` | **`1 in 190B`** (`2%`) / `45.0B` (`3%`) | `1 in 145M–51.8M` | `1 in 80K–42.5K` |

*(Notes: (1) Under bounded/deterministic hardware-swap durations rather than memoryless exponential serial swaps, 5-node persistent-hardware risk is `2×` tighter and 7-node is `6×` tighter — bringing even `3% / yr` whole-server AFR at `24 hr` on 7-node to `~1 in 200B+`. (2) On a persistent CPU, DIMM, or chassis fault, 3-of-3 TMR fails closed without corrupting disk, so the halted host's NVMe `DB2` remains physically intact and recoverable by migrating its volume; only an unmirrored whole-drive NVMe failure destroys the local replica until replaced. (3) On 7-node, even relaxing `scrubIntervalMs` to `8_000 ms` (`2.0 MiB/s`) keeps `2%` AFR `6 / 12 / 24 hr` at `1 in 7.2T / 1.2T / 173B` (5-node transient becomes `1 in 208B` silent / `1 in 6.9B` uncached `UECC`). Under 100% uncached `UECC`/`DUE` inventory aborts at `4.0 MiB/s` defaults, 7-node §3.3B rows remain `1 in 563T` (`0.1% CPU 6h`), `1 in 751T` (`0.9% 30m`), and `1 in 69.5T` (`0.9% 6h`), while the two transient-dominated 5-node rows (`0.1% CPU 6h` `1 in 106B` and `0.9% 30m` `1 in 129B`) shift to `1 in 22.5B` and `1 in 25.4B` (`6–24 hr` NVMe/server-swap rows are persistent-MTTR-dominated and move by `< 20%`).)*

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

## 5. 4-Physical-Core CPU Pinning (Linux)

### Why It Is Required for Full-Hardware $10^{-11}$
- Under a deterministic single-core CPU defect ("mercurial core" — defective ALU/SIMD/branch-predictor/L1 on one physical core), if `procA`, `procB`, and `procC` can be scheduled onto the same defective physical core, *every* deterministic protocol path loses 3-Proc TMR independence (Raft elections, `matchIndex` commitment, log matching, `XXH3-128`, `MonsterEngine`, and `DB1` writes). Similarly, if `Gate` can share a defective core with `procA` and `Apply`, the single core covers the leader's local `ClientReply` comparison (`procA` vs. `procB`/`procC` at `Gate`). Without physical-core pinning, silent deterministic single-core CPU faults limit a cluster to roughly $\sim 10^{-5}$ / cluster-year under Full Hardware regardless of cluster size.
- Pinning `procA`, `procB`, `procC`, and `Gate` onto **4 distinct physical cores** (never SMT/Hyper-Threading siblings sharing a physical core; `Apply` may share a `Proc` core or take a separate core because remote quorum `SYNC` always cross-checks `Apply`) guarantees:
  - At most **1** `Proc` runs on any defective core — preserving **100%** runtime fail-stop detection at `Gate` (3-of-3 split checksum) and **100%** safe local 2-of-3 `DB1` healing on restart.
  - `Gate` never shares a defective core with any `Proc`, keeping the local `ClientReply` TMR check independent even if `Apply` and one `Proc` share a core.
- **Keeping the output-CRC verifier off Core 3:** For strict single-core isolation on egress, do not share `Gate`'s core (Core 3) with the caller's output-CRC verification — run the output-CRC consumer on a remote client, on a separate core, or sharing Core 0/1/2 with `procA`/`procB`/`procC`.
- **Eliminating shared userspace `.text` DRAM frames:** On Linux, running `procA`, `procB`, and `procC` from the same binary inode maps their read-only `.text`/`.rodata` pages to the same physical DRAM frames. For high-assurance deployments, deploy `procA`, `procB`, and `procC` as **3 separate binary copies on disk (distinct inodes)** — ideally statically linked (e.g., `musl`) — so a single userspace code-page DRAM flip cannot affect all 3 Procs identically. (Common-mode Linux kernel and CPU uncore/L3/memory-controller faults remain outside the independent-component fault model.)

### Operator Configuration (Outside the Library)
- Because MonsterFt runs `Gate`, `procA`/`procB`/`procC`, and `Apply` as separate OS processes launched by the operator or supervisor, Linux scheduler controls handle CPU affinity cleanly outside the library (avoiding platform-specific topology code and container cgroup conflicts; macOS and non-Linux dev setups simply skip pinning).
- **1. Pick 4 distinct physical cores (`(SOCKET, CORE)` pairs):**
  ```sh
  lscpu -e=CPU,SOCKET,CORE,ONLINE
  # Or inspect sysfs directly:
  grep -H . /sys/devices/system/cpu/cpu*/topology/{physical_package_id,core_id}
  ```
  - On non-SMT hosts (e.g., AWS Graviton / `c8g` ARM64), each logical CPU is a distinct physical core (e.g., `0`, `1`, `2`, `3`).
  - On x86_64 hosts with SMT/Hyper-Threading enabled, two logical CPUs share one `(SOCKET, CORE)` — pick one CPU from each of 4 **different** physical `CORE`s (never sibling threads of the same core).
- **2. Pin `procA`, `procB`, `procC`, and `Gate` at launch (or via `sched_setaffinity`):**
  - Wrap `procA`, `procB`, `procC`, and `Gate` with `taskset -c <cpu>` in your `Supervisor` `ChildSpec` or service launcher:
    ```sh
    taskset -c 0 /path/to/procA ...
    taskset -c 1 /path/to/procB ...
    taskset -c 2 /path/to/procC ...
    taskset -c 3 /path/to/gate ...
    ```
  - Alternatively, call `sched_setaffinity(0, ...)` (e.g., via `libc` or the `core_affinity` crate) early in `procA` / `procB` / `procC` / `Gate` `main()`, or combine container/cgroup `cpuset.cpus` (or systemd `CPUAffinity=`) with per-child `taskset`.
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
| **DB2 Scrub Cache Bypass** | `PRAGMA shrink_memory` (no custom native addon) | `PRAGMA shrink_memory` + Linux `posix_fadvise(POSIX_FADV_DONTNEED)` on scrub (via startup-cached `/proc/self/fd` descriptors) and before `finalize_repair` validation | **Rust** |
| **Wire Decoding** | `msgpackr` lacks `MAX_DEPTH` & pre-allocates `array32` ([doc/WIRE.md](doc/WIRE.md)) | `rmp_serde` enforces `MAX_DEPTH = 128`, caps pre-alloc, incremental encode bound | **Rust** |
| **Fatal Error & Storage Close Ordering** | Clean (`close` → best-effort `ERR` → `on_error`) | Full parity (`close` → best-effort `ERR` → `on_error`) | Tie |
| **Repair Deadlines & Clock** | Monotonic `Gate` clock (`hrtime.bigint()`); wall-clock `Date.now()` in repair deadlines | Monotonic `tokio::time::Instant` everywhere + checked integer math | **Rust** |
