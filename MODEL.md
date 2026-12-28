# MonsterFt Reliability & Fault-Tolerance Analysis

> **5-Node, 7-Node & 3-Node Rust Verdict (100 GiB `DB2`, Library Defaults, 3-Physical-Core CPU Pinning):**
> MonsterFt separates **Integrity (Safety)** and **Data Durability** from **Operational Availability**:
> - **Integrity (No Silent Data Corruption):**
>   - **Common-mode Linux kernel + CPU uncore/L3/memory-controller (`IMC`) faults in scope:** **`<= 1e-8` / cluster-year (`1 in 100 Million`)** across 5-, 7-, and 3-node clusters (see §3.1 for the residual leader cut-set).
>   - **Independent-component faults only:** **`< 5e-15` / cluster-year** (`> 14 nines`; `< 1e-15` / server-year).
> - **Data Durability (No Unrecoverable Quorum Loss):**
>   - **5-Node Cluster (Recommended):** Clears **`1 in 100 Million` cluster-years** on unmirrored single NVMe drives across both transient faults (**`1 in 405B–25.5B`**) and whole-server annualized failure rate (**`AFR`**: **`1 in 1.8B–194M`** at `6–12 hr` swaps; **`1 in 145M`** at `24 hr`, `2%` `AFR`).
>   - **7-Node Cluster:** Clears **`1 in 100 Billion` cluster-years** across transient faults (**`1 in 75.3Q–675T`**) and `2%` whole-server AFR (**`1 in 9.4T–190B`** at `6–24 hr` swaps).
>   - **3-Node Cluster (Minimal):** Fails closed cleanly (`REPAIR_NO_QUORUM`) on simultaneous loss (`1 in 1.0M` transient).
> - **Operational Availability:** Follower faults, restarts, and online repairs do not pause writes; leader elections (`~1.5 s`) and network/ops govern uptime (typically 4–5 nines).

---

## 1. Headline Summary (100 GiB `DB2`, Library Defaults, Rust Runtime)

Library defaults (`DB1`: Raft log and metadata; `DB2`: application SQLite DB): `scrub.pages = 4_096` (16 MiB/step), `scrub.interval = 4_000 ms` (`4.0 MiB/s`, $T_{\text{scrub}} = 7.14\text{ hr}$), `repair.timeout = 3_600_000 ms`, `keep.target = 400_000` / `keep.trigger = 410_000`. Online repairs assume **90% partial** (copying only the mismatched 4 MiB group(s), ~3–5 min) and **10% full** (copying all 100 GiB for blank-disk or unrecoverable metadata faults, ~11–36 min). All rates below are **per cluster-year** (divide by $N$ for per-server-year):

| Metric (100 GiB `DB2`, Full HW) | **5-Node Cluster (Recommended)** | **7-Node Cluster** | **3-Node Cluster** |
| :--- | :--- | :--- | :--- |
| **Integrity: SDC** *(with kernel + uncore/L3/IMC)* | **`<= 1e-8`** *(1 in 100M)* | **`<= 1e-8`** *(1 in 100M)* | **`<= 1e-8`** *(1 in 100M)* |
| **Integrity: SDC** *(independent components only)* | **`< 5e-15`** *(> 14 nines)* | **`< 7e-15`** *(> 14 nines)* | **`< 3e-15`** *(> 14 nines)* |
| **Durability — Transient Soft Errors & Disk Bit-Rot** *(90% partial / 10% full; silent/cached → 100% uncached disk/DRAM read errors, `UECC`/`DUE`)* | **`1 in 405B–25.5B`** | **`1 in 75.3Q–675T`** | `1 in 1.0M` |
| **Durability — Persistent CPU + DIMM** *(`0.4%–0.6%/yr`, RAID-1 NVMe, `6 / 24 hr`)* | **`1 in 30.0B–19.3B`** (`6h`) / **`4.2B–2.2B`** (`24h`) | **`1 in 778T–335T`** (`6h`) / **`27.3T–9.6T`** (`24h`) | `1 in 867K–364K` |
| **Durability — Unmirrored NVMe + CPU + DIMM** *(`0.9%–1.6%/yr`, `6 / 24 hr`)* | **`1 in 8.1B–2.9B`** (`6h`) / **`846M–251M`** (`24h`) | **`1 in 94.2T–19.2T`** (`6h`) / **`2.4T–409B`** (`24h`) | `1 in 510K–110K` |
| **Durability — Whole-Server AFR** *(`2%–3%/yr`, `6 / 12 / 24 hr` serial)* | **`1 in 1.8B–688M`** (`6h`) / **`529M–194M`** (`12h`) / **`145M–52M`** (`24h`) | **`1 in 9.4T–2.4T`** (`6h`) / **`1.4T–337B`** (`12h`) / **`190B–45B`** (`24h`) | `1 in 247K–42.5K` |

*5-node clears `1 in 100M` without RAID-1 for `6–12 hr` swaps (and `24 hr` at `2%` AFR). On a persistent CPU, DIMM, or chassis fault, 2-Proc DMR fails closed leaving the halted host's NVMe `DB2` intact; only an unmirrored whole-drive NVMe death destroys the local replica until replaced.*

---

## 2. Hardened User Contract & Fault Boundaries

```mermaid
flowchart LR
    Client["Client / Consumer\n(Checks Output CRC)"]
    Gate["Gate (Core 2)\nOrders inputs, verifies ProcB hash,\nforwards raw Apply frames,\nmonotonic bounded timems"]
    PA["ProcA (Core 0, DB1a)\nEmits Payload"]
    PB["ProcB (Core 1, DB1b)\nEmits Full XXH3-128"]
    Apply["Apply (DB2)\nChecks Input CRC, holds tx until SYNC,\ncache-bypassing DB2 scrub"]
    Peers["Remote Cluster Nodes\n8-byte checksummed TCP header,\nverify XXH3-128,\nquorum SYNC + sync_agrees"]

    Client -- "App-checksummed CMD" --> Gate
    Gate -- "encodeFrame" --> PA & PB
    PA & PB -- "Payload + XXH3-128" --> Gate
    Gate -- "framePayload(A, B)" --> Peers & Apply
    Apply -- "Raw verified frame" --> Gate
    Gate -- "Verified by consumer\noutput CRC" --> Client
```

High-assurance callers enforce these application-level checks:

1. **Authenticated command inputs:** Include a checksum (≥ 64-bit, e.g., XXH3-64 / BLAKE3) and idempotency key in every command; `apply()` verifies and rejects bad payloads before mutating `DB2`. Closes `Gate` ingress corruption.
2. **Authenticated command outputs:** Embed a checksum bound to `(requestId, cmdSeq)` in `apply()` return values; callers verify it before trusting `append()` / `appendBatch()` results or `GateEvent::Sync { outcomes }`. Closes `Gate` egress corruption. Keep the verifier off `Gate`'s core (Core 2) for single-core isolation.
3. **Schema & callback hygiene:** Declare an explicit `PRIMARY KEY` on every replicated `DB2` table, keep `quorum` identical across nodes, and follow the `db.is_autocommit()` / `db.isTransaction` guidance in [PRODUCTION.md](PRODUCTION.md#4-final-notes).

- **`Gate` control-flow & `RepairTarget`:** Neither is duplicated, yet both remain Size-2 for silent corruption under independent component faults: skipping the `ProcA`/`ProcB` hash check still requires a faulty `ProcA`, and `RepairTarget` verifies quorum-voted `DB2` hashes plus `DB1` hash-chain integrity before post-repair `SYNC`/scrub resumes.
- **Held-open `DB2` commits:** `Apply` holds each command's `DB2` transaction open until `SYNC` commits and agrees with local execution, rolling back cleanly on disagreement or lost quorum.

---

## 3. Quantitative Reliability Model

### 3.1 Fault Profiles & Common-Mode Scope
Rates are per physical server-year (Linux Rust runtime):
- **DRAM-Only:** $\lambda_{\text{DRAM}} = 1.0 \times 10^{-2}$/yr ([DRAM Errors in the Wild](https://research.google/pubs/dram-errors-in-the-wild-a-large-scale-field-study/)), modeled as 90% latent (`DB2` cache) and 10% immediate (active process memory). Persistent bad DIMMs (`30%–50%` of ECC UCEs) are carved out in §3.3B without double-counting.
- **Full-Hardware:** Adds $\lambda_{\text{CPU-SDC}} = 1.0 \times 10^{-3}$/yr (100% immediate under 3-core pinning) and $\lambda_{\text{disk}} = 1.0 \times 10^{-2}$/yr (95% latent `DB2`; `DB1` covered by 2-Proc self-healing and `Db1Scrubber`) $\implies \lambda_{\text{lat}} = 0.0185$/yr, $\lambda_{\text{imm}} = 0.0020$/yr.
- **Common-Mode Single-Host Faults (Linux kernel + CPU uncore/L3/IMC):**
  - *Durability:* Equivalent to a single-host outage and already absorbed by §3.3B `Whole-Server AFR` (`2%–3%/yr`).
  - *Integrity:* Any compromised follower is rejected by quorum `SYNC`, `DB2` scrub, `DB1` hash chaining, and `XXH3-128` wire framing. On the leader, input/output/wire/disk/`Apply` faults are likewise caught by the hardened user contract, honest followers' `monster_outcome` voting, and hash chaining.
  - *Residual Size-1 cut-set:* A common-mode fault on the **leader** that corrupts protocol/quorum state in *both* `ProcA` and `ProcB` identically could theoretically forge `Entry::Sync`, advance `commit_seq` prematurely, or equivocate on uncommitted entries (closing this structurally requires cryptographic quorum proofs / BFT). Because uncore/L3/IMC carries ECC/Chipkill (`~1e-5–1e-4`/yr silent SDC) and non-crashing silent kernel corruption (`~1e-4–1e-3`/yr) almost always crashes or fails `XXH3-128`/msgpack/hash-chain/`sync_agrees` checks ($p_{\text{escape}} \le 10^{-4}\text{–}10^{-3}$), the conservative accidental-fault bound is **`<= 1e-8` / cluster-year (`1 in 100M`)**.

### 3.2 Scrub Cycle Time $T_{\text{scrub}}$
Scrubbing is purely time-driven (`scrub.interval`), resetting after each scrub `SYNC`:

$$T_{\text{scrub}} = \left\lceil \frac{N}{S} \right\rceil \cdot \left(\Delta t + t_{\text{step}}\right)$$

Where $N$ is the `DB2` page count, $S$ is `scrub.pages`, $\Delta t$ is `scrub.interval`, and $t_{\text{step}}$ is the step latency.

| `DB2` Size & Profile | Scrub Config (`pages` / `interval`) | Background Read I/O | Full Sweep $T_{\text{scrub}}$ |
| :--- | :--- | ---: | ---: |
| **100 GiB** *(library defaults)* | `4_096` (16 MiB) / `4_000 ms` | `4.0 MiB/s` | **7.14 hr** |
| **10 GiB** *(library defaults)* | `4_096` (16 MiB) / `4_000 ms` | `4.0 MiB/s` | **42.9 min** |
| **10 GiB** *(low-I/O tuning)* | `2_048` (8 MiB) / `10_000 ms` | `0.8 MiB/s` | **3.56 hr** |
| **1 TiB** *(daily sweep)* | `16_384` (64 MiB) / `5_000 ms` | `12.8 MiB/s` | **22.98 hr** |
| **1 TiB** *(NVMe tuned)* | `16_384` (64 MiB) / `1_000 ms` | `64.0 MiB/s` | **4.78 hr** |

On Rust/Linux, `DB2` scrubs drop clean cache via `PRAGMA shrink_memory` and range-scoped `posix_fadvise(POSIX_FADV_DONTNEED)` on SQLite's open descriptors; `Db1Scrubber` mirrors the same sweep pace for `DB1` using `PRAGMA shrink_memory` per step and `POSIX_FADV_DONTNEED` at the start of each cycle.

### 3.3 Exact Per-Group Continuous-Time Markov Chain (`CTMC`) Data Durability (`REPAIR_NO_QUORUM`)

#### A. Transient Soft Errors & Disk Bit-Rot
Exact `CTMC` over $(l, r, \phi)$ ($l$ latent-fault nodes, $r$ repairing nodes, repair phase $\phi \in \{\text{partial}, \text{full}\}$) modeling parallel scrub detection ($2l / T_{\text{scrub}}$), serial leader-coordinated online repair (quorum-voted `DB2` per `1,024`-page group with `RepairFetch` fallback and `donor.nominee` chaining; hash-chained `DB1` log-slice donation), and per-group isolation across $G = \lceil D / 4\text{ MiB} \rceil$ groups. All values are **per cluster-year**:

| Scenario (Rust, 90% DRAM / 95% Disk Lat.) | Repair Mix & Duration | **5-Node: Full HW** *(silent/cached)* | **5-Node: Full HW** *(100% UECC/DUE)* | **5-Node: DRAM-Only** *(silent → DUE)* | **3-Node: Full HW** |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **100 GiB / Defaults** (`4_096p / 4s`, 4.0 MiB/s) | `90% partial (5m), 10% full (20m)` | **`2.47e-12`** *(1 in 405B)* | `3.73e-11` *(1 in 26.8B)* | **`2.86e-13`–`4.31e-12`** *(3.5T–232B)* | `9.59e-07` *(1 in 1.0M)* |
| **100 GiB / Defaults** (`4_096p / 4s`, 4.0 MiB/s) | `90% partial (5m), 10% full (30m)` | **`2.92e-12`** *(1 in 342B)* | `3.78e-11` *(1 in 26.5B)* | **`3.39e-13`–`4.36e-12`** *(3.0T–229B)* | `9.64e-07` *(1 in 1.0M)* |
| **100 GiB / Defaults** (`4_096p / 4s`, 4.0 MiB/s) | `90% partial (5m), 10% full (60m)` | **`4.51e-12`** *(1 in 222B)* | `3.92e-11` *(1 in 25.5B)* | **`5.23e-13`–`4.52e-12`** *(1.9T–221B)* | `9.78e-07` *(1 in 1.0M)* |
| **100 GiB / 2× Scrub** (`4_096p / 2s`, 8.0 MiB/s) | `90% partial (5m), 10% full (20m)` | **`1.29e-12`** *(1 in 774B)* | **`9.96e-12`** *(1 in 100.4B)* | **`1.50e-13`–`1.15e-12`** *(6.7T–869B)* | `4.95e-07` *(1 in 2.0M)* |
| **100 GiB / All partial** (`4_096p / 4s`) | `100% partial (5m)` | **`1.86e-12`** *(1 in 539B)* | `3.68e-11` *(1 in 27.2B)* | **`2.15e-13`–`4.25e-12`** *(4.7T–236B)* | `9.52e-07` *(1 in 1.1M)* |
| **100 GiB / All full** (`4_096p / 4s`) | `100% full (20m)` | **`7.99e-12`** *(1 in 125B)* | `4.25e-11` *(1 in 23.5B)* | **`9.25e-13`–`4.91e-12`** *(1.1T–204B)* | `1.02e-06` *(1 in 980K)* |
| **100 GiB / All full** (`4_096p / 4s`) | `100% full (30m)` | `1.25e-11` *(1 in 80B)* | `4.65e-11` *(1 in 21.5B)* | **`1.45e-12`–`5.38e-12`** *(689B–186B)* | `1.07e-06` *(1 in 935K)* |
| **100 GiB / All full** (`4_096p / 4s`) | `100% full (60m)` | `2.84e-11` *(1 in 35.2B)* | `6.06e-11` *(1 in 16.5B)* | **`3.29e-12`–`7.01e-12`** *(304B–143B)* | `1.22e-06` *(1 in 820K)* |
| **10 GiB / Low-I/O** (`2_048p / 10s`, 0.8 MiB/s) | `60 s` partial | **`1.82e-13`** *(1 in 5.5T)* | **`8.87e-12`** *(1 in 113B)* | **`2.11e-14`–`1.02e-12`** *(47.4T–976B)* | `4.67e-07` *(1 in 2.1M)* |
| **10 GiB / Defaults** (`4_096p / 4s`, 4.0 MiB/s) | `60 s` partial | **`3.81e-14`** *(1 in 26.3T)* | **`3.87e-13`** *(1 in 2.6T)* | **`4.41e-15`–`4.47e-14`** *(227T–22.4T)* | `9.76e-08` *(1 in 10.2M)* |
| **1 TiB / Daily** (`16_384p / 5s`, 12.8 MiB/s) | `60 min` partial | `7.66e-11` *(1 in 13.1B)* | `4.34e-10` *(1 in 2.3B)* | **`8.87e-12`–`5.02e-11`** *(113B–19.9B)* | `3.27e-06` *(1 in 306K)* |
| **1 TiB / NVMe** (`16_384p / 1s`, 64.0 MiB/s) | `30 min` partial | **`8.95e-12`** *(1 in 112B)* | `2.38e-11` *(1 in 42.0B)* | **`1.04e-12`–`2.75e-12`** *(965B–363B)* | `7.65e-07` *(1 in 1.3M)* |

- **7-node defaults (100 GiB, 90% partial / 10% full):** **`1.33e-17`–`9.77e-17`** (`1 in 75.3Q–10.2Q`) silent/cached and **`1.36e-15`–`1.48e-15`** (`1 in 736T–675T`) at 100% uncached `UECC`/`DUE` (`1 in 346T` at 100% 60m full rebuilds).
- **Silent/cached vs. uncached `UECC`/`DUE`:** Donor `RepairDb2::inventory` reads through the OS page cache, isolating silent ordinary-page flips (and cached media faults) to 1 of $G$ groups. Uncached `EIO` / `DUE` aborts the donor snapshot to `REPAIR_CORRUPT`, losing that voter across all groups. A silent flip in a donor's clean OS page cache during inventory is outvoted on 5/7-node (retried/aborted on 3-node).
- **Measured 100 GiB repair times:** `idle` partial `2.95 min`, `active-localized` (`~9,200 CMD/s`) `3.37 min` (modeled at `5 min`); `active-uniform` `8.1–19.7 min` (modeled at `20–30 min`); `idle-full` `11.2 min` (`206.7 MiB/s`, modeled at `20 min`); `active-uniform-full` `36.3 min` (`55.2 MiB/s`, modeled at `60 min`).

#### B. Persistent Hardware Faults (Hardware Replacement Time `MTTR_HW`, Serial Replacement, 100 GiB Defaults)

| Persistent Hardware Profile *(serial swap)* | `MTTR_HW` | **5-Node Cluster** *(clus-yr)* | **7-Node Cluster** *(clus-yr)* | **3-Node Cluster** *(clus-yr)* |
| :--- | :---: | :--- | :--- | :--- |
| **Persistent CPU Core** *(`0.1%/yr`, RAID-1 NVMe)* | `6 / 12 / 24 hr` | **`1 in 106B`** / `56.3B` / `26.5B` | **`1 in 9.7Q`** / **`2.8Q`** / **`684T`** | `1 in 960K` / `889K` / `773K` |
| **Persistent CPU + DIMM** *(`0.4%–0.6%/yr`, RAID-1)* | `6 hr` | `1 in 30.0B–19.3B` | **`1 in 778T–335T`** | `1 in 867K–814K` |
| **Persistent CPU + DIMM** *(`0.4%–0.6%/yr`, RAID-1)* | `12 hr` | `1 in 12.0B–6.9B` | **`1 in 156T–60.4T`** | `1 in 671K–577K` |
| **Persistent CPU + DIMM** *(`0.4%–0.6%/yr`, RAID-1)* | `24 hr` | `1 in 4.2B–2.2B` | **`1 in 27.3T–9.6T`** | `1 in 462K–364K` |
| **Unmirrored NVMe + CPU + DIMM** *(`0.9%–1.6%/yr`)* | `30 min` *(cloud)* | **`1 in 129B`** – `75.1B` | **`1 in 15.5Q–5.6Q`** | `1 in 913K–804K` |
| **Unmirrored NVMe + CPU + DIMM** *(`0.9%–1.6%/yr`)* | `6 hr` | `1 in 8.1B–2.9B` | **`1 in 94.2T–19.2T`** | `1 in 510K–325K` |
| **Unmirrored NVMe + CPU + DIMM** *(`0.9%–1.6%/yr`)* | `12 hr` | `1 in 2.8B–895M` | **`1 in 16.1T–2.9T`** | `1 in 345K–197K` |
| **Unmirrored NVMe + CPU + DIMM** *(`0.9%–1.6%/yr`)* | `24 hr` | `1 in 846M–251M` | **`1 in 2.4T–409B`** | `1 in 209K–110K` |
| **Whole-Server AFR** *(`2%–3%/yr`)* | `6 hr` | `1 in 1.8B–688M` | **`1 in 9.4T–2.4T`** | `1 in 247K–142K` |
| **Whole-Server AFR** *(`2%–3%/yr`)* | `12 hr` | `1 in 529M–194M` | **`1 in 1.4T–337B`** | `1 in 145K–80K` |
| **Whole-Server AFR** *(`2%–3%/yr`)* | `24 hr` | `1 in 145M–51.8M` | **`1 in 190B`** (`2%`) / `45.0B` (`3%`) | `1 in 80K–42.5K` |

*Under bounded (deterministic) swaps instead of exponential, 5-node risk tightens `~2×` and 7-node `~6×`.*

**Local `DB1` durability:** Both `DB1` copies (`1a`, `1b`) are self-validating via `raft_log` hash chaining (`prev_hash`/`entry_hash`) and metadata `row_hash` with monotonic `rev`. A single damaged `DB1` heals locally from its verified sibling on restart (requiring $\ge 2$ simultaneous failures), while `Db1Scrubber` continuously sweeps `DB1` at the same `7.14 hr` pace as `DB2` (with per-cycle `POSIX_FADV_DONTNEED` on Rust/Linux). If both `DB1`s remain valid yet disagree at the same `rev` (or `|revA - revB| > 1`), `Gate` fails closed into online repair.

---

## 4. Online Repair Safety Proof (`repair_begin`)

For 5+ node clusters (e.g., $\{A, B, C, D, E\}$, quorum 3), leader `A` in term $T$ prevents split-brain while repairing `D`:

1. After **both** `Proc`s of `D` have stopped, `A` excludes `D` and commits a new `repair_begin` entry at $(T, S)$ on a quorum $M \subseteq \text{Nodes} \setminus \{D\}$.
2. Any candidate `E` that raised its term to $T' > T$ before `D` stopped cannot hold $(T, S)$ and rejects term-$T$ `append` RPCs, so `E`'s log is strictly behind $(T, S)$.
3. Every node in $M$ rejects `E`'s `vote_request` via Raft's log-completeness check, and $\text{Nodes} \setminus M$ is smaller than a quorum.

- **DB1 transfer & preserved election:** `RepairTarget` streams verified descending `raft_log` slices (`repair_read_db1`) rather than SQLite pages. If both local `DB1`s of `D` are readable with a safe election ahead of the donated `DB1`, `finalize_repair` preserves it (same-term conflicting non-null votes advance to `term + 1, voted_for = None`).
- **Wipe protection:** Missing all 3 local files (`1a`, `1b`, `2`) with `FT_FIRST_EVER` unset routes into `RepairTarget` (`REPAIR_OUTSIDE`), and partial wipes route to `REPAIR_CORRUPT`. Setting `FT_FIRST_EVER=1` with all 3 files present fails with `MONSTER_ILLEGAL`.
- **Verification:** Inductive proof for all $N \ge 3$ and 250k-state 5-node BFS check (0 violations with `repair_begin`; split-brain in 1,921 states without it).

---

## 5. 3-Physical-Core CPU Pinning (Linux)

Pin `procA`, `procB`, and `Gate` onto **3 distinct physical cores** (never SMT/Hyper-Threading siblings; `Apply` may share a `Proc` core or use a 4th core):

- Prevents a deterministic single-core defect ("mercurial core") from compromising both `ProcA` and `ProcB` (or `Gate` + a `Proc`) simultaneously.
- Keep the caller's output-CRC check off `Gate`'s core (Core 2).
- Deploy `procA` and `procB` as **2 separate binary copies (distinct inodes)** so read-only `.text` pages do not share physical DRAM frames. (Kernel and uncore/L3/IMC faults are accounted for in §3.1.)

```sh
# Inspect distinct (SOCKET, CORE) pairs:
lscpu -e=CPU,SOCKET,CORE,ONLINE

# Launch pinned (non-SMT example: cores 0, 1, 2):
taskset -c 0 /path/to/procA ...
taskset -c 1 /path/to/procB ...
taskset -c 2 /path/to/gate ...

# Verify:
taskset -pc <pid>
```

---

## 6. Rust vs. JS Runtime Summary

| Area | JS Reference (`Node.js` / V8) | Rust Crate (`monsterft`) | Preferred |
| :--- | :--- | :--- | :--- |
| **DMR & Determinism** | `procA` + `procB` full `XXH3-128` | Parity; zero `HashMap`/`HashSet` (`BTreeMap`/`BTreeSet`) | Tie |
| **Local IPC** | Unix Domain Sockets (`UdxRouter`) | Per-child SPSC rings (`shmem-ipc` `memfd` on Linux, `iceoryx2` on macOS) | **Rust** |
| **Volatile DRAM Surface** | 4 V8 isolates (JIT/GC heap) | 4 lean native binaries (immutable `.text`, no GC/JIT) | **Rust** |
| **Scrub Cache Bypass** | `PRAGMA shrink_memory` (`DB2` & `DB1`) | `PRAGMA shrink_memory` + Linux `POSIX_FADV_DONTNEED` (`DB2` & `DB1`) | **Rust** |
| **Wire Decoding** | `msgpackr` ([doc/WIRE.md](doc/WIRE.md)) | `rmp_serde` (`MAX_DEPTH = 128`, capped pre-alloc) | **Rust** |
| **Deadlines & Clock** | Monotonic `Gate` clock; wall-clock repair | Monotonic `tokio::time::Instant` + checked math | **Rust** |
