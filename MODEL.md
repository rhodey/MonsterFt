# MonsterFt Reliability & Fault-Tolerance Analysis

> **5-Node, 7-Node & 3-Node Rust Verdict (100 GiB `DB2`, Library Defaults, 3-Physical-Core CPU Pinning):**
> MonsterFt separates **Integrity (Safety)** and **Data Durability** from **Operational Availability**:
> - **Integrity (No Silent Data Corruption):**
>   - **Random hardware faults (incl. single-host uncore/L3/memory-controller `IMC` & kernel-RAM upsets):** **`<= 1e-8` / cluster-year (`1 in 100 Million`, est.)** across 5-, 7-, and 3-node clusters (see §3.1; systematic OS/CPU-errata/SW bugs are separated from random-HW rates).
>   - **Independent-component faults only:** **`< 5e-15` / cluster-year** (`> 14 nines`; `< 1e-15` / server-year).
> - **Data Durability (No Unrecoverable Quorum Loss):**
>   - **5-Node Cluster (Recommended):** Clears **`1 in 100 Million` cluster-years** on unmirrored single NVMe drives across both transient faults (**`1 in 222B–25.5B`**) and whole-server annualized failure rate (**`AFR`**: **`1 in 1.3B–161M`** at `6–12 hr` swaps; **`1 in 119M`** at `24 hr`, `2%` `AFR`).
>   - **7-Node Cluster:** Clears **`1 in 100 Billion` cluster-years** across transient faults (**`1 in 75.3Q–675T`**) and `2%` whole-server AFR (**`1 in 6.4T–155B`** at `6–24 hr` swaps).
>   - **3-Node Cluster (Minimal):** Fails closed cleanly (`REPAIR_NO_QUORUM`) on simultaneous loss (`1 in 1.0M` transient).
> - **Operational Availability:** Follower faults, restarts, and online repairs do not take the cluster offline (only a brief ms snapshot-pin pause during repair); leader elections (`~1.5 s`) and network/ops govern uptime (typically 4–5 nines).

---

## 1. Headline Summary (100 GiB `DB2`, Library Defaults, Rust Runtime)

Library defaults (`DB1`: Raft log and metadata; `DB2`: application SQLite DB): `scrub.pages = 4_096` (16 MiB/step), `scrub.interval = 4_000 ms` (`4.0 MiB/s`, $T_{\text{scrub}} = 7.14\text{ hr}$), `repair.timeout = 3_600_000 ms`, `keep.target = 400_000` / `keep.trigger = 410_000`. Online repairs assume **90% partial** (copying only the mismatched 4 MiB group(s), ~3–5 min) and **10% full** (copying all 100 GiB for blank-disk or unrecoverable metadata faults, ~11–36 min). All rates below are **per cluster-year**:

| Metric (100 GiB `DB2`, Full HW) | **5-Node Cluster (Recommended)** | **7-Node Cluster** | **3-Node Cluster** |
| :--- | :--- | :--- | :--- |
| **Integrity: SDC** *(random HW incl. uncore/L3/IMC & kernel-RAM)* | **`<= 1e-8`** *(1 in 100M, est.)* | **`<= 1e-8`** *(1 in 100M, est.)* | **`<= 1e-8`** *(1 in 100M, est.)* |
| **Integrity: SDC** *(independent components only)* | **`< 5e-15`** *(> 14 nines)* | **`< 7e-15`** *(> 14 nines)* | **`< 3e-15`** *(> 14 nines)* |
| **Durability — Transient Soft Errors & Disk Bit-Rot** *(90% partial / 10% full; silent/cached → 100% uncached disk/DRAM read errors, `UECC`/`DUE`)* | **`1 in 222B–25.5B`** | **`1 in 75.3Q–675T`** | `1 in 1.0M` |
| **Durability — Persistent CPU + DIMM** *(`0.4%–0.6%/yr`, RAID-1 NVMe, `6 / 24 hr`)* | **`1 in 11.1B–7.7B`** (`6h`) / **`2.8B–1.5B`** (`24h`) | **`1 in 191T–106T`** (`6h`) / **`17.9T–6.2T`** (`24h`) | `1 in 636K–258K` |
| **Durability — Unmirrored NVMe + CPU + DIMM** *(`0.9%–1.6%/yr`, `6 / 24 hr`)* | **`1 in 4.7B–1.9B`** (`6h`) / **`676M–198M`** (`24h`) | **`1 in 49.1T–12.0T`** (`6h`) / **`2.0T–323B`** (`24h`) | `1 in 400K–88.2K` |
| **Durability — Whole-Server AFR** *(`2%–3%/yr`, `6 / 12 / 24 hr` serial)* | **`1 in 1.3B–534M`** (`6h`) / **`411M–161M`** (`12h`) / **`119M–44.4M`** (`24h`) | **`1 in 6.4T–1.8T`** (`6h`) / **`1.1T–280B`** (`12h`) / **`155B–38.6B`** (`24h`) | `1 in 190K–36.6K` |

*5-node clears `1 in 100M` without RAID-1 for `6–12 hr` swaps (and `24 hr` at `2%` AFR). On a persistent CPU, DIMM, or chassis fault, 2-Proc DMR fails closed leaving the halted host's NVMe `DB2` intact; only an unmirrored whole-drive NVMe death destroys the local replica until replaced.*

---

## 2. Hardened User Contract & Fault Boundaries

```mermaid
flowchart LR
    Client["Client / Consumer\n(Checks Output CRC)"]
    Gate["Gate (Core 2)\nOrders inputs, verifies ProcB hash,\nforwards raw Apply frames,\nmonotonic bounded timems"]
    PA["ProcA (Core 0, DB1a)\nEmits Payload"]
    PB["ProcB (Core 1, DB1b)\nEmits Full XXH3-128"]
    Apply["Apply (DB2)\nChecks Input CRC,\ncache-bypassing DB2 scrub"]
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

---

## 3. Quantitative Reliability Model

### 3.1 Fault Profiles & Common-Mode Scope
Rates are per physical server-year (Linux Rust runtime, assuming independent host failures):
- **DRAM-Only:** $\lambda_{\text{DRAM}} = 1.0 \times 10^{-2}$/yr ([DRAM Errors in the Wild](https://research.google/pubs/dram-errors-in-the-wild-a-large-scale-field-study/)), modeled as 90% latent (`DB2` cache) and 10% immediate (active process memory). Persistent bad DIMMs (`30%–50%` of ECC UCEs) are modeled conservatively alongside the full 100% `UECC`/`DUE` transient background in §3.3B.
- **Full-Hardware:** Adds $\lambda_{\text{CPU-SDC}} = 1.0 \times 10^{-3}$/yr (100% immediate under 3-core pinning) and $\lambda_{\text{disk}} = 1.0 \times 10^{-2}$/yr (95% latent `DB2`; remaining 5% `DB1` covered by 2-Proc local healing) $\implies \lambda_{\text{lat}} = 0.0185$/yr, $\lambda_{\text{imm}} = 0.0020$/yr.
- **Common-Mode Single-Host Random Hardware Faults (uncore/L3/IMC & kernel-RAM upsets):**
  - *Durability:* Equivalent to a single-host outage and already absorbed by §3.3B `Whole-Server AFR` (`2%–3%/yr`).
  - *Integrity:* With 3-core pinning, separate binary inodes, static `musl`, and separate heaps/`DB1`s, `ProcA` and `ProcB` share zero user-space DRAM or L3 lines; both independently verify raw end-to-end `XXH3-128` frames on `ClusterMessage` and `Apply*Result` (catching kernel `skb`, IPC, and `Gate` buffer flips). Input/output CRCs, `DB1` hash chaining, `DB2` scrub, and honest followers' `monster_outcome` voting reject any compromised follower or corrupted leader data/wire/disk payload.
  - *Residual Size-1 cut-set:* Detected ECC UCEs in kernel RAM trigger MCE kernel panics (fail-stop, absorbed by `Whole-Server AFR`); only a **silent/undetected** uncore/L3/IMC or Chipkill-escaping DRAM SDC (`~1e-5–1e-4`/yr machine-wide across all RAM/cache) on the **leader** can escape if it strikes shared Linux kernel `.text` or kernel control structures (not `skb`/IPC/page-cache buffers, which are protected by end-to-end `XXH3-128`, hash chains, and CRCs) without crashing, passes `XXH3-128`/msgpack/SQLite/hash-chain/Raft checks ($p_{\text{escape}} \ll 10^{-4}$, an architectural estimate rather than a formal kernel bound), and causes both `ProcA` and `ProcB` identically to fabricate an invalid quorum decision (e.g., forging `Entry::Sync` or advancing `commit_seq` prematurely) — yielding **`<= 1e-8` / cluster-year (`1 in 100M`, est.)**. Systematic design bugs (Linux kernel software bugs, deterministic CPU microcode errata, SQLite/application/MonsterFt bugs) and Byzantine compromise are separated from random hardware failure rates (standard DO-178C / IEC 61508 practice; closing arbitrary leader compromise structurally requires BFT quorum proofs).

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
| **100 GiB / Defaults** (`4_096p / 4s`, 4.0 MiB/s) | `90% partial (5m), 10% full (60m)` | **`4.51e-12`** *(1 in 222B)* | `3.92e-11` *(1 in 25.5B)* | **`5.23e-13`–`4.52e-12`** *(1.9T–221B)* | `9.78e-07` *(1 in 1.0M)* |
| **100 GiB / 2× Scrub** (`4_096p / 2s`, 8.0 MiB/s) | `90% partial (5m), 10% full (20m)` | **`1.29e-12`** *(1 in 774B)* | **`9.96e-12`** *(1 in 100.4B)* | **`1.50e-13`–`1.15e-12`** *(6.7T–869B)* | `4.95e-07` *(1 in 2.0M)* |
| **100 GiB / Full-Rebuild Stress** (`4_096p / 4s`, 4.0 MiB/s) | `100% full (60m)` | `2.84e-11` *(1 in 35.2B)* | `6.06e-11` *(1 in 16.5B)* | **`3.29e-12`–`7.01e-12`** *(304B–143B)* | `1.22e-06` *(1 in 820K)* |
| **10 GiB / Defaults** (`4_096p / 4s`, 4.0 MiB/s) | `90% partial (60s), 10% full (6m)` | **`6.29e-14`** *(1 in 15.9T)* | **`4.13e-13`** *(1 in 2.4T)* | **`7.29e-15`–`4.77e-14`** *(137T–21.0T)* | `1.00e-07` *(1 in 10.0M)* |
| **1 TiB / Daily** (`16_384p / 5s`, 12.8 MiB/s) | `90% partial (60m), 10% full (5h)` | `1.21e-10` *(1 in 8.3B)* | `4.83e-10` *(1 in 2.1B)* | **`1.40e-11`–`5.58e-11`** *(71.5B–17.9B)* | `3.39e-06` *(1 in 295K)* |
| **1 TiB / NVMe** (`16_384p / 1s`, 64.0 MiB/s) | `90% partial (30m), 10% full (5h)` | **`3.22e-11`** *(1 in 31.1B)* | `4.78e-11` *(1 in 20.9B)* | **`3.73e-12`–`5.54e-12`** *(268B–181B)* | `8.94e-07` *(1 in 1.1M)* |

- **7-node defaults (100 GiB, 90% partial / 10% full):** **`1.33e-17`–`9.77e-17`** (`1 in 75.3Q–10.2Q`) silent/cached and **`1.36e-15`–`1.48e-15`** (`1 in 736T–675T`) at 100% uncached `UECC`/`DUE` (`1 in 346T` at 100% 60m full rebuilds).
- **Silent/cached vs. uncached `UECC`/`DUE`:** Donor `RepairDb2::inventory` reads through the OS page cache, isolating silent ordinary-page flips (and cached media faults) to 1 of $G$ groups. Uncached `EIO` / `DUE` aborts the donor snapshot to `REPAIR_CORRUPT`, losing that voter across all groups. A silent flip in a donor's clean OS page cache during inventory is outvoted on 5/7-node (retried/aborted on 3-node).
- **Repair timing anchors & scaling ([rust/bench/repair/README.md](rust/bench/repair/README.md)):** On 3× AWS `i8g.2xlarge` (100 GiB `DB2`), measured repair times are `2.95–3.37 min` partial (`idle` / `active-localized`), `8.13 min` `active-uniform` partial, `11.2 min` `idle-full`, and `36.3 min` `active-uniform-full`. Partial repair is dominated by the `DB2` inventory scan, which scales roughly linearly with database size (`~60 s` at 10 GiB, `30–60 min` at 1 TiB). Dialing 10 GiB down to low-I/O (`2_048p / 10s`, `0.8 MiB/s`) still clears `1 in 3.5T` silent / `1 in 112B` `UECC`/`DUE`.

#### B. Persistent Hardware Faults (Total Recovery Time `MTTR_HW` = Swap + Rebuild, Serial Replacement, 100 GiB Defaults + 100% `UECC`/`DUE` Background)

| Persistent Hardware Profile *(serial swap)* | `MTTR_HW` | **5-Node Cluster** *(clus-yr)* | **7-Node Cluster** *(clus-yr)* | **3-Node Cluster** *(clus-yr)* |
| :--- | :---: | :--- | :--- | :--- |
| **Persistent CPU Core** *(`0.1%/yr`, RAID-1 NVMe)* | `6 / 12 / 24 hr` | **`1 in 20.4B`** / `17.3B` / `12.6B` | **`1 in 472T`** / **`373T`** / **`215T`** | `1 in 898K` / `832K` / `725K` |
| **Persistent CPU + DIMM** *(`0.4%–0.6%/yr`, RAID-1)* | `6 hr` | `1 in 11.1B–7.7B` | **`1 in 191T–106T`** | `1 in 636K–522K` |
| **Persistent CPU + DIMM** *(`0.4%–0.6%/yr`, RAID-1)* | `12 hr` | `1 in 6.4B–3.8B` | **`1 in 72.9T–31.1T`** | `1 in 507K–389K` |
| **Persistent CPU + DIMM** *(`0.4%–0.6%/yr`, RAID-1)* | `24 hr` | `1 in 2.8B–1.5B` | **`1 in 17.9T–6.2T`** | `1 in 360K–258K` |
| **Unmirrored NVMe + CPU + DIMM** *(`0.9%–1.6%/yr`)* | `60 min` *(cloud, active)* | **`1 in 13.7B–9.1B`** | **`1 in 309T–185T`** | `1 in 629K–467K` |
| **Unmirrored NVMe + CPU + DIMM** *(`0.9%–1.6%/yr`)* | `6 hr` | `1 in 4.7B–1.9B` | **`1 in 49.1T–12.0T`** | `1 in 400K–242K` |
| **Unmirrored NVMe + CPU + DIMM** *(`0.9%–1.6%/yr`)* | `12 hr` | `1 in 2.0B–665M` | **`1 in 11.3T–2.2T`** | `1 in 279K–153K` |
| **Unmirrored NVMe + CPU + DIMM** *(`0.9%–1.6%/yr`)* | `24 hr` | `1 in 676M–198M` | **`1 in 2.0T–323B`** | `1 in 173K–88.2K` |
| **Whole-Server AFR** *(`2%–3%/yr`)* | `6 hr` | `1 in 1.3B–534M` | **`1 in 6.4T–1.8T`** | `1 in 190K–116K` |
| **Whole-Server AFR** *(`2%–3%/yr`)* | `12 hr` | `1 in 411M–161M` | **`1 in 1.1T–280B`** | `1 in 116K–67.3K` |
| **Whole-Server AFR** *(`2%–3%/yr`)* | `24 hr` | `1 in 119M–44.4M` | **`1 in 155B`** (`2%`) / `38.6B` (`3%`) | `1 in 65.6K–36.6K` |

*Includes mandatory online donor-inventory scan on persistent-node recovery ($l + r + p \ge F + 1$ under 100% `UECC`/`DUE`). Under bounded (deterministic) swaps instead of exponential, 5-node risk tightens `~2×` and 7-node `~6×`.*

**Local `DB1` durability:** Both `DB1` copies (`1a`, `1b`) are self-validating via `raft_log` hash chaining (`prev_hash`/`entry_hash`) and metadata `row_hash` with monotonic `rev`. A single damaged `DB1` heals locally from its verified sibling on restart (requiring $\ge 2$ simultaneous failures), while `Db1Scrubber` continuously sweeps `DB1` at the `DB2` scrub pace (`7.14 hr` full sweep on idle logs; under heavy load pruned rows live `< 35 min`) (with per-cycle `POSIX_FADV_DONTNEED` on Rust/Linux). If both `DB1`s remain valid yet disagree at the same `rev` (or `|revA - revB| > 1`), `Gate` fails closed into online repair.

---

## 4. Online Repair Safety Proof (`repair_begin`)

For 5+ node clusters (e.g., $\{A, B, C, D, E\}$, quorum 3), leader `A` in term $T$ prevents split-brain while repairing `D`:

1. After `D`'s `Supervisor` stops **both** `Proc`s of `D`, `A` excludes `D` and commits a new `repair_begin` entry at $(T, S)$ on a quorum $M \subseteq \text{Nodes} \setminus \{D\}$.
2. Any candidate `E` that raised its term to $T' > T$ before `D` stopped cannot hold $(T, S)$ and rejects term-$T$ `append` RPCs, so `E`'s log is strictly behind $(T, S)$.
3. Every node in $M$ rejects `E`'s `vote_request` via Raft's log-completeness check, and $\text{Nodes} \setminus M$ is smaller than a quorum.

- **DB1 transfer & preserved election:** `RepairTarget` streams verified descending `raft_log` slices (`repair_read_db1`) rather than SQLite pages. If both local `DB1`s of `D` are readable with a safe election ahead of the donated `DB1`, `finalize_repair` preserves it (same-term conflicting non-null votes advance to `term + 1, voted_for = None`).
- **Verification:** Inductive proof for all $N \ge 3$ and 250k-state 5-node BFS check (0 violations with `repair_begin`; split-brain in 1,921 states without it).

---

## 5. 3-Physical-Core CPU Pinning (Linux)

Pin `procA`, `procB`, and `Gate` onto **3 distinct physical cores** (never SMT/Hyper-Threading siblings; `Apply` may share a `Proc` core or use a 4th core):

- Prevents a deterministic single-core defect ("mercurial core") from compromising both `ProcA` and `ProcB` (or `Gate` + a `Proc`) simultaneously.
- Keep the caller's output-CRC check off `Gate`'s core (Core 2).
- Deploy `procA` and `procB` as **2 separate binary copies (distinct inodes)** so read-only `.text` pages do not share physical DRAM frames. Build statically with `musl` on Linux to also avoid sharing `libc.so`/`ld-linux` DRAM frames. (Kernel and uncore/L3/IMC faults are accounted for in §3.1.)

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
