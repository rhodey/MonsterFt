# Agents.md

The [doc/](doc/) dir has a section for each function of moderate complexity.

Each doc describes functions and references any accepted or open/deferred issues.

Review whats in doc/ before attempting to report anything new.

The doc/ function summaries must remain short to not influence review sessions too strongly.

The doc/ open/deferred and accepted findings sections may be of longer length and greater detail.

doc/ERROR.md is the only suggested first reading for agents.

## Modeling & 2-Proc Scope

2-Proc DMR (`ProcA` + `ProcB`) isolates protocol execution across separate OS processes, distinct physical cores, distinct binary inodes (statically linked with `musl`), separate heaps, and separate self-validating `DB1` files — sharing zero user-space DRAM or L3 cache lines.

Both Procs independently verify raw end-to-end `XXH3-128` frames on `ClusterMessage` and `Apply*Result`, `DB1` enforces hash-chained log entries (`prev_hash`/`entry_hash`) and metadata `row_hash` with monotonic `rev`, `DB2` commits wait for quorum-voted `SYNC` and undergo cache-bypassing `posix_fadvise` scrubs, and caller input/output CRCs close `Gate` ingress/egress.

Single-host random-HW common-mode faults (uncore/L3/IMC, kernel RAM) are in scope in [MODEL.md](MODEL.md) (`<= 1e-8`/cluster-year est.): detected kernel ECC UCEs panic (fail-stop) and end-to-end `XXH3-128`/CRCs/hash-chains cover kernel `skb`, IPC, and page-cache data paths, leaving only a silent leader kernel control-flow upset that passes all framing, SQLite, hash-chain, and Raft checks and causes both Procs identically to fabricate an invalid quorum decision.

Systematic OS/CPU-errata/software bugs, multi-host common-cause outages, and BFT/Byzantine leader compromise (e.g., signed quorum `SYNC` receipts) are intentionally outside the random-HW model; review `MODEL.md` within this scope rather than proposing BFT rewrites.
