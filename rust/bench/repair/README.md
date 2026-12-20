# MonsterFt DB2 Online Repair Benchmark

Measures real wall-clock online repair timings on multi-GiB SQLite `DB2`
databases (10 GiB smoke, 100 GiB production target) across three SSH-accessible
Linux hosts using private TCP and local NVMe.

## Scenarios

1. `idle`: flips 1 bit inside a single leaf page in the middle group of
   `DB2` on node 3 and fences `DB1a/b/c` with `REPAIR_OUTSIDE`, measuring
   single-group partial repair end-to-end.
2. `idle-full`: deletes all four database files (`1a`, `1b`, `1c`, `2`) on
   node 3 and boots with `FT_FIRST_EVER=0`, measuring a full blank-disk rebuild.
3. `active-localized`: runs live `10,000 CMD/s` (`100` batches/s x `100`
   CMDs/batch) against hot keys (`1..=1,000`), injects a live `Apply` fault on
   a follower after 5 s warmup, and measures live partial repair + catch-up.
4. `active-uniform`: same live `10,000 CMD/s` workload against uniformly random
   keys across the full `DB2` keyspace, measuring dirty-group amplification and
   donor WAL growth during partial repair.
5. `active-localized-full` / `active-uniform-full`: wipes node 3 to a blank
   disk, starts the live localized or uniform workload on donors 1 & 2, then
   boots node 3 for a full 100% rebuild under active load.

## Pre-Trial Hygiene

Before every trial, `remote.py` kills stray `monsterft-repair-bench` processes,
verifies every `-wal` file across all three hosts is `0 B` (aborting by default
unless `--clean-wal` is passed), and checks that all three hosts agree on
`raft_log` max `seq` and `monsterft_meta_apply` `receipt_seq`. Pass
`--save-golden` during seeding and `--restore-golden` on subsequent runs to
reset `data/` from a pristine snapshot before each trial.

## Usage

Build on a target-architecture Linux host and deploy the binary to all three
hosts:

```sh
cargo build --locked --release --example monsterft-repair-bench
python3 bench/repair/remote.py \
  --hosts HOST1,HOST2,HOST3 --private-hosts PRIV1,PRIV2,PRIV3 \
  --user ec2-user --identity linux_ssh \
  --binary /path/to/target/release/examples/monsterft-repair-bench \
  --remote-root /mnt/monsterft/repair-bench/100g \
  --artifacts bench/results/repair-100g \
  --size-mib 102400 \
  --trials idle idle-full active-localized active-uniform
```

## Results

On December 20, 2026, three AWS `i8g.2xlarge` hosts (8 Graviton4 cores, 64 GiB
RAM, 1.7 TB local NVMe `ext4/noatime`) in `us-east-2b` (same-AZ private TCP)
ran Rust `0.9.6` against a **100 GiB `DB2`** (`26,214,447` 4 KiB pages,
`25,601` 4 MiB repair groups, `26.14M` rows) using `repair.pages = 1_024`
(library default) and `FT_IPC_POLL_US=60`. All trials passed 3/3 post-repair
`receipt_seq`, row-count, and `tag_sum` agreement checks with `0` failed
workload batches.

### 100 GiB DB2 repair timings

| Trial | Total time | Inventory + pin | DB2 transfer | Finalize + reopen | Groups transferred | Transfer rate | Peak donor WAL |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `idle` | 2.95 min (176.9 s) | 96.8 s | < 0.1 s | 78.4 s | 2 / 25,601 (8.1 MiB) | 162.8 MiB/s | < 0.01 GiB |
| `idle-full` | 11.22 min (673.0 s) | 92.2 s | 499.1 s | 79.9 s | 25,601 / 25,601 (100.7 GiB) | 206.7 MiB/s | < 0.01 GiB |
| `active-localized` | 3.37 min (202.1 s) | 112.3 s | < 0.1 s | 87.9 s | 1 / 25,601 (4.0 MiB) | 192.5 MiB/s | 6.83 GiB |
| `active-uniform` | 8.13 min (487.6 s) | 224.0 s | 130.9 s | 128.9 s | 1,897 / 25,601 (7.5 GiB) | 58.4 MiB/s | 1.53 GiB |
| `active-uniform-full` | 36.29 min (2,177.4 s) | 219.2 s | 1,868.7 s | 84.8 s | 25,601 / 25,601 (100.7 GiB) | 55.2 MiB/s | 12.48 GiB |

### Live workload during repair

Target rate: `10,000 CMD/s` (`100` batches/s × `100` CMDs/batch, 16-batch
pipeline window). `active-uniform` and `active-uniform-full` are NVMe random
read-modify-write bound across all `26.14M` rows on the 100 GiB dataset while
concurrently serving donor reads.

| Trial | Throughput | Failed batches | Batch p50 | Batch p99 | Batch max |
| --- | ---: | ---: | ---: | ---: | ---: |
| `active-localized` | 9,238 CMD/s | 0 | 6.3 ms | 67.7 ms | 436.7 ms |
| `active-uniform` | 6,030 CMD/s | 0 | 67.9 ms | 135.0 ms | 218.4 ms |
| `active-uniform-full` | 3,128 CMD/s | 0 | 138.0 ms | 240.0 ms | 373.3 ms |
