# MonsterFt DB2 Online Repair Benchmark

Measures real wall-clock online repair timings on multi-GiB SQLite `DB2`
databases (10 GiB smoke, 100 GiB production target) across three SSH-accessible
Linux hosts using private TCP and local NVMe.

## Scenarios

1. `idle-partial`: flips 1 bit inside a single leaf page in the middle group of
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
  --trials idle-partial idle-full active-localized active-uniform
```
