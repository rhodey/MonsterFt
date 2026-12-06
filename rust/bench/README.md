# Benchmarks

Each workload command increments a SQLite counter. The elected leader submits
the workload; results and database agreement are verified after timing.

The runner sets `MALLOC_TRIM_THRESHOLD_` and `MALLOC_MMAP_THRESHOLD_` to
`8388608` (8 MiB).

## Run remotes

Deploy the same source and release binary to three Linux machines with Python
3.9+ and `vmstat`. Build on the target architecture:

```sh
cargo build --locked --release --example monsterft-bench
python3 bench/remote.py \
  --hosts HOST1,HOST2,HOST3 --private-hosts PRIVATE_IP1,PRIVATE_IP2,PRIVATE_IP3 \
  --user SSH_USER --identity /path/to/key --known-hosts /path/to/known_hosts \
  --remote-source /path/to/rust-crate \
  --binary /path/to/rust-crate/target/release/examples/monsterft-bench \
  --remote-root /mnt/monsterft/bench/run-1 --artifacts bench/results/remote-256 \
  --profile same-az --batch-size 256 --windows 1 \
  --warmup 5 --seconds 30 --repeats 1
```

Use `--windows 32 --seconds 20` for throughput and fresh artifact directories
for each run. See `--help` for options.

## Results

On December 6, 2026, three AWS `i8g.2xlarge` hosts (8 cores, 64 GiB each) ran
Rust 0.5.3 (`7cca76a`) with local NVMe/ext4/noatime, SQLite WAL/FULL, private
TCP, and `XT_IPC_POLL_US=60`. The same `us-east-2b` host led both runs.
Its followers were both in `2b` for same-AZ and in `2a` and `2c` for multi-AZ.

Retention, scrub, and repair use library defaults; append timeout is 10 seconds.
One run per configuration: 5-second warmup, then 30 seconds for latency or
20 seconds for throughput, plus draining outstanding work. All trials passed
result, final SYNC, and database-agreement checks.

### Batch latency

One outstanding batch. Times are milliseconds until the **whole batch** returns.

| CMDs per batch | Same-AZ p50 | Same-AZ p95 | Same-AZ p99 | Multi-AZ p50 | Multi-AZ p95 | Multi-AZ p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0.841 | 0.931 | 1.211 | 1.522 | 1.637 | 2.118 |
| 16 | 0.875 | 0.946 | 1.260 | 1.567 | 1.704 | 2.175 |
| 32 | 0.991 | 1.100 | 1.396 | 1.590 | 1.725 | 2.166 |
| 64 | 1.095 | 1.220 | 1.581 | 1.802 | 1.983 | 2.408 |
| 128 | 1.347 | 1.427 | 2.040 | 2.040 | 2.176 | 2.719 |
| 256 | 1.875 | 1.974 | 3.005 | 2.575 | 2.716 | 3.665 |
| 512 | 2.930 | 3.040 | 4.473 | 3.633 | 3.964 | 5.095 |
| 1024 | 5.147 | 5.341 | 7.367 | 5.614 | 5.785 | 7.873 |
| 2048 | 9.334 | 9.516 | 15.517 | 9.657 | 9.844 | 15.686 |
| 4096 | 17.757 | 18.024 | 25.165 | 18.005 | 18.277 | 25.523 |
| 8192 | 34.955 | 35.332 | 43.684 | 35.017 | 35.502 | 43.913 |

### Throughput

32 outstanding batches. CMD/s counts individual commands, including the time to
drain submitted batches. A backlog exercises paired SYNC/CMD replication.

| CMDs per batch | Same-AZ CMD/s | Multi-AZ CMD/s |
| ---: | ---: | ---: |
| 1 | 1,710 | 934 |
| 16 | 23,987 | 14,002 |
| 32 | 42,153 | 26,234 |
| 64 | 71,884 | 46,586 |
| 128 | 108,451 | 79,386 |
| 256 | 149,868 | 117,315 |
| 512 | 184,222 | 158,443 |
| 1024 | 208,714 | 191,659 |
| 2048 | 224,979 | 215,540 |
| 4096 | 237,224 | 230,866 |
| 8192 | 236,203 | 236,060 |

### Private-network RTT

A 256-byte TCP_NODELAY echo probe took 1,000 samples per pair after warmup.
Times include Python processing and scheduling overhead. `b3` is the shared leader.

| Deployment | Pair | p50 RTT, ms | p95 RTT, ms |
| --- | --- | ---: | ---: |
| same-az | b1–b2 | 0.055 | 0.057 |
| same-az | b1–b3 | 0.068 | 0.069 |
| same-az | b2–b3 | 0.262 | 0.264 |
| multi-az | a–c | 0.997 | 1.000 |
| multi-az | a–b3 | 0.616 | 0.618 |
| multi-az | c–b3 | 0.262 | 0.266 |
