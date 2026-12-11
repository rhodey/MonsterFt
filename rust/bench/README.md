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
for each run. Commands are always submitted at the elected leader; keep the
same leader host across every trial in a pass (retry any trial that elects a
different leader, especially in multi-AZ deployments with asymmetric inter-AZ
RTT). See `--help` for options.

## Results

On December 11, 2026, three AWS `i8g.2xlarge` hosts (8 cores, 64 GiB each) ran
Rust 0.5.4 with local NVMe/ext4/noatime, SQLite WAL/FULL, private TCP, and
`FT_IPC_POLL_US=60`. Three hosts in `us-east-2b` ran same-AZ; one host each in
`us-east-2a`, `us-east-2b`, and `us-east-2c` ran multi-AZ (with the `us-east-2c`
host leading all multi-AZ trials).

Retention, scrub, and repair use library defaults; append timeout is 10 seconds.
One run per configuration: 5-second warmup, then 30 seconds for latency or
20 seconds for throughput, plus draining outstanding work. All trials passed
result, final SYNC, and database-agreement checks.

### Batch latency

One outstanding batch. Times are milliseconds until the **whole batch** returns.

| CMDs per batch | Same-AZ p50 | Same-AZ p95 | Same-AZ p99 | Multi-AZ p50 | Multi-AZ p95 | Multi-AZ p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0.788 | 0.860 | 1.108 | 1.239 | 1.449 | 1.746 |
| 16 | 0.816 | 0.937 | 1.178 | 1.327 | 1.467 | 1.819 |
| 32 | 0.880 | 0.987 | 1.276 | 1.411 | 1.574 | 1.914 |
| 64 | 1.019 | 1.095 | 1.427 | 1.543 | 1.792 | 2.096 |
| 128 | 1.314 | 1.600 | 1.985 | 1.794 | 1.921 | 2.469 |
| 256 | 1.774 | 1.886 | 2.862 | 2.297 | 2.438 | 3.436 |
| 512 | 2.871 | 3.223 | 4.268 | 3.265 | 3.407 | 4.774 |
| 1024 | 4.841 | 4.976 | 7.031 | 5.311 | 5.665 | 7.525 |
| 2048 | 8.819 | 8.949 | 14.693 | 9.249 | 9.411 | 15.210 |
| 4096 | 16.711 | 16.939 | 24.105 | 17.366 | 17.631 | 24.753 |
| 8192 | 33.178 | 33.570 | 41.798 | 34.006 | 34.431 | 42.617 |

### Throughput

32 outstanding batches. CMD/s counts individual commands, including the time to
drain submitted batches. A backlog exercises paired SYNC/CMD replication.

| CMDs per batch | Same-AZ CMD/s | Multi-AZ CMD/s |
| ---: | ---: | ---: |
| 1 | 1,796 | 1,110 |
| 16 | 25,308 | 16,034 |
| 32 | 45,366 | 30,111 |
| 64 | 76,597 | 53,218 |
| 128 | 115,289 | 87,275 |
| 256 | 156,299 | 127,457 |
| 512 | 195,144 | 167,798 |
| 1024 | 218,336 | 202,917 |
| 2048 | 234,795 | 224,836 |
| 4096 | 245,761 | 240,760 |
| 8192 | 248,148 | 242,974 |

### Private-network RTT

A 256-byte TCP_NODELAY echo probe took 1,000 samples per pair after warmup.
Times include Python processing and scheduling overhead.

| Deployment | Pair | p50 RTT, ms | p95 RTT, ms |
| --- | --- | ---: | ---: |
| same-az | b1–b2 | 0.068 | 0.070 |
| same-az | b1–b3 | 0.036 | 0.038 |
| same-az | b2–b3 | 0.068 | 0.070 |
| multi-az | a–c | 0.931 | 0.935 |
| multi-az | a–b | 0.621 | 0.643 |
| multi-az | c–b | 0.204 | 0.208 |
