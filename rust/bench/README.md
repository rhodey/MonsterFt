# Benchmarks

Each workload command increments a SQLite counter. The elected leader submits
the workload; results and database agreement are verified after timing.

The `monsterft` library crate stays allocator-agnostic, while on Linux
`monsterft-bench` hardcodes `tikv-jemallocator`
(`unprefixed_malloc_on_supported_platforms`,
`narenas:1,background_thread:false,dirty_decay_ms:30000,muzzy_decay_ms:30000,tcache_max:262144`,
in `[dev-dependencies]`).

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

Use `--windows 16 --seconds 20` for throughput and fresh artifact directories
for each run. Commands are always submitted at the elected leader; `remote.py`
pins the first trial's elected leader (or `--leader`) across every trial in a
pass and automatically retries any trial that elects a different leader
(especially in multi-AZ deployments with asymmetric inter-AZ RTT). See `--help`
for options.

## Results

On December 17, 2026, three AWS `i8g.2xlarge` hosts (8 cores, 64 GiB each) ran
Rust `0.9.5` (`jemalloc`) with local NVMe/ext4/noatime, SQLite WAL/FULL,
private TCP, and `FT_IPC_POLL_US=60`. Three hosts in `us-east-2b` ran same-AZ
(pinned leader `3`); one host each in `us-east-2a`, `us-east-2b`, and
`us-east-2c` ran multi-AZ (with the `us-east-2c` host leading all multi-AZ
trials).

Retention, scrub, and repair use library defaults; append timeout is 10 seconds.
One run per configuration: 5-second warmup, then 30 seconds for latency or
20 seconds for throughput, plus draining outstanding work. All trials passed
result, final SYNC, and database-agreement checks.

### Batch latency

One outstanding batch. Times are milliseconds until the **whole batch** returns.

| CMDs per batch | Same-AZ p50 | Same-AZ p95 | Same-AZ p99 | Multi-AZ p50 | Multi-AZ p95 | Multi-AZ p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0.655 | 0.896 | 1.039 | 1.358 | 1.550 | 1.732 |
| 16 | 0.761 | 1.033 | 1.192 | 1.423 | 1.619 | 1.779 |
| 32 | 0.802 | 1.037 | 1.243 | 1.492 | 1.693 | 1.912 |
| 64 | 0.901 | 1.113 | 1.427 | 1.603 | 1.824 | 2.047 |
| 128 | 1.136 | 1.298 | 1.416 | 1.873 | 2.092 | 2.309 |
| 256 | 1.656 | 1.843 | 2.014 | 2.389 | 2.617 | 2.886 |
| 512 | 2.733 | 2.927 | 3.199 | 3.494 | 3.664 | 4.055 |
| 1024 | 4.914 | 5.080 | 5.537 | 5.573 | 5.737 | 6.838 |
| 2048 | 9.167 | 9.307 | 12.065 | 9.655 | 9.781 | 12.762 |
| 4096 | 17.573 | 17.790 | 24.914 | 17.970 | 18.181 | 25.155 |
| 8192 | 34.420 | 34.871 | 42.938 | 35.046 | 35.590 | 43.572 |

### Throughput

16 outstanding batches. CMD/s counts individual commands, including the time to
drain submitted batches. A backlog exercises paired SYNC/CMD replication.

| CMDs per batch | Same-AZ CMD/s | Multi-AZ CMD/s |
| ---: | ---: | ---: |
| 1 | 1,920 | 1,000 |
| 16 | 27,364 | 14,834 |
| 32 | 49,231 | 27,819 |
| 64 | 81,218 | 50,071 |
| 128 | 121,541 | 82,398 |
| 256 | 159,991 | 123,083 |
| 512 | 193,691 | 163,983 |
| 1024 | 214,390 | 196,798 |
| 2048 | 227,742 | 219,249 |
| 4096 | 232,610 | 230,897 |
| 8192 | 236,371 | 237,916 |

### Private-network RTT

A 256-byte TCP_NODELAY echo probe took 1,000 samples per pair after warmup.
Times include Python processing and scheduling overhead.

| Deployment | Pair | p50 RTT, ms | p95 RTT, ms |
| --- | --- | ---: | ---: |
| same-az | b1–b2 | 0.059 | 0.061 |
| same-az | b1–b3 | 0.133 | 0.133 |
| same-az | b2–b3 | 0.036 | 0.039 |
| multi-az | a–c | 0.871 | 0.890 |
| multi-az | a–b | 0.624 | 0.647 |
| multi-az | c–b | 0.280 | 0.285 |
