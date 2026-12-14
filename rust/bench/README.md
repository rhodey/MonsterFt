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

On December 12, 2026, three AWS `i8g.2xlarge` hosts (8 cores, 64 GiB each) ran
Rust `0.5.5` (`jemalloc`) with local NVMe/ext4/noatime, SQLite WAL/FULL,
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
| 1 | 0.678 | 0.811 | 1.059 | 1.270 | 1.443 | 1.829 |
| 16 | 0.732 | 0.799 | 1.101 | 1.356 | 1.541 | 1.929 |
| 32 | 0.836 | 0.952 | 1.228 | 1.461 | 1.654 | 2.064 |
| 64 | 0.949 | 1.047 | 1.345 | 1.589 | 1.805 | 2.185 |
| 128 | 1.201 | 1.304 | 1.642 | 1.830 | 2.018 | 2.471 |
| 256 | 1.735 | 1.867 | 2.188 | 2.323 | 2.570 | 3.034 |
| 512 | 2.783 | 2.895 | 3.241 | 3.348 | 3.496 | 4.083 |
| 1024 | 4.948 | 5.060 | 5.476 | 5.529 | 5.642 | 7.007 |
| 2048 | 9.300 | 9.446 | 15.303 | 9.686 | 9.842 | 15.632 |
| 4096 | 17.785 | 18.031 | 25.121 | 18.130 | 18.364 | 25.364 |
| 8192 | 34.939 | 35.311 | 43.747 | 35.234 | 35.641 | 44.044 |

### Throughput

16 outstanding batches. CMD/s counts individual commands, including the time to
drain submitted batches. A backlog exercises paired SYNC/CMD replication.

| CMDs per batch | Same-AZ CMD/s | Multi-AZ CMD/s |
| ---: | ---: | ---: |
| 1 | 1,839 | 1,026 |
| 16 | 25,631 | 15,875 |
| 32 | 47,215 | 28,511 |
| 64 | 79,352 | 50,856 |
| 128 | 118,759 | 85,543 |
| 256 | 157,758 | 123,155 |
| 512 | 192,602 | 164,429 |
| 1024 | 213,638 | 195,453 |
| 2048 | 226,168 | 218,782 |
| 4096 | 230,802 | 228,525 |
| 8192 | 234,658 | 233,998 |

### Private-network RTT

A 256-byte TCP_NODELAY echo probe took 1,000 samples per pair after warmup.
Times include Python processing and scheduling overhead.

| Deployment | Pair | p50 RTT, ms | p95 RTT, ms |
| --- | --- | ---: | ---: |
| same-az | b1–b2 | 0.042 | 0.044 |
| same-az | b1–b3 | 0.058 | 0.060 |
| same-az | b2–b3 | 0.058 | 0.060 |
| multi-az | a–c | 0.984 | 0.989 |
| multi-az | a–b | 0.618 | 0.629 |
| multi-az | c–b | 0.262 | 0.264 |
