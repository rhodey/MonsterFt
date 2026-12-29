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

On December 28, 2026, three AWS `i8g.2xlarge` hosts (8 cores, 64 GiB each) ran
Rust `0.9.7` (`jemalloc`) with local NVMe/ext4/noatime, SQLite WAL/FULL,
private TCP, and `FT_IPC_POLL_US=60`. Three hosts in `us-east-2b` ran same-AZ
(pinned leader `3`), and one host each in `us-east-2a`, `us-east-2b`, and
`us-east-2c` ran multi-AZ (pinned leader `3` in `us-east-2c`).

Retention, scrub, and repair use library defaults; append timeout is 10 seconds.
One run per configuration: 5-second warmup, then 30 seconds for latency or
20 seconds for throughput, plus draining outstanding work. All trials passed
result, final SYNC, and database-agreement checks.

### Batch latency

One outstanding batch. Times are milliseconds until the **whole batch** returns.

| CMDs per batch | Same-AZ p50 | Same-AZ p95 | Same-AZ p99 | Multi-AZ p50 | Multi-AZ p95 | Multi-AZ p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0.664 | 0.944 | 1.155 | 1.141 | 1.423 | 1.650 |
| 16 | 0.755 | 1.038 | 1.248 | 1.185 | 1.479 | 1.682 |
| 32 | 0.832 | 1.072 | 1.312 | 1.254 | 1.552 | 1.850 |
| 64 | 0.971 | 1.244 | 1.520 | 1.407 | 1.777 | 1.968 |
| 128 | 1.251 | 1.420 | 1.781 | 1.656 | 1.951 | 2.320 |
| 256 | 1.851 | 2.052 | 2.460 | 2.190 | 2.483 | 3.044 |
| 512 | 2.953 | 3.414 | 3.612 | 3.274 | 3.782 | 4.004 |
| 1024 | 5.192 | 5.572 | 5.945 | 5.601 | 6.225 | 6.856 |
| 2048 | 9.652 | 10.268 | 10.714 | 10.150 | 10.913 | 11.665 |
| 4096 | 18.431 | 19.348 | 20.226 | 18.952 | 19.929 | 20.712 |
| 8192 | 35.648 | 37.122 | 38.625 | 36.645 | 37.866 | 104.500 |

### Throughput

16 outstanding batches. CMD/s counts individual commands, including the time to
drain submitted batches. A backlog exercises paired SYNC/CMD replication.

| CMDs per batch | Same-AZ CMD/s | Multi-AZ CMD/s |
| ---: | ---: | ---: |
| 1 | 1,649 | 989 |
| 16 | 22,841 | 14,694 |
| 32 | 41,885 | 27,402 |
| 64 | 70,908 | 47,940 |
| 128 | 109,787 | 79,449 |
| 256 | 140,280 | 115,525 |
| 512 | 173,244 | 153,568 |
| 1024 | 190,272 | 176,900 |
| 2048 | 208,061 | 194,467 |
| 4096 | 210,173 | 202,162 |
| 8192 | 218,881 | 216,792 |

### Private-network RTT

A 256-byte TCP_NODELAY echo probe took 1,000 samples per pair after warmup.
Times include Python processing and scheduling overhead.

| Deployment | Pair | p50 RTT, ms | p95 RTT, ms |
| --- | --- | ---: | ---: |
| same-az | b1–b2 | 0.090 | 0.096 |
| same-az | b1–b3 | 0.041 | 0.043 |
| same-az | b2–b3 | 0.092 | 0.098 |
| multi-az | a–c | 0.935 | 0.940 |
| multi-az | a–b | 0.621 | 0.637 |
| multi-az | c–b | 0.210 | 0.217 |
