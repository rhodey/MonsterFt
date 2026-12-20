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

On December 20, 2026, three AWS `i8g.2xlarge` hosts (8 cores, 64 GiB each) ran
Rust `0.9.6` (`jemalloc`) with local NVMe/ext4/noatime, SQLite WAL/FULL,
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
| 1 | 0.663 | 0.818 | 0.907 | 1.353 | 1.545 | 1.732 |
| 16 | 0.740 | 0.882 | 0.965 | 1.424 | 1.611 | 1.783 |
| 32 | 0.814 | 0.966 | 1.061 | 1.454 | 1.662 | 1.835 |
| 64 | 0.949 | 1.094 | 1.182 | 1.663 | 1.879 | 2.084 |
| 128 | 1.220 | 1.362 | 1.450 | 1.936 | 2.166 | 2.326 |
| 256 | 1.894 | 2.111 | 2.240 | 2.494 | 2.707 | 2.872 |
| 512 | 2.929 | 3.094 | 3.227 | 3.664 | 3.868 | 4.052 |
| 1024 | 5.262 | 5.440 | 5.585 | 5.946 | 6.172 | 6.403 |
| 2048 | 9.999 | 10.180 | 10.425 | 10.471 | 10.689 | 11.023 |
| 4096 | 19.126 | 19.347 | 19.774 | 19.796 | 20.048 | 20.460 |
| 8192 | 37.600 | 37.897 | 38.207 | 38.388 | 38.708 | 39.275 |

### Throughput

16 outstanding batches. CMD/s counts individual commands, including the time to
drain submitted batches. A backlog exercises paired SYNC/CMD replication.

| CMDs per batch | Same-AZ CMD/s | Multi-AZ CMD/s |
| ---: | ---: | ---: |
| 1 | 1,882 | 1,008 |
| 16 | 26,284 | 14,352 |
| 32 | 44,763 | 27,132 |
| 64 | 77,277 | 48,214 |
| 128 | 114,919 | 78,795 |
| 256 | 151,963 | 115,891 |
| 512 | 182,582 | 154,768 |
| 1024 | 200,054 | 181,796 |
| 2048 | 210,436 | 201,284 |
| 4096 | 213,421 | 211,774 |
| 8192 | 217,494 | 214,570 |

### Private-network RTT

A 256-byte TCP_NODELAY echo probe took 1,000 samples per pair after warmup.
Times include Python processing and scheduling overhead.

| Deployment | Pair | p50 RTT, ms | p95 RTT, ms |
| --- | --- | ---: | ---: |
| same-az | b1–b2 | 0.069 | 0.071 |
| same-az | b1–b3 | 0.039 | 0.041 |
| same-az | b2–b3 | 0.133 | 0.136 |
| multi-az | a–c | 0.700 | 0.704 |
| multi-az | a–b | 0.664 | 0.670 |
| multi-az | c–b | 0.268 | 0.274 |
