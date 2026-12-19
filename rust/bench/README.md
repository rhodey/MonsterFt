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

On December 19, 2026, three AWS `i8g.2xlarge` hosts (8 cores, 64 GiB each) ran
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
| 1 | 0.634 | 0.830 | 0.973 | 1.351 | 1.563 | 1.710 |
| 16 | 0.705 | 0.871 | 1.037 | 1.415 | 1.628 | 1.788 |
| 32 | 0.768 | 0.937 | 1.122 | 1.480 | 1.747 | 2.012 |
| 64 | 0.890 | 1.086 | 1.274 | 1.608 | 1.826 | 2.048 |
| 128 | 1.155 | 1.328 | 1.486 | 1.874 | 2.083 | 2.315 |
| 256 | 1.670 | 1.835 | 2.027 | 2.431 | 2.625 | 2.903 |
| 512 | 2.730 | 2.910 | 3.337 | 3.549 | 3.741 | 4.205 |
| 1024 | 4.954 | 5.102 | 5.878 | 5.617 | 5.766 | 7.012 |
| 2048 | 9.234 | 9.394 | 15.043 | 9.873 | 10.058 | 13.137 |
| 4096 | 17.805 | 18.091 | 25.299 | 18.276 | 18.562 | 25.706 |
| 8192 | 34.970 | 35.424 | 43.540 | 35.773 | 36.200 | 44.357 |

### Throughput

16 outstanding batches. CMD/s counts individual commands, including the time to
drain submitted batches. A backlog exercises paired SYNC/CMD replication.

| CMDs per batch | Same-AZ CMD/s | Multi-AZ CMD/s |
| ---: | ---: | ---: |
| 1 | 1,958 | 1,001 |
| 16 | 27,587 | 15,559 |
| 32 | 49,009 | 27,656 |
| 64 | 81,893 | 49,968 |
| 128 | 121,885 | 84,039 |
| 256 | 161,172 | 123,373 |
| 512 | 193,955 | 161,142 |
| 1024 | 211,767 | 194,083 |
| 2048 | 222,584 | 215,829 |
| 4096 | 230,800 | 224,613 |
| 8192 | 236,501 | 231,102 |

### Private-network RTT

A 256-byte TCP_NODELAY echo probe took 1,000 samples per pair after warmup.
Times include Python processing and scheduling overhead.

| Deployment | Pair | p50 RTT, ms | p95 RTT, ms |
| --- | --- | ---: | ---: |
| same-az | b1–b2 | 0.133 | 0.133 |
| same-az | b1–b3 | 0.133 | 0.133 |
| same-az | b2–b3 | 0.037 | 0.040 |
| multi-az | a–c | 0.986 | 0.992 |
| multi-az | a–b | 0.616 | 0.622 |
| multi-az | c–b | 0.274 | 0.282 |
