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
Same-AZ (`us-east-2b`, pinned leader `3`, Rust `0.5.5`, `jemalloc`) with local
NVMe/ext4/noatime, SQLite WAL/FULL, private TCP, and `FT_IPC_POLL_US=60`. Multi-AZ
columns still reflect the prior `0.5.4` run (`us-east-2a`, `us-east-2b`, and
`us-east-2c`, with `us-east-2c` leading and `w=32` throughput).

Retention, scrub, and repair use library defaults; append timeout is 10 seconds.
One run per configuration: 5-second warmup, then 30 seconds for latency or
20 seconds for throughput, plus draining outstanding work. All trials passed
result, final SYNC, and database-agreement checks.

### Batch latency

One outstanding batch. Times are milliseconds until the **whole batch** returns.

| CMDs per batch | Same-AZ p50 | Same-AZ p95 | Same-AZ p99 | Multi-AZ p50 | Multi-AZ p95 | Multi-AZ p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0.678 | 0.800 | 1.059 | 1.239 | 1.449 | 1.746 |
| 16 | 0.732 | 0.799 | 1.101 | 1.327 | 1.467 | 1.819 |
| 32 | 0.836 | 0.952 | 1.228 | 1.411 | 1.574 | 1.914 |
| 64 | 0.949 | 1.047 | 1.345 | 1.543 | 1.792 | 2.096 |
| 128 | 1.201 | 1.304 | 1.642 | 1.794 | 1.921 | 2.469 |
| 256 | 1.735 | 1.867 | 2.188 | 2.297 | 2.438 | 3.436 |
| 512 | 2.783 | 2.895 | 3.241 | 3.265 | 3.407 | 4.774 |
| 1024 | 4.948 | 5.060 | 5.476 | 5.311 | 5.665 | 7.525 |
| 2048 | 9.300 | 9.446 | 15.303 | 9.249 | 9.411 | 15.210 |
| 4096 | 17.785 | 18.031 | 25.121 | 17.366 | 17.631 | 24.753 |
| 8192 | 34.939 | 35.311 | 43.747 | 34.006 | 34.431 | 42.617 |

### Throughput

16 outstanding batches (`Same-AZ`; `Multi-AZ` still reflects 32 outstanding batches from `0.5.4`). CMD/s counts individual commands, including the time to
drain submitted batches. A backlog exercises paired SYNC/CMD replication.

| CMDs per batch | Same-AZ CMD/s | Multi-AZ CMD/s |
| ---: | ---: | ---: |
| 1 | 1,839 | 1,110 |
| 16 | 25,631 | 16,034 |
| 32 | 47,215 | 30,111 |
| 64 | 79,352 | 53,218 |
| 128 | 118,759 | 87,275 |
| 256 | 157,758 | 127,457 |
| 512 | 192,602 | 167,798 |
| 1024 | 213,638 | 202,917 |
| 2048 | 226,168 | 224,836 |
| 4096 | 230,802 | 240,760 |
| 8192 | 234,658 | 242,974 |

### Private-network RTT

A 256-byte TCP_NODELAY echo probe took 1,000 samples per pair after warmup.
Times include Python processing and scheduling overhead.

| Deployment | Pair | p50 RTT, ms | p95 RTT, ms |
| --- | --- | ---: | ---: |
| same-az | b1–b2 | 0.042 | 0.044 |
| same-az | b1–b3 | 0.058 | 0.060 |
| same-az | b2–b3 | 0.058 | 0.060 |
| multi-az | a–c | 0.931 | 0.935 |
| multi-az | a–b | 0.621 | 0.643 |
| multi-az | c–b | 0.204 | 0.208 |
