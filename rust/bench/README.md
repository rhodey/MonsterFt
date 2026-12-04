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

December 3, 2026, Rust 0.5.2: three AWS `i8g.2xlarge` hosts (8 cores, 64 GiB
each), local NVMe/ext4/noatime, SQLite WAL/FULL, and private TCP. Same-AZ uses
`us-east-2b`; multi-AZ uses `2a`, `2b`, and `2c`. The same `2b` host leads both.

Retention, scrub, and repair use library defaults; append timeout is 10 seconds.
One run per configuration: 5-second warmup, then 30 seconds for latency or
20 seconds for throughput, plus draining outstanding work. All trials passed
result, final SYNC, and database-agreement checks.

### Batch latency

One outstanding batch. Times are milliseconds until the **whole batch** returns.

| CMDs per batch | Same-AZ p50 | Same-AZ p95 | Same-AZ p99 | Multi-AZ p50 | Multi-AZ p95 | Multi-AZ p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0.873 | 0.948 | 1.250 | 1.579 | 1.798 | 2.186 |
| 16 | 0.932 | 1.028 | 1.309 | 1.662 | 1.792 | 2.243 |
| 32 | 1.012 | 1.121 | 1.421 | 1.717 | 1.838 | 2.306 |
| 64 | 1.165 | 1.267 | 1.642 | 1.870 | 2.002 | 2.490 |
| 128 | 1.518 | 1.831 | 2.226 | 2.120 | 2.271 | 2.873 |
| 256 | 1.933 | 2.073 | 3.056 | 2.658 | 2.840 | 3.773 |
| 512 | 2.972 | 3.113 | 4.461 | 3.661 | 3.864 | 5.184 |
| 1024 | 5.131 | 5.293 | 7.380 | 5.728 | 5.954 | 8.011 |
| 2048 | 9.307 | 9.528 | 15.304 | 9.994 | 10.226 | 15.999 |
| 4096 | 17.602 | 17.879 | 25.153 | 18.189 | 18.528 | 25.806 |
| 8192 | 34.108 | 34.640 | 42.806 | 35.102 | 35.546 | 43.846 |

### Throughput

32 outstanding batches. CMD/s counts individual commands, including the time to
drain submitted batches. A backlog exercises paired SYNC/CMD replication.

| CMDs per batch | Same-AZ CMD/s | Multi-AZ CMD/s |
| ---: | ---: | ---: |
| 1 | 1,603 | 906 |
| 16 | 22,652 | 13,418 |
| 32 | 41,230 | 25,306 |
| 64 | 69,953 | 45,048 |
| 128 | 106,652 | 75,618 |
| 256 | 146,533 | 114,073 |
| 512 | 182,466 | 156,168 |
| 1024 | 205,916 | 188,450 |
| 2048 | 223,200 | 215,263 |
| 4096 | 234,048 | 228,003 |
| 8192 | 238,598 | 237,057 |

### Private-network RTT

A separate 256-byte TCP_NODELAY echo probe: 1,000 samples after warmup, including
Python processing and scheduling overhead. Dates and regions match the results
above. `b1`–`b3` are same-AZ hosts; the multi-AZ deployment uses `a`, `c`,
and the same leader `b3`.

| Deployment | Pair | p50 RTT, ms | p95 RTT, ms |
| --- | --- | ---: | ---: |
| same-az | b1–b2 | 0.068 | 0.070 |
| same-az | b1–b3 | 0.068 | 0.069 |
| same-az | b2–b3 | 0.053 | 0.056 |
| multi-az | a–c | 1.001 | 1.005 |
| multi-az | a–b3 | 0.597 | 0.600 |
| multi-az | c–b3 | 0.280 | 0.285 |
