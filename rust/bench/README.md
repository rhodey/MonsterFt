# Benchmarks

Each workload command increments a SQLite counter. The elected leader submits
the workload; results and database agreement are verified after timing.

## Run simulated

Run from the Rust crate directory with Python 3.9+ and the usual Rust build
prerequisites. This starts a local three-node cluster and builds release binaries:

```sh
python3 bench/run.py --profiles lan,az --batch-size 256 --windows 1,32 \
  --warmup 5 --seconds 30 --repeats 1 --artifacts bench/results/local-256
```

Use `--profiles baseline` to run without added network latency.
Both runners accept `--batch-size` from 1 through 8192 and an optional
`--append-timeout-ms` override; omitted timeouts use the library default.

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

Omit `--user` to use your SSH configuration or current username.

Use `--windows 32 --seconds 20` for throughput, and `--profile multi-az` when
hosts span availability zones. Choose fresh artifact directories for each run;
`bench/results/` is ignored by Git. Both runners provide `--help`.

## Results

Three AWS `i8g.2xlarge` hosts (8 cores, 64 GiB RAM each), local NVMe with
ext4/noatime, SQLite WAL/FULL, and private TCP. The same host leads every trial
within each deployment and submits commands locally.

Both deployments were measured on December 3, 2026, using Rust 0.5.2 at
commit `9f0c401` with the benchmark extended to support larger batches.
Same-AZ uses `us-east-2b`; multi-AZ uses `us-east-2a`, `us-east-2b`, and
`us-east-2c`. The same `2b` host leads both deployments.

Retention, scrub, and repair use their current library defaults. Batches of
2048–8192 use `--append-timeout-ms 10000` to accommodate 32 outstanding batches;
smaller batches use the default 1500 ms. This override also raises the inherited
Apply timeout; it does not change the measured workload or library defaults.

Each trial has a 5-second warmup, then 30 seconds for latency or 20 seconds for
throughput, plus draining outstanding work. Same-AZ sizes 1, 256, and 512 report
the median of each metric from two measured runs; size 1024 uses three runs,
including a cross-check with the extended benchmark. Other same-AZ configurations
and every multi-AZ configuration have one measured run. All reported trials
passed the result, final SYNC, and database-agreement checks, with no errors,
restarts, or dropped frames. Final receipts may include a later committed scrub;
the counter must match the workload exactly and receipts must agree across nodes.

### Batch latency

One outstanding batch. Times are milliseconds until the **whole batch** returns.

| CMDs per batch | Same-AZ p50 | Same-AZ p95 | Same-AZ p99 | Multi-AZ p50 | Multi-AZ p95 | Multi-AZ p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0.877 | 0.984 | 1.256 | 1.573 | 1.707 | 2.172 |
| 16 | 0.957 | 1.078 | 1.342 | 1.661 | 2.083 | 2.240 |
| 32 | 1.128 | 1.278 | 1.526 | 1.819 | 2.040 | 2.388 |
| 64 | 1.365 | 1.508 | 1.845 | 2.129 | 2.340 | 2.767 |
| 128 | 1.856 | 2.027 | 2.412 | 2.640 | 2.868 | 3.404 |
| 256 | 2.777 | 3.055 | 3.889 | 3.710 | 3.965 | 4.856 |
| 512 | 4.748 | 5.070 | 5.813 | 5.888 | 6.087 | 7.406 |
| 1024 | 8.711 | 9.179 | 10.811 | 9.683 | 10.079 | 10.819 |
| 2048 | 9.477 | 9.665 | 15.516 | 10.071 | 10.333 | 16.036 |
| 4096 | 18.003 | 18.350 | 25.544 | 18.701 | 19.043 | 26.133 |
| 8192 | 35.131 | 35.702 | 43.747 | 36.036 | 36.535 | 44.730 |

### Throughput

32 outstanding batches. CMD/s counts individual commands, including the time to
drain submitted batches. A backlog exercises paired SYNC/CMD replication.

| CMDs per batch | Same-AZ CMD/s | Multi-AZ CMD/s |
| ---: | ---: | ---: |
| 1 | 1,598 | 901 |
| 16 | 21,854 | 13,020 |
| 32 | 36,413 | 23,961 |
| 64 | 56,535 | 38,123 |
| 128 | 77,853 | 58,152 |
| 256 | 106,086 | 79,025 |
| 512 | 111,230 | 96,228 |
| 1024 | 120,521 | 107,797 |
| 2048 | 218,549 | 208,118 |
| 4096 | 231,817 | 226,187 |
| 8192 | 235,191 | 230,158 |

### Private-network RTT

A separate 256-byte TCP_NODELAY echo probe: 1,000 samples after warmup, including
Python processing and scheduling overhead. Dates and regions match the results
above. `b1`–`b3` are same-AZ hosts; the multi-AZ deployment uses `a`, `c`,
and the same leader `b3`.

| Deployment | Pair | p50 RTT, ms | p95 RTT, ms |
| --- | --- | ---: | ---: |
| same-az | b1–b2 | 0.262 | 0.264 |
| same-az | b1–b3 | 0.133 | 0.135 |
| same-az | b2–b3 | 0.262 | 0.262 |
| multi-az | a–c | 0.998 | 1.002 |
| multi-az | a–b3 | 0.599 | 0.602 |
| multi-az | c–b3 | 0.279 | 0.287 |
