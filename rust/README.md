# MonsterFt

MonsterFt lives [here](https://github.com/rhodey/MonsterFt).

MonsterFt is architected around 5 processes: Gate, Proc A/B/C, Apply and `send` and `localSend` for IPC.

This design lends itself to a very literal JS-to-Rust port with one current-thread Tokio loop per process.

IPC on linux uses [shmem-ipc](https://github.com/diwic/shmem-ipc). IPC on macOS uses [iceoryx2](https://github.com/eclipse-iceoryx/iceoryx2).

The Rust crate will version match the JS soon.

## Build

Add to .cargo/config.toml:

```toml
[env]
LIBSQLITE3_FLAGS = "SQLITE_ENABLE_DBPAGE_VTAB SQLITE_DEFAULT_DEFENSIVE"
```

## Tests

```sh
cargo fmt --all --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
./example1/entry.sh
./example2/entry.sh
./example3/entry.sh
python3 test/supervised_fault_smoke.py --no-build
```

## Bench

[bench/README.md](/rust/bench/README.md) (complete)

#### Latency (p95)

| Batch size | Same-AZ | Multi-AZ |
| ---: | ---: | ---: |
| 1 | 0.860ms | 1.449ms |
| 256 | 1.886ms | 2.438ms |
| 512 | 3.223ms | 3.407ms |
| 1024 | 4.976ms | 5.665ms |

#### Throughput

| Batch size | Same-AZ | Multi-AZ |
| ---: | ---: | ---: |
| 1 | 1,796/s | 1,110/s |
| 256 | 156,299/s | 127,457/s |
| 512 | 195,144/s | 167,798/s |
| 1024 | 218,336/s | 202,917/s |

## License

LOCK HOST, INC. 2026. AGPL-3.0-only.
