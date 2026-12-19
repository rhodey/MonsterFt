# MonsterFt

MonsterFt lives [here](https://github.com/rhodey/MonsterFt).

MonsterFt is architected around 5 processes: Gate, Proc A/B/C, Apply and `send` and `localSend` for IPC.

This design lends itself to a very literal JS-to-Rust port with one current-thread Tokio loop per process.

IPC on linux uses [shmem-ipc](https://github.com/diwic/shmem-ipc). IPC on macOS uses [iceoryx2](https://github.com/eclipse-iceoryx/iceoryx2).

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

[bench/README.md](bench/README.md) (complete)

#### Latency (p95)

| Batch size | Same-AZ | Multi-AZ |
| ---: | ---: | ---: |
| 1 | 0.830ms | 1.563ms |
| 256 | 1.835ms | 2.625ms |
| 512 | 2.910ms | 3.741ms |
| 1024 | 5.102ms | 5.766ms |

#### Throughput

| Batch size | Same-AZ | Multi-AZ |
| ---: | ---: | ---: |
| 1 | 1,958/s | 1,001/s |
| 256 | 161,172/s | 123,373/s |
| 512 | 193,955/s | 161,142/s |
| 1024 | 211,767/s | 194,083/s |

## License

LOCK HOST, INC. 2026. AGPL-3.0-only.
