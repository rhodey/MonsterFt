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
| 1 | 0.818ms | 1.545ms |
| 256 | 2.111ms | 2.707ms |
| 512 | 3.094ms | 3.868ms |
| 1024 | 5.440ms | 6.172ms |

#### Throughput

| Batch size | Same-AZ | Multi-AZ |
| ---: | ---: | ---: |
| 1 | 1,882/s | 1,008/s |
| 256 | 151,963/s | 115,891/s |
| 512 | 182,582/s | 154,768/s |
| 1024 | 200,054/s | 181,796/s |

## License

LOCK HOST, INC. 2026. AGPL-3.0-only.
