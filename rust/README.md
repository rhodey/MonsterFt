# MonsterFt

[MonsterFt](https://github.com/rhodey/MonsterFt) for Rust lives here. The Rust crate is given version `0.5.x` even though it follows JS `0.9.x`.

MonsterFt is architected around 5 processes: Gate, Proc A/B/C, Apply and `send` and `localSend` for IPC.

This design lends itself to a very literal JS-to-Rust port with one current-thread Tokio loop per process.

IPC on linux uses [shmem-ipc](https://github.com/diwic/shmem-ipc). IPC on macOS uses [iceoryx2](https://github.com/eclipse-iceoryx/iceoryx2).

The Rust crate will version match the JS upon closer scrutiny.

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
| 1 | 0.948ms | 1.798ms |
| 256 | 2.073ms | 2.840ms |
| 512 | 3.113ms | 3.864ms |
| 1024 | 5.293ms | 5.954ms |

#### Throughput

| Batch size | Same-AZ | Multi-AZ |
| ---: | ---: | ---: |
| 1 | 1,603/s | 906/s |
| 256 | 146,533/s | 114,073/s |
| 512 | 182,466/s | 156,168/s |
| 1024 | 205,916/s | 188,450/s |

## License

LOCK HOST, INC. 2026. AGPL-3.0-only.
