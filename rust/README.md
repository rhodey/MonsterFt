# MonsterFt

[MonsterFt](https://github.com/rhodey/MonsterFt) for Rust lives here. The Rust crate is given version `0.5.x` even though it follows JS `0.9.x`.

MonsterFt is architected around 5 processes: Gate, Proc A/B/C, Apply and `send` and `localSend` for IPC.

This design lends itself to a very literal JS-to-Rust port with one current-thread Tokio loop per process.

IPC on linux uses [shmem-ipc](https://github.com/diwic/shmem-ipc). IPC on macOS uses [iceoryx2](https://github.com/eclipse-iceoryx/iceoryx2).

The Rust crate will version match the JS upon closer review.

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
| 1 | 0.931ms | 1.637ms |
| 256 | 1.974ms | 2.716ms |
| 512 | 3.040ms | 3.964ms |
| 1024 | 5.341ms | 5.785ms |

#### Throughput

| Batch size | Same-AZ | Multi-AZ |
| ---: | ---: | ---: |
| 1 | 1,710/s | 934/s |
| 256 | 149,868/s | 117,315/s |
| 512 | 184,222/s | 158,443/s |
| 1024 | 208,714/s | 191,659/s |

## License

LOCK HOST, INC. 2026. AGPL-3.0-only.
