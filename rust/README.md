# MonsterFt

MonsterFt lives [here](https://github.com/rhodey/MonsterFt).

MonsterFt is architected around 4 processes: Gate, Proc A/B, Apply and `send` and `localSend` for IPC.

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
| 1 | 0.944ms | 1.423ms |
| 256 | 2.052ms | 2.483ms |
| 512 | 3.414ms | 3.782ms |
| 1024 | 5.572ms | 6.225ms |

#### Throughput

| Batch size | Same-AZ | Multi-AZ |
| ---: | ---: | ---: |
| 1 | 1,649/s | 989/s |
| 256 | 140,280/s | 115,525/s |
| 512 | 173,244/s | 153,568/s |
| 1024 | 190,272/s | 176,900/s |

## License

LOCK HOST, INC. 2026. AGPL-3.0-only.
