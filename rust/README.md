# MonsterFt

MonsterFt for Rust lives here. The Rust crate is given version `0.5.x` even though it follows JS `0.9.x`.

MonsterFt is architected around 5 processes: Gate, Proc A/B/C, Apply and `send` and `localSend` for IPC.

This design lends itself to a very literal JS-to-Rust port with one current-thread Tokio loop per process.

IPC on linux uses [shmem-ipc](https://github.com/diwic/shmem-ipc). IPC on macOS uses [iceoryx2](https://github.com/eclipse-iceoryx/iceoryx2).

The Rust crate will version match the JS upon closer scrutiny.

## Tests

[test/README.md](test/README.md)

```sh
cargo test --all-targets
./example1/entry.sh
./example2/entry.sh
./example3/entry.sh
```

## Bench

[bench/README.md](bench/README.md) (complete)

#### Latency (p95)

| Batch size | Same-AZ | Multi-AZ |
| ---: | ---: | ---: |
| 1 | 0.984ms | 1.707ms |
| 256 | 3.055ms | 3.965ms |
| 512 | 5.070ms | 6.087ms |
| 1024 | 9.179ms | 10.079ms |

#### Throughput

| Batch size | Same-AZ | Multi-AZ |
| ---: | ---: | ---: |
| 1 | 1,598/s | 901/s |
| 256 | 106,086/s | 79,025/s |
| 512 | 111,230/s | 96,228/s |
| 1024 | 120,521/s | 107,797/s |

## License

LOCK HOST, INC. 2026. AGPL-3.0-only.
