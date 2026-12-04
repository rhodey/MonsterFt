# A possible Zig implementation of MonsterFt

One long-term option is to maintain Node.js and Zig implementations, with Zig
providing a native library for embedded deployments. Rust users could still
write both their main program and their Apply callback in Rust.

A Rust crate could link the Zig static library through its C ABI. Rust `main`
would configure and start MonsterFt, submit commands, and shut it down. The
crate would register a function pointer and the Rust closure’s state with Zig.
Inside the Apply worker, Zig would call that function directly. Application
code could use a regular Rust closure returning `Result`, with the unsafe
interop confined to the crate. [Zig library exports](https://ziglang.org/documentation/master/#Exporting-a-C-Library) · [Rust callbacks](https://doc.rust-lang.org/nomicon/ffi.html#callbacks-from-c-code-to-rust-functions)

**SQLite ownership.** Zig and rusqlite would link to one copy of MonsterFt’s
custom SQLite build. Zig would own DB2 and lend its open connection to Rust
through a non-owning rusqlite wrapper. The callback would receive a
`&Connection`, so its SQL runs inside the transaction and savepoint Zig
already opened. Keeping the wrapper alive across callbacks preserves its
statement cache. Rust would drop it before Zig closes DB2.

**Async Apply.** Rust could drive the callback future on the Apply worker’s
Tokio thread while Zig keeps the transaction open. Completion on that thread
would let Zig resume processing. Shutdown must prevent a late commit and keep
DB2 alive until the future releases its borrow. [Existing async Apply example](rust/example3/apply.rs)

Embedded Linux is the closest fit to the current architecture. For an RTOS or
bare-metal target, the first questions are how to provide durable SQLite
WAL/FULL storage and preserve isolation between Gate, Procs A/B/C, and Apply.
