# Node runtime

MonsterFt uses pinned Nixpkgs Node 26.13.1 and a custom SQLite 3.54.0 build.
The build adds `SQLITE_ENABLE_DBPAGE_VTAB` and retains
`SQLITE_ENABLE_SESSION` and `SQLITE_ENABLE_PREUPDATE_HOOK`. `flake.lock` fixes
the Nixpkgs revision, which pins both source versions, hashes, and build flags.
The flake targets Apple Silicon macOS and Linux on arm64 or x86-64.

Upstream's downloaded Node binary embeds SQLite. Nixpkgs instead compiles Node
with `--shared-sqlite`, so its SQLite library can be replaced without rebuilding
Node or V8. The flake uses Nixpkgs' `replaceDirectDependencies` to copy the cached
Node package with its SQLite store reference changed to the custom library.
It also changes npm's references to use that copied Node and re-signs the copied
Node executable on Darwin, preserving its identifier, entitlements, and flags.
Child processes launched through `process.execPath`
use the same library without `LD_LIBRARY_PATH` or `DYLD_LIBRARY_PATH` settings.

With Nix installed and flakes enabled:

```sh
nix build --no-link .#nodejs
nix flake check
nix develop --command npm ci
nix develop --command npm test
nix develop --command npm run test:types
```

The development shell supplies the custom Node and npm, Python, and a C/C++
compiler for native dependencies. Run every member with this same runtime.
The first build compiles SQLite and downloads cached Node; later builds reuse
the local Nix store. Keep `secure_delete` consistent across DB1 owners: the
pinned Nix SQLite build defaults to ON, unlike upstream Node's embedded SQLite
default of OFF. The runtime test records the complete SQLite compile options.

On a machine with Docker but no host Nix installation, use:

```sh
./nix/run.sh node nix/test-runtime.mjs
./nix/run.sh npm ci
./nix/run.sh npm test
./nix/run.sh npm run test:types
```

The wrapper uses a pinned official Nix container image, the persistent Docker
volume `monsterft-nix-store`, and a separate `monsterft-nix-node-modules` volume.
It mounts the checkout at `/work`, with Linux dependencies covering only
`/work/node_modules`; host dependencies are untouched. It stages just the flake,
lock file, and runtime test in `/runtime`, so ignored files such as
`rust/target` are not copied into the Nix store. Source edits remain visible in
the container, including untracked files. Set `MONSTERFT_NIX_CORES` to adjust
compile parallelism; the default is two jobs. A fresh CI runner can use the same
commands.

The build runs [nix/test-runtime.mjs](nix/test-runtime.mjs) through the actual
`node:sqlite` binding. The test verifies DBPAGE reads, rejected writes with the
normal defensive setting, committed page installation, rollback, growth,
truncation, reopening, integrity, WAL/FULL, and public session patchset capture.
It never applies a patchset or changeset. `nix flake check` also exposes this
runtime test as a check; the MonsterFt suites run separately with `npm test`.
The test also launches a child through `process.execPath` with loader environment
overrides removed and verifies DBPAGE reads and patchset capture there.

Dedicated page installers open an in-memory controller with
`new DatabaseSync(':memory:', { defensive: false })` and attach the recipient.
Ordinary connections keep defensive mode enabled. Node also exposes
`enableDefensive(false)` if changing an already-open dedicated connection is
needed. This setting is required for writes through `sqlite_dbpage`.

Upstream references: [Node SQLite API](https://nodejs.org/api/sqlite.html),
[pinned Nixpkgs Node build](https://github.com/NixOS/nixpkgs/blob/332be32d7d0c4a8958a51915e145e99171b16107/pkgs/development/web/nodejs/nodejs.nix),
[Nix dependency replacement](https://github.com/NixOS/nixpkgs/blob/332be32d7d0c4a8958a51915e145e99171b16107/pkgs/build-support/replace-direct-dependencies.nix),
and [official Nix Docker usage](https://nix.dev/manual/nix/2.31/installation/installing-docker).
