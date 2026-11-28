#!/bin/sh
set -eu

# Stage only runtime inputs: path: flakes otherwise copy ignored build trees.
repo=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
runtime=$(mktemp -d "${TMPDIR:-/tmp}/monsterft-nix.XXXXXX")
trap 'rm -rf "$runtime"' EXIT HUP INT TERM
mkdir "$runtime/nix"
cp "$repo/flake.nix" "$repo/flake.lock" "$runtime/"
cp "$repo/nix/test-runtime.mjs" "$runtime/nix/"

if [ "$#" -eq 0 ]; then set -- bash; fi
docker run --rm \
  --mount "type=bind,source=$runtime,target=/runtime,readonly" \
  --mount "type=bind,source=$repo,target=/work" \
  --mount type=volume,source=monsterft-nix-store,target=/nix \
  --mount type=volume,source=monsterft-nix-node-modules,target=/work/node_modules \
  --workdir /work \
  ghcr.io/nixos/nix@sha256:746280551ddc1c72177d1a597c05eacac86dfaa18d5d649bf86411278bcd5470 \
  nix --extra-experimental-features 'nix-command flakes' \
    --option sandbox false --option cores "${MONSTERFT_NIX_CORES:-2}" --option max-jobs 1 \
    develop --no-update-lock-file path:/runtime --command "$@"
