#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
data_dir="example1/data"
marker="$data_dir/.first-ever-done"
# FT_FIRST_EVER=1 is for first-ever cluster initialization only; omit it on restarts.
if [ ! -e "$marker" ] && [ -z "$(ls -A "$data_dir" 2>/dev/null)" ]; then
  mkdir -p "$data_dir"
  touch "$marker"
  export FT_FIRST_EVER=1
fi
exec cargo run --locked --example example1
