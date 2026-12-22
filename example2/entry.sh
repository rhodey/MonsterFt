#!/usr/bin/env bash
cd "$(dirname "$0")"
data_dir="${MONSTERFT_DATA:-data}"
marker="$data_dir/.first-ever-done"
# FT_FIRST_EVER=1 is for first-ever cluster initialization only; omit it on restarts.
has_db=0
for f in "$data_dir"/*.db1; do [ -e "$f" ] && has_db=1 && break; done
if [ ! -e "$marker" ] && [ "$has_db" -eq 0 ]; then
  mkdir -p "$data_dir"
  export FT_FIRST_EVER=1
fi
node_bin="${NODE:-node}"
pids=()

cleanup() {
  trap '' INT TERM
  for pid in "${pids[@]}"; do kill -TERM "$pid" 2>/dev/null || true; done
  for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
  if [ ! -e "$marker" ]; then
    for f in "$data_dir"/*.db1; do [ -e "$f" ] && touch "$marker" && break; done
  fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

"$node_bin" entry.js 1 & pids+=("$!")
"$node_bin" entry.js 2 & pids+=("$!")
"$node_bin" entry.js 3 & pids+=("$!")
"$node_bin" entry.js 4 & pids+=("$!")
wait "${pids[0]}"
exit "$?"
