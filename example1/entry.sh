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
"$node_bin" entry.js
status="$?"
if [ ! -e "$marker" ]; then
  for f in "$data_dir"/*.db1; do [ -e "$f" ] && touch "$marker" && break; done
fi
exit "$status"
