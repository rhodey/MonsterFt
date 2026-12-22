#!/usr/bin/env bash
cd "$(dirname "$0")"
data_dir="${MONSTERFT_DATA:-data}"
marker="$data_dir/.first-ever-done"
# FT_FIRST_EVER=1 is for first-ever cluster initialization only; omit it on restarts.
if [ ! -e "$marker" ] && [ -z "$(ls -A "$data_dir" 2>/dev/null)" ]; then
  mkdir -p "$data_dir"
  touch "$marker"
  export FT_FIRST_EVER=1
fi
node_bin="${NODE:-node}"
pids=()
server_pid=''

cleanup() {
  trap '' INT TERM
  for pid in "${pids[@]}"; do kill -TERM "$pid" 2>/dev/null || true; done
  for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
  if [ -n "$server_pid" ]; then
    kill -TERM "$server_pid" 2>/dev/null || true
    wait "$server_pid" 2>/dev/null || true
  fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

export MONSTERFT_HTTP_PORT="${MONSTERFT_HTTP_PORT:-43000}"
export MONSTERFT_FACT_URL="http://127.0.0.1:${MONSTERFT_HTTP_PORT}/facts"
"$node_bin" server.js & server_pid="$!"
"$node_bin" -e '
const net = require("node:net")
const port = Number(process.env.MONSTERFT_HTTP_PORT)
const deadline = Date.now() + 5000
const probe = () => {
  const s = net.connect(port, "127.0.0.1")
  s.once("connect", () => { s.destroy(); process.exit(0) })
  s.once("error", () => {
    s.destroy()
    if (Date.now() >= deadline) { process.exit(1) }
    setTimeout(probe, 25)
  })
}
probe()
' || { wait "$server_pid" 2>/dev/null || true; exit 1; }

"$node_bin" entry.js 1 & pids+=("$!")
"$node_bin" entry.js 2 & pids+=("$!")
"$node_bin" entry.js 3 & pids+=("$!")
"$node_bin" entry.js 4 & pids+=("$!")
wait "${pids[0]}"
exit "$?"
