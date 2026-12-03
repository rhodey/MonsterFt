#!/usr/bin/env bash
cd "$(dirname "$0")"
node_bin="${NODE:-node}"
exec "$node_bin" entry.js
