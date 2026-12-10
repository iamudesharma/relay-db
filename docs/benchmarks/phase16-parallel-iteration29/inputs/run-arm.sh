#!/usr/bin/env bash
set -euo pipefail
repo=$(cd "$(dirname "$0")/../.." && pwd)
cd "$repo"
out=${1:?fresh arm directory required}
binary=${2:?frozen binary required}
mkdir -p "$out"
/usr/bin/top -l 2 -s 2 -n 0 | awk '/^Load Avg|^CPU usage|^PhysMem|^VM:/{print}' > "$out/host-idle-before.log"
python3 -B target/phase16-iteration29/host-samples.py > "$out/host-samples.jsonl" &
sampler=$!
stop_sampler() { kill "$sampler" 2>/dev/null || true; wait "$sampler" 2>/dev/null || true; }
trap stop_sampler EXIT
bash scripts/phase16/run_host_controlled_i24.sh "$out" "$binary"
