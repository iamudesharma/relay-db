#!/usr/bin/env bash
# Compare compact framing and checksum preparation independently.
set -eu
repo=$(cd "$(dirname "$0")/../.." && pwd)
out=${1:?new evidence directory}
binary=${2:?frozen factorial capacity executable}
mkdir "$out"
export PYTHONDONTWRITEBYTECODE=1
shasum -a 256 "$binary" "$repo/scripts/phase16/capacity.py" \
    "$repo/crates/relay-server/examples/phase16_capacity.rs" > "$out/inputs.sha256"
overall=0
arm() {
    local name=$1 backend=$2 rate=$3 result=0
    shift 3
    python3 "$repo/scripts/phase16/capacity.py" "$out/$name" "$backend" "$rate" 5 "$@" \
        > "$out/$name.log" 2>&1 || result=$?
    printf '%s=%d\n' "$name" "$result" >> "$out/status.txt"
    if (( result )); then overall=1; fi
}
arm generator32 generator 1200
for mode in default compact prepared both; do
    arm "records32-${mode}-a" native 1200 --binary "$binary" --policy 500 --wal-mode "$mode" --verify-reopen
done
for mode in both prepared compact default; do
    arm "records32-${mode}-b" native 1200 --binary "$binary" --policy 500 --wal-mode "$mode" --verify-reopen
done
for mode in default compact prepared both; do
    arm "records1-${mode}" native 400 --binary "$binary" --policy 500 --records 1 --wal-mode "$mode" --verify-reopen
done
arm records1-shard1 native 400 --binary "$binary" --policy 500 --records 1 --shards 1 --wal-mode default --verify-reopen
arm sqlite-full sqlite 1200 --binary "$binary" --policy 500 --verify-reopen
if [[ $(uname -s) == Darwin ]]; then
    arm sqlite-fullfsync sqlite-device 1200 --binary "$binary" --policy 500 --verify-reopen
fi
printf 'outer_exit=%d\n' "$overall" >> "$out/status.txt"
exit "$overall"
