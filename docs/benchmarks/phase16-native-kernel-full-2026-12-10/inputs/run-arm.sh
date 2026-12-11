#!/usr/bin/env bash
set -euo pipefail
stage=$(cd "$(dirname "$0")" && pwd)
repo=/Users/udesh/Documents/Code/relay-db
state=${1:?provide a fresh local capture directory}
mode=${2:-dialog}
case "$mode" in
    dialog) ;;
    terminal) ;;
    *) exit 2 ;;
esac
cd "$repo"
shasum -a 256 -c target/phase16-iteration34/candidate.sha256
shasum -a 256 -c target/phase16-iteration34/packed-driver.sha256
mkdir -m 700 "$state"
before="$state/host-before.log"
{
    date -u +%FT%TZ
    /usr/bin/uptime
    /usr/bin/vm_stat
} > "$before"
/opt/homebrew/bin/python3 -B docs/benchmarks/phase16-parallel-iteration29/inputs/host-samples.py > "$state/host-samples.jsonl" &
host_sampler=$!
/opt/homebrew/bin/python3 -B "$stage/fullrun.py" "$state/arm" > "$state/benchmark.log" 2>&1 &
driver=$!
cleanup() {
    if kill -0 "$driver" 2>/dev/null; then kill "$driver" 2>/dev/null || true; fi
    kill "$host_sampler" 2>/dev/null || true
    wait "$host_sampler" 2>/dev/null || true
}
trap cleanup EXIT
if [[ "$mode" == dialog ]]; then
    /opt/homebrew/bin/python3 -B "$stage/arm_kernel.py" "$state"
else
    /opt/homebrew/bin/python3 -B "$stage/arm_kernel.py" "$state" --terminal
fi
wait "$driver"
{
    date -u +%FT%TZ
    /usr/bin/uptime
    /usr/bin/vm_stat
} > "$state/host-after.log"
cat "$state/benchmark.log"
