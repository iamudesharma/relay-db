#!/usr/bin/env bash
set -euo pipefail

repo=$(cd "$(dirname "$0")/../.." && pwd)
cd "$repo"
out=${1:?provide a fresh capture directory}
binary=${2:?provide the frozen candidate binary}
if [[ -e "$out" ]]; then
    echo "Capture directory already exists: $out" >&2
    exit 2
fi
root=$(dirname "$out")
mkdir -p "$root"
shasum -a 256 -c target/phase16-iteration30/candidate-and-driver.sha256

swapouts() { /usr/bin/vm_stat | awk '/^Swapouts:/{gsub(/\./,"",$2); print $2}'; }
evidence="$out.host-quiet.log"
for attempt in 1 2 3 4 5 6 7 8; do
    old=$(swapouts)
    /usr/bin/top -l 2 -s 10 -n 0 | awk '/^Load Avg|^CPU usage|^VM:/{print}' > "$evidence.$attempt"
    new=$(swapouts)
    idle=$(awk '/^CPU usage:/{gsub(/%/,"",$7); idle=$7} END{print idle}' "$evidence.$attempt")
    printf '%s idle_percent=%s swapouts_before=%s swapouts_after=%s\n' "$(date -u +%FT%TZ)" "$idle" "$old" "$new" | tee -a "$evidence"
    if [[ -n "$old" && "$old" == "$new" ]] && awk -v idle="$idle" 'BEGIN{exit (idle >= 60 ? 0 : 1)}'; then
        break
    fi
    if (( attempt == 8 )); then exit 75; fi
    sleep 20
done

mkdir -p "$out"
/usr/bin/top -l 2 -s 2 -n 0 | awk '/^Load Avg|^CPU usage|^PhysMem|^VM:/{print}' > "$out/host-idle-before.log"
python3 -B docs/benchmarks/phase16-parallel-iteration29/inputs/host-samples.py > "$out/host-samples.jsonl" &
sampler=$!
stop_sampler() { kill "$sampler" 2>/dev/null || true; wait "$sampler" 2>/dev/null || true; }
trap stop_sampler EXIT
bash scripts/phase16/run_host_controlled_i24.sh "$out" "$binary"
