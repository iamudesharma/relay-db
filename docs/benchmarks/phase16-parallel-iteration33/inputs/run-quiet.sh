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
manifest=docs/benchmarks/phase16-parallel-iteration31/inputs/candidate-and-driver.sha256
for artifact in target/phase16-iteration31/capacity-candidate scripts/phase16/capacity.py; do
    expected=$(awk -v artifact="$artifact" '$2 == artifact {print $1}' "$manifest")
    actual_path=$artifact
    if [[ "$artifact" == target/phase16-iteration31/capacity-candidate ]]; then
        actual_path=$binary
    fi
    actual=$(shasum -a 256 "$actual_path" | awk '{print $1}')
    if [[ -z "$expected" || "$actual" != "$expected" ]]; then
        printf 'Iteration 31 artifact hash mismatch: %s\n' "$actual_path" >&2
        exit 2
    fi
done
shasum -a 256 -c target/phase16-iteration33/packed-driver.sha256
mkdir -p "$out"
python3 -B docs/benchmarks/phase16-parallel-iteration29/inputs/host-samples.py > "$out/host-samples.jsonl" &
sampler=$!
stop_sampler() { kill "$sampler" 2>/dev/null || true; wait "$sampler" 2>/dev/null || true; }
trap stop_sampler EXIT

swapouts() { /usr/bin/vm_stat | awk '/^Swapouts:/{gsub(/\./,"",$2); print $2}'; }
evidence="$out/host-quiet.log"
for attempt in 1 2 3 4 5 6 7 8; do
    old=$(swapouts)
    /usr/bin/top -l 7 -s 20 -n 0 | awk '/^Load Avg|^CPU usage|^VM:/{print}' > "$evidence.$attempt"
    new=$(swapouts)
    summary=$(awk '/^CPU usage:/{if (++samples > 1) {gsub(/%/,"",$7); if ($7+0 >= 60) good++; if (!min || $7+0 < min) min=$7+0}} END{printf "%d %.2f",good,min}' "$evidence.$attempt")
    read -r quiet_samples minimum_idle <<< "$summary"
    printf '%s attempt=%s idle_min_percent=%s idle_samples_at_least_60=%s swapouts_before=%s swapouts_after=%s\n' \
        "$(date -u +%FT%TZ)" "$attempt" "$minimum_idle" "$quiet_samples" "$old" "$new" | tee -a "$evidence"
    if [[ -n "$old" && "$old" == "$new" && "$quiet_samples" -eq 6 ]]; then
        cp "$evidence.$attempt" "$out/host-idle-before.log"
        break
    fi
    if (( attempt == 8 )); then exit 75; fi
done

bash target/phase16-iteration33/run-host-controlled.sh "$out" "$binary"
