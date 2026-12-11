#!/usr/bin/env bash
# Run the two frozen 20-minute arms serially after short quiet-host checks.
set -euo pipefail
repo=$(cd "$(dirname "$0")/../.." && pwd)
cd "$repo"
root=${1:?fresh pair directory required}
tools_dir=target/phase16-iteration29
mkdir -p "$root"

swapouts() { /usr/bin/vm_stat | awk '/^Swapouts:/{gsub(/\./,"",$2); print $2}'; }
quiet_start() {
    local arm=$1 evidence=$2 attempt old new idle
    for attempt in 1 2 3 4 5 6 7 8; do
        old=$(swapouts)
        /usr/bin/top -l 2 -s 10 -n 0 | awk '/^Load Avg|^CPU usage|^VM:/{print}' > "$evidence.$attempt"
        new=$(swapouts)
        idle=$(awk '/^CPU usage:/{gsub(/%/,"",$7); idle=$7} END{print idle}' "$evidence.$attempt")
        printf '%s arm=%s idle_percent=%s swapouts_before=%s swapouts_after=%s\n' "$(date -u +%FT%TZ)" "$arm" "$idle" "$old" "$new" | tee -a "$evidence"
        if [[ -n "$old" && "$old" == "$new" ]] && awk -v idle="$idle" 'BEGIN{exit (idle >= 60 ? 0 : 1)}'; then
            return 0
        fi
        sleep 20
    done
    return 75
}

shasum -a 256 -c "$tools_dir/frozen-fixtures.sha256"
for iteration in 27 28; do
    arm="iteration${iteration}"
    out="$root/$arm"
    if [[ -e "$out" ]]; then
        echo "Capture directory already exists: $out" >&2
        exit 2
    fi
    quiet_start "$arm" "$root/$arm.host-quiet.log"
    bash "$tools_dir/run-arm.sh" "$out" "target/phase16-iteration${iteration}/capacity-candidate"
done
