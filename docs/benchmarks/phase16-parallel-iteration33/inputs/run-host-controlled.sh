#!/usr/bin/env bash
# Reproduce the macOS host-controlled 20-minute Native capacity run.
set -euo pipefail

repo=$(cd "$(dirname "$0")/../.." && pwd)
cd "$repo"
out=${1:?provide a fresh capture directory}
binary=${2:?provide the frozen trace-enabled capacity executable}
mkdir -p "$out"
if [[ -e "$out/phases.log" ]]; then
    echo "Capture directory already contains a run" >&2
    exit 2
fi

temp_dir=$(python3 -B -c 'import tempfile; print(tempfile.gettempdir())')
disk=$(df -P "$temp_dir" | awk 'NR == 2 {print $1}')
/usr/sbin/diskutil info -plist "$disk" | python3 -B -c '
import plistlib
import sys
info = plistlib.loads(sys.stdin.buffer.read())
print(info["DeviceIdentifier"], info["APFSContainerReference"], info["FilesystemType"])
' > "$out/database-volume.log"
read -r volume container filesystem < "$out/database-volume.log"
test "$filesystem" = apfs
shasum -a 256 "$binary" scripts/phase16/capacity.py target/phase16-iteration33/capacity.py target/phase16-iteration33/observation_rows.py \
    target/phase16-iteration33/trace-read-overloads.py > "$out/fixture-inputs.sha256"

phase() { printf '%s %s\n' "$1" "$(date -u +%FT%TZ)" >> "$out/phases.log"; }
quiet_preflight() {
    local label=$1 attempt
    for attempt in 1 2 3 4 5; do
        local evidence="$out/$label-$attempt.json"
        python3 -B scripts/phase16/capture_apfs_i24.py --container "$container" --preflight > "$evidence"
        if python3 -B - "$evidence" <<'PY'
import json
import sys
with open(sys.argv[1]) as stream:
    report = json.load(stream)
raise SystemExit(report['recent_update_mount'] is not False)
PY
        then
            cp "$evidence" "$out/$label.json"
            return 0
        fi
        if (( attempt < 5 )); then
            echo 'Recent APFS updater activity, waiting for a quiet interval'
            sleep 30
        fi
    done
    echo 'APFS updater quiet interval remains unconfirmed' >&2
    return 75
}

quiet_preflight generator-preflight
uptime > "$out/generator.host-before.log"
phase 'generator start'
code=0
python3 -B target/phase16-iteration33/capacity.py "$out/generator" generator 1300 30 --records 32 \
    > "$out/generator.log" 2>&1 || code=$?
phase 'generator end'
uptime > "$out/generator.host-after.log"
printf 'generator=%d\n' "$code" > "$out/status.txt"
cat "$out/generator.log"
if (( code )); then exit "$code"; fi

quiet_preflight compact-preflight
uptime > "$out/compact.host-before.log"
start=$(date -u +%FT%TZ)
printf 'compact start %s\n' "$start" >> "$out/phases.log"
/usr/sbin/iostat -d -w 5 -c 246 > "$out/compact.host-io.log" 2>&1 &
io_pid=$!
stop_io() { if [[ $(jobs -pr) == "$io_pid" ]]; then kill "$io_pid" 2>/dev/null || true; fi; }
trap stop_io EXIT
python3 -B target/phase16-iteration33/trace-read-overloads.py "$out/compact" "$binary" \
    --rate 1300 --seconds 1200 > "$out/compact.log" 2>&1 || code=$?
end=$(date -u +%FT%TZ)
printf 'compact end %s\n' "$end" >> "$out/phases.log"
uptime > "$out/compact.host-after.log"
printf 'compact=%d\n' "$code" >> "$out/status.txt"
cat "$out/compact.log"
/usr/bin/pmset -g batt | sed -n '1p' > "$out/compact.power-after.log"
capture_code=0
python3 -B scripts/phase16/capture_apfs_i24.py --container "$container" \
    --start-utc "$start" --end-utc "$end" > "$out/compact.apfs.json" || capture_code=$?
printf 'apfs-log=%d\n' "$capture_code" >> "$out/status.txt"
exit "$code"
