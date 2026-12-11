#!/usr/bin/env bash
set -eu
repo=$(cd "$(dirname "$0")/../.." && pwd)
out=${1:?new evidence directory}
binary=${2:?frozen capacity executable}
stage=${3:?short, long, adaptive or sustained}
mkdir "$out"
export PYTHONDONTWRITEBYTECODE=1
driver="$repo/scripts/phase16/capacity.py"
shasum -a 256 "$binary" "$driver" "$0" > "$out/inputs.sha256"
uptime > "$out/host-before.log"
overall=0
arm() {
    local label=$1 backend=$2 rate=$3 records=$4 duration=$5 code=0
    shift 5
    python3 "$driver" "$out/$label" "$backend" "$rate" "$duration" --records "$records" "$@" \
        > "$out/$label.log" 2>&1 || code=$?
    printf '%s=%d\n' "$label" "$code" >> "$out/status.txt"
    if (( code )); then overall=1; fi
}
native() {
    local label=$1 mode=$2 rate=$3 records=$4 duration=$5
    shift 5
    arm "$label" native "$rate" "$records" "$duration" --binary "$binary" \
        --wal-mode "$mode" --timeline --verify-reopen "$@"
}
case "$stage" in
    short)
        arm generator generator 1300 32 30
        native main-default-a default 1300 32 30
        native main-compact-a compact 1300 32 30
        native main-compact-b compact 1300 32 30
        native main-default-b default 1300 32 30
        arm sqlite sqlite 1300 32 30 --binary "$binary" --timeline --verify-reopen
        for spec in "400:1" "1920:32"; do
            IFS=: read -r rate records <<< "$spec"
            native "$rate-compact" compact "$rate" "$records" 20
            native "$rate-default" default "$rate" "$records" 20
        done
        ;;
    long)
        native compact compact 1300 32 300
        native default default 1300 32 300
        ;;
    adaptive)
        native fixed-a compact 1300 32 45
        native adaptive-a compact 1300 32 45 --adaptive-groups
        native adaptive-b compact 1300 32 45 --adaptive-groups
        native fixed-b compact 1300 32 45
        ;;
    sustained) native compact compact 1300 32 1200 ;;
    *) exit 2 ;;
esac
uptime > "$out/host-after.log"
printf 'outer_exit=%d\n' "$overall" >> "$out/status.txt"
exit "$overall"
