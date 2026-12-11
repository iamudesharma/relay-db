#!/usr/bin/env bash
# Run exclusively on an idle host. Keep each matrix invocation in a new directory.
set -eu
repo=$(cd "$(dirname "$0")/../.." && pwd)
out=${1:?new evidence directory}
binary=${2:?frozen capacity executable}
stage=${3:-repeat}
rates=${4:-"400 1300 1920"}
mkdir "$out"
export PYTHONDONTWRITEBYTECODE=1
capacity="$repo/scripts/phase16/capacity.py"
shasum -a 256 "$binary" "$capacity" "$0" > "$out/inputs.sha256"
uptime > "$out/host-before.log"
overall=0
arm() {
    local name=$1 backend=$2 rate=$3 records=$4 seconds=$5 result=0
    shift 5
    python3 "$capacity" "$out/$name" "$backend" "$rate" "$seconds" --records "$records" "$@" \
        > "$out/$name.log" 2>&1 || result=$?
    printf '%s=%d\n' "$name" "$result" >> "$out/status.txt"
    if (( result )); then overall=1; fi
}
case "$stage" in
    repeat)
        for rate in $rates; do
            for records in 1 32; do
                prefix="$rate-r$records"
                arm "$prefix-generator" generator "$rate" "$records" 30
                for pair in default-compact compact-default; do
                    for mode in "${pair%-*}" "${pair#*-}"; do
                        arm "$prefix-$pair-$mode" native "$rate" "$records" 30 \
                            --binary "$binary" --wal-mode "$mode" --verify-reopen
                    done
                done
                arm "$prefix-sqlite" sqlite "$rate" "$records" 30 --binary "$binary" --verify-reopen
            done
        done
        ;;
    five-minute)
        for mode in compact default; do
            arm "1300-r32-$mode" native 1300 32 300 --binary "$binary" --wal-mode "$mode" --verify-reopen
        done
        ;;
    pipeline)
        arm "1300-r32-transport" transport 1300 32 30 --binary "$binary"
        for pair in reference-early early-reference; do
            for variant in "${pair%-*}" "${pair#*-}"; do
                flags=()
                if [[ "$variant" == early ]]; then flags+=(--early-document-encoding); fi
                arm "1300-r32-$pair-$variant" native 1300 32 30 \
                    --binary "$binary" --wal-mode compact --verify-reopen ${flags[@]+"${flags[@]}"}
            done
        done
        ;;
    *) echo "Unknown stage $stage" >&2; exit 2 ;;
esac
uptime > "$out/host-after.log"
printf 'outer_exit=%d\n' "$overall" >> "$out/status.txt"
exit "$overall"
