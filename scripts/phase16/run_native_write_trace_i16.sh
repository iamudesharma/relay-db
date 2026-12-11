#!/usr/bin/env bash
# Run one traced arm on an isolated, disposable loopback fixture.
set -eu
repo=$(cd "$(dirname "$0")/../.." && pwd)
cd "$repo"
prefix=${1:?capture prefix}
binary=${2:?frozen fixture executable}
rate=${3:?offers per second}
seconds=${4:?offer window}
records=${5:?records per write}
shift 5
export PYTHONDONTWRITEBYTECODE=1
mkdir -p "$(dirname "$prefix")"
code=0
python3 scripts/phase16/capacity.py "$prefix" native "$rate" "$seconds" \
    --binary "$binary" --records "$records" --wal-mode compact \
    --trace-writes --timeline --verify-reopen "$@" > "$prefix.log" 2>&1 || code=$?
if [[ -s "$prefix.native-trace.jsonl" && -s "$prefix.http-trace.jsonl" && -s "$prefix.json" ]]; then
    python3 scripts/phase16/analyze_native_writes_i16.py "$prefix" > "$prefix.attribution.json" || code=$?
fi
printf '%s=%d\n' "$(basename "$prefix")" "$code" >> "$(dirname "$prefix")/status.txt"
exit "$code"
