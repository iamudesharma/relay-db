#!/usr/bin/env bash
# Exercise the generated checkpoint, existing memory approval and reopen on both backends.
set -eu
repo=$(cd "$(dirname "$0")/../.." && pwd)
out=${1:?new evidence directory}
dual=${2:?frozen dual release}
native=${3:?frozen Native-only release}
contract=${4:?Voice Duplex store-contract test executable}
mkdir "$out"
export PYTHONDONTWRITEBYTECODE=1
app="$repo/../voice-duplex"
shasum -a 256 "$dual" "$native" "$contract" \
    "$app/scripts/postcall-worker.py" "$app/scripts/postcall_summary.py" \
    "$repo/scripts/phase16/postcall_approval_fixture.py" > "$out/inputs.sha256"
overall=0
run() {
    local name=$1 result=0
    shift
    "$@" > "$out/$name.jsonl" 2> "$out/$name.stderr" || result=$?
    printf '%s=%d\n' "$name" "$result" >> "$out/status.txt"
    if (( result )); then overall=1; fi
}
run checkpoint-unit python3 "$repo/scripts/phase16/test_voice_summary_checkpoint.py"
run initial-review-unit python3 "$app/scripts/test-postcall-review.py"
run adaptive-review-unit python3 "$repo/scripts/phase16/test_postcall_adaptive.py"
run sqlite python3 "$repo/scripts/phase16/postcall_approval_fixture.py" --app "$app" \
    --contract "$contract" --relaydb "$dual" --output "$out/sqlite" --summary-revisions 96 --stub-model
run native python3 "$repo/scripts/phase16/postcall_approval_fixture.py" --app "$app" \
    --contract "$contract" --relaydb "$native" --native --output "$out/native" --summary-revisions 96 --stub-model
printf 'outer_exit=%d\n' "$overall" >> "$out/status.txt"
exit "$overall"
