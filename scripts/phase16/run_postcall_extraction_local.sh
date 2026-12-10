#!/usr/bin/env bash
# Use a cached local model and frozen application and database executables.
set -euo pipefail

repo=$(cd -- "$(dirname -- "$0")/../.." && pwd)
cd "$repo"
out=${1:?new output directory}
model=${2:?local GGUF model path}
dual=${3:?SQLite-capable RelayDB executable}
native=${4:?Native-only RelayDB executable}
contract=${5:?frozen Voice Duplex store_contract executable}
run_fixture=${6:-0}
app=$(cd -- "${VOICE_DUPLEX_REPO:-"$repo/../voice-duplex"}" && pwd)
fixture="$repo/docs/benchmarks/phase16-iteration8-postcall/extraction-fixture.json"
worker="$app/scripts/postcall-worker.py"
export PYTHONDONTWRITEBYTECODE=1

mkdir "$out"
pid=""
cleanup() {
    local launcher_exit=$?
    local model_exit=null model_stop_requested=false
    trap - EXIT
    if [[ -n $pid ]]; then
        if kill "$pid" 2>/dev/null; then
            model_stop_requested=true
        fi
        model_exit=0
        wait "$pid" 2>/dev/null || model_exit=$?
    fi
    printf '{"exit_code":%d,"model_exit":%s,"model_stop_requested":%s}\n' \
        "$launcher_exit" "$model_exit" "$model_stop_requested" > "$out/run-status.json"
    exit "$launcher_exit"
}
trap cleanup EXIT

shasum -a 256 "$model" "$dual" "$native" "$contract" "$worker" \
    "$app/scripts/postcall_review.py" "$fixture" "$0" \
    scripts/phase16/postcall_extraction_evaluation.py scripts/phase16/postcall_approval_fixture.py \
    > "$out/inputs.sha256"
{
    uname -srv
    uptime
    sysctl vm.swapusage
    df -h .
    printf 'compiler process count: '
    (pgrep -x cargo || true; pgrep -x rustc || true) | wc -l
} > "$out/host-before.log"
llama-server --version > "$out/llama-version.log" 2>&1

port=$(python3 - <<'PY'
import socket
with socket.socket() as sock:
    sock.bind(("127.0.0.1", 0))
    print(sock.getsockname()[1])
PY
)
llama-server -m "$model" --host 127.0.0.1 --port "$port" --alias local \
    -c 4096 -ngl 99 -np 1 --no-webui > "$out/llama.log" 2>&1 &
pid=$!
for attempt in {1..60}; do
    if curl --fail --silent --max-time 1 "http://127.0.0.1:$port/health" >/dev/null; then
        break
    fi
    if [[ $attempt == 60 ]] || ! kill -0 "$pid" 2>/dev/null; then
        printf 'Local model did not reach the ready state.\n' >&2
        exit 1
    fi
    sleep 0.5
done
endpoint="http://127.0.0.1:$port/v1"
failed=0
run() {
    local name=$1 code=0
    shift
    "$@" > "$out/$name.jsonl" 2> "$out/$name.stderr" || code=$?
    printf '%s=%d\n' "$name" "$code" >> "$out/status.txt"
    if (( code != 0 )); then
        failed=1
    fi
}
for split in development holdout; do
    run "$split" python3 scripts/phase16/postcall_extraction_evaluation.py \
        --worker "$worker" --fixture "$fixture" --split "$split" \
        --endpoint "$endpoint" --model-pid "$pid"
done
if [[ $run_fixture == 1 ]]; then
    run approval-sqlite python3 scripts/phase16/postcall_approval_fixture.py \
        --relaydb "$dual" --app "$app" --contract "$contract" \
        --output "$out/sqlite" --endpoint "$endpoint"
    run approval-native python3 scripts/phase16/postcall_approval_fixture.py \
        --relaydb "$native" --app "$app" --contract "$contract" \
        --output "$out/native" --endpoint "$endpoint" --native
fi
exit "$failed"
