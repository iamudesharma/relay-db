#!/usr/bin/env bash
# Evaluate the pinned local extractor and retain outer and child outcomes.
set -euo pipefail

repo=$(cd -- "$(dirname -- "$0")/../.." && pwd)
cd "$repo"
out=${1:?new output directory}
model=${2:?local GGUF model path}
stage=${3:?pilot, development or holdout}
app=$(cd -- "${VOICE_DUPLEX_REPO:-"$repo/../voice-duplex"}" && pwd)
llama=$(command -v llama-server)
worker="$app/scripts/postcall-worker.py"
evaluator=scripts/phase16/postcall_extraction_evaluation.py
fixture=${POSTCALL_EVALUATION_FIXTURE:-scripts/phase16/postcall_holdout_i10.json}
arms=${POSTCALL_EVALUATION_ARMS:-grounded-vs-adaptive}
archived=scripts/phase16/postcall_holdout_i9.json
export PYTHONDONTWRITEBYTECODE=1 VOICE_DUPLEX_TRANSCRIPT_RETENTION_DAYS=30

case "$stage" in
    pilot|development|holdout) ;;
    *) printf 'Expected pilot, development or holdout.\n' >&2; exit 2 ;;
esac
mkdir -- "$out"
pid=""

host() {
    uname -srv
    uptime
    sysctl hw.model hw.ncpu hw.memsize vm.swapusage
    df -h .
    ps -axo comm= | awk '/(cargo|rustc|llama-server|pocket-tts)$/ { print }'
}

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
    host > "$out/host-after.log" || true
    exit "$launcher_exit"
}
trap cleanup EXIT

host > "$out/host-before.log"
shasum -a 256 "$llama" "$model" "$worker" "$app/scripts/postcall_review.py" \
    "$app/scripts/postcall_summary.py" "$fixture" "$archived" "$0" "$evaluator" > "$out/inputs.sha256"
tar -czf "$out/source.tar.gz" "$fixture" "$archived" "$evaluator" \
    scripts/phase16/run_adaptive_postcall_i10.sh -C "$app" \
    scripts/postcall-worker.py scripts/postcall_review.py scripts/postcall_summary.py
shasum -a 256 "$out/source.tar.gz" > "$out/source.sha256"
{
    git rev-parse HEAD
    git -C "$app" rev-parse HEAD
} > "$out/source-heads.txt"
"$llama" --version > "$out/llama-version.log" 2>&1
port=$(python3 - <<'PY'
import socket

with socket.socket() as sock:
    sock.bind(("127.0.0.1", 0))
    print(sock.getsockname()[1])
PY
)
"$llama" -m "$model" --host 127.0.0.1 --port "$port" --alias local \
    -c 4096 -ngl 99 -np 1 --no-webui > "$out/llama.log" 2>&1 &
pid=$!
for attempt in {1..60}; do
    if curl --fail --silent --max-time 1 "http://127.0.0.1:$port/health" >/dev/null; then
        break
    fi
    if [[ $attempt == 60 ]] || ! kill -0 "$pid" 2>/dev/null; then
        printf 'Local model did not reach readiness.\n' >&2
        exit 1
    fi
    sleep 0.5
done

failed=0
run() {
    local capture=$1 dataset=$2 split=$3 code=0
    shift 3
    python3 "$evaluator" --worker "$worker" --fixture "$dataset" --split "$split" \
        --arm "$arms" --model-pid "$pid" \
        --endpoint "http://127.0.0.1:$port/v1" "$@" \
        > "$out/$capture.jsonl" 2> "$out/$capture.stderr" || code=$?
    printf '%s=%d\n' "$capture" "$code" >> "$out/status.txt"
    if (( code != 0 )); then
        failed=1
    fi
}
if [[ $stage == pilot ]]; then
    run archived-i9-replay "$archived" holdout --capture-followup
    run development "$fixture" development --capture-followup
else
    run "$stage" "$fixture" "$stage"
fi
exit "$failed"
