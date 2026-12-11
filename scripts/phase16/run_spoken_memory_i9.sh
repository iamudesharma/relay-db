#!/usr/bin/env bash
# Uses cached models and frozen binaries. Run without parallel timed work.
set -euo pipefail
repo=$(cd "$(dirname "$0")/../.." && pwd)
app=$repo/../voice-duplex
models=$repo/../voice_agents/models
out=${1:?new evidence directory}
dual=${2:?dual backend RelayDB path}
native=${3:?Native-only RelayDB path}
speech=${4:?frozen Voice Duplex speech test executable}
: "${SHERPA_ONNX_LIB_DIR:?Sherpa ONNX runtime location}"

mkdir -p "$out"
llm="$models/llm/LFM2.5-350M-Q5_K_M.gguf"
pocket="$models/tts/pocket/pocket-tts"
zipformer="$models/stt/zipformer-streaming-en-20m"
shasum -a 256 "$llm" "$pocket" "$zipformer"/*.onnx "$zipformer/tokens.txt" \
    "$dual" "$native" "$speech" > "$out/inputs.sha256"
llama-server --version > "$out/llama-version.log" 2>&1

sample_host() {
    uname -srv
    uptime
    vm_stat
    sysctl vm.swapusage
    df -h "$repo"
    ps -axo comm= | awk '/\/(cargo|rustc)$/ { print }'
}
sample_host > "$out/host-before.log"
ports=$(python3 - <<'PY'
import socket
with socket.socket() as a, socket.socket() as b:
    for s in (a, b):
        s.bind(("127.0.0.1", 0))
        print(s.getsockname()[1], end=" ")
PY
)
read -r llm_port tts_port <<< "$ports"
llm_pid=
tts_pid=
cleanup() {
    local code=$?
    trap - EXIT
    for pid in "$llm_pid" "$tts_pid"; do
        if [[ -z $pid ]]; then continue; fi
        kill "$pid" 2>/dev/null || true
        local child_status=0
        wait "$pid" || child_status=$?
        printf 'provider_exit=%d\n' "$child_status" >> "$out/status.txt"
    done
    sample_host > "$out/host-after.log"
    printf 'outer_exit=%d\n' "$code" >> "$out/status.txt"
    exit "$code"
}
trap cleanup EXIT
llama-server -m "$llm" --host 127.0.0.1 --port "$llm_port" --alias local \
    -c 4096 -ngl 99 -np 1 --no-webui > "$out/llm.log" 2>&1 &
llm_pid=$!
HF_HUB_OFFLINE=1 "$pocket" serve --language english_18m_2026-10 --host 127.0.0.1 \
    --port "$tts_port" --quantize > "$out/pocket.log" 2>&1 &
tts_pid=$!
for port in "$llm_port" "$tts_port"; do
    for attempt in {1..90}; do
        if curl -fsS --max-time 1 "http://127.0.0.1:$port/health" > /dev/null 2>&1; then break; fi
        if [[ $attempt == 90 ]]; then exit 1; fi
        sleep .5
    done
done

export DYLD_LIBRARY_PATH="$SHERPA_ONNX_LIB_DIR${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}"
export VOICE_DUPLEX_LOCAL_STT_PROVIDER=zipformer
export VOICE_DUPLEX_LOCAL_ZIPFORMER_DIR="$zipformer"
export VOICE_DUPLEX_LOCAL_TTS_PROVIDER=pocket
export VOICE_DUPLEX_LOCAL_TTS_URL="http://127.0.0.1:$tts_port"
export PYTHONDONTWRITEBYTECODE=1
unset VOICE_DUPLEX_EMBED_ADDR VOICE_DUPLEX_MIXED_LOAD

status=0
backends=(sqlite native)
if [[ ${RELAYDB_SPOKEN_ORIGIN_PREFLIGHT:-0} == 1 || ${RELAYDB_SPOKEN_ONLY_SQLITE:-0} == 1 ]]; then
    backends=(sqlite)
elif [[ ${RELAYDB_SPOKEN_ONLY_NATIVE:-0} == 1 ]]; then
    backends=(native)
else
    python3 "$repo/scripts/phase16/postcall_extraction_evaluation.py" \
        --worker "$app/scripts/postcall-worker.py" --fixture "$repo/scripts/phase16/postcall_holdout_i9.json" \
        --split holdout --arm grounded --model-pid "$llm_pid" --endpoint "http://127.0.0.1:$llm_port/v1" \
        > "$out/extraction-holdout.jsonl" 2> "$out/extraction.stderr" || status=1
fi
for backend in "${backends[@]}"; do
    if [[ $backend == sqlite ]]; then binary=$dual; else binary=$native; fi
    code=0
    options=(--align --backend "$backend")
    if [[ ${RELAYDB_SPOKEN_ORIGIN_PREFLIGHT:-0} == 1 ]]; then options+=(--preflight); fi
    python3 "$repo/scripts/phase16/spoken_memory_i9.py" "${options[@]}" \
        --relaydb "$binary" --app "$app" --speech "$speech" --output "$out/$backend" \
        --llm-url "http://127.0.0.1:$llm_port/v1" > "$out/$backend.jsonl" 2> "$out/$backend.stderr" || code=$?
    printf '%s=%d\n' "$backend" "$code" >> "$out/status.txt"
    if (( code )); then status=1; fi
done
exit "$status"
