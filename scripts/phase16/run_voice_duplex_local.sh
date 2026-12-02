#!/usr/bin/env bash
# Run only pre-built executables and cached model assets. Run after build activity.
set -euo pipefail

repo=$(cd -- "$(dirname -- "$0")/../.." && pwd)
app=$(cd -- "${VOICE_DUPLEX_REPO:-"$repo/../voice-duplex"}" && pwd)
models=$(cd -- "${VOICE_AGENTS_ROOT:-"$repo/../voice_agents"}/models" && pwd)
out=${1:?new output directory}
dual=${2:?dual RelayDB release executable}
native=${3:?Native-only RelayDB release executable}
contract=${4:?Voice Duplex store_contract executable}
duplex=${5:?Voice Duplex duplex_e2e executable}
speech=${6:?Voice Duplex local_models_benchmark executable}
smoke=${7:?Voice Duplex local_models_smoke executable}
: "${SHERPA_ONNX_LIB_DIR:?directory containing the local Sherpa ONNX libraries}"
export DYLD_LIBRARY_PATH="$SHERPA_ONNX_LIB_DIR${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}"

mkdir "$out"
llm="$models/llm/LFM2.5-350M-Q5_K_M.gguf"
embed="$models/embeddings/all-MiniLM-L6-v2-Q8_0.gguf"
pocket="$models/tts/pocket/pocket-tts"
zipformer="$models/stt/zipformer-streaming-en-20m"
sample="$zipformer/test_wavs/0.wav"
shasum -a 256 "$dual" "$native" "$contract" "$duplex" "$speech" "$smoke" \
    "$llm" "$embed" "$pocket" "$sample" "$zipformer"/*.onnx "$zipformer/tokens.txt" \
    > "$out/executables-and-models.sha256"
llama-server --version > "$out/llama-version.log" 2>&1

host_sample() {
    uname -srv
    uptime
    vm_stat
    sysctl vm.swapusage
    df -h "$repo"
    for name in cargo rustc; do
        printf '%s processes\n' "$name"
        pgrep -x "$name" | wc -l || true
    done
}
host_sample > "$out/host-before.log"

ports=$(python3 - <<'PY'
import socket
with socket.socket() as model, socket.socket() as embedding, socket.socket() as tts:
    for listener in (model, embedding, tts):
        listener.bind(("127.0.0.1", 0))
        print(listener.getsockname()[1], end=" ")
PY
)
read -r llm_port embed_port tts_port <<< "$ports"
pids=()
cleanup() {
    local run_exit=$?
    trap - EXIT
    if [[ ${#pids[@]} -gt 0 ]]; then
        kill "${pids[@]}" 2>/dev/null || true
        wait "${pids[@]}" 2>/dev/null || true
    fi
    host_sample > "$out/host-after.log" || true
    printf '{"exit_code":%d}\n' "$run_exit" > "$out/run-status.json"
    exit "$run_exit"
}
trap cleanup EXIT

llama-server -m "$llm" --host 127.0.0.1 --port "$llm_port" \
    -c 4096 -ngl 99 -np 1 --no-webui > "$out/llama.log" 2>&1 &
pids+=("$!")
llama-server -m "$embed" --host 127.0.0.1 --port "$embed_port" \
    --embedding --pooling mean --alias minilm-384 -c 512 -np 1 --no-webui \
    > "$out/embedding.log" 2>&1 &
pids+=("$!")
HF_HUB_OFFLINE=1 "$pocket" serve --language english_18m_2026-10 --host 127.0.0.1 \
    --port "$tts_port" --quantize > "$out/pocket.log" 2>&1 &
pids+=("$!")

for port in "$llm_port" "$embed_port" "$tts_port"; do
    for attempt in {1..90}; do
        if curl --fail --silent --max-time 2 "http://127.0.0.1:$port/health" > /dev/null; then
            break
        fi
        if [[ $attempt == 90 ]]; then
            printf 'Local provider did not report ready on %s\n' "$port" >&2
            exit 1
        fi
        sleep 0.5
    done
done

export VOICE_DUPLEX_LOCAL_STT_PROVIDER=zipformer
export VOICE_DUPLEX_LOCAL_ZIPFORMER_DIR="$zipformer"
export VOICE_DUPLEX_LOCAL_SAMPLE_WAV="$sample"
export VOICE_DUPLEX_LOCAL_LLM_URL="http://127.0.0.1:$llm_port/v1"
export VOICE_DUPLEX_LOCAL_TTS_PROVIDER=pocket
export VOICE_DUPLEX_LOCAL_TTS_URL="http://127.0.0.1:$tts_port"
export VOICE_DUPLEX_EMBED_ADDR="127.0.0.1:$embed_port"
export VOICE_DUPLEX_EMBED_MODEL=minilm-384
export VOICE_DUPLEX_EMBED_DIMENSIONS=384
export VOICE_DUPLEX_EMBED_REVISION
VOICE_DUPLEX_EMBED_REVISION=$(shasum -a 256 "$embed" | awk '{print $1}')

curl --fail --silent --max-time 20 -o /dev/null -F 'text=Hello.' "$VOICE_DUPLEX_LOCAL_TTS_URL/tts"
curl --fail --silent --max-time 20 -o /dev/null \
    -H 'Content-Type: application/json' \
    -d '{"model":"local","messages":[{"role":"user","content":"Hello."}],"max_tokens":1}' \
    "$VOICE_DUPLEX_LOCAL_LLM_URL/chat/completions"
curl --fail --silent --max-time 20 -o /dev/null \
    -H 'Content-Type: application/json' -d '{"model":"minilm-384","input":"warmup"}' \
    "http://$VOICE_DUPLEX_EMBED_ADDR/v1/embeddings"

engines=(sqlite native)
mock_runs=10
if [[ ${VOICE_DUPLEX_SCREEN_ONLY:-0} == 1 ]]; then
    engines=(sqlite)
    mock_runs=1
fi
status=0
for engine in "${engines[@]}"; do
    options=(--relaydb "$dual")
    if [[ $engine == native ]]; then
        options=(--relaydb "$native" --native)
    fi
    if [[ ${VOICE_DUPLEX_SCREEN_ONLY:-0} != 1 ]]; then
        options+=(--mixed)
    fi
    python3 "$repo/scripts/phase16/voice_duplex_integration.py" \
        --app "$app" --contract "$contract" --duplex "$duplex" \
        --speech "$speech" --smoke "$smoke" --postcall --mock-runs "$mock_runs" \
        "${options[@]}" --output "$out/$engine" \
        > "$out/$engine.jsonl" 2> "$out/$engine.stderr" || status=1
done
exit "$status"
