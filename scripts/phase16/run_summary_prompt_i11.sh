#!/usr/bin/env bash
# Run the real summary prompt fixture serially with pinned local providers.
set -eu
repo=$(cd "$(dirname "$0")/../.." && pwd)
out=${1:?new evidence directory}
binary=${2:?frozen RelayDB binary with both backends}
contract=${3:?frozen Voice Duplex store fixture}
speech=${4:?frozen Voice Duplex speech fixture}
native_binary=${5:-$binary}
: "${SHERPA_ONNX_LIB_DIR:?Sherpa ONNX runtime location}"
models="$repo/../voice_agents/models"
llm="$models/llm/LFM2.5-350M-Q5_K_M.gguf"
pocket="$models/tts/pocket/pocket-tts"
zipformer="$models/stt/zipformer-streaming-en-20m"
wav="$repo/docs/benchmarks/phase16-parallel-iteration9/spoken-packaged-native-quiet/native/question.wav"
mkdir "$out"
shasum -a 256 "$binary" "$contract" "$speech" "$llm" "$pocket" "$wav" \
  "$zipformer"/*.onnx "$zipformer/tokens.txt" > "$out/inputs.sha256"
if [[ "$native_binary" != "$binary" ]]; then
    shasum -a 256 "$native_binary" >> "$out/inputs.sha256"
fi
{
    printf 'RelayDB base '; git -C "$repo" rev-parse HEAD
    printf 'Voice Duplex base '; git -C "$repo/../voice-duplex" rev-parse HEAD
    shasum -a 256 "$repo/crates/relay-core/src/persistent_memory/"{mod,store}.rs \
        "$repo/../voice-duplex/src/"{model/local_models,store/relaydb/summary}.rs \
        "$repo/../voice-duplex/scripts/postcall-worker.py" \
        "$repo/scripts/phase16/"{run_summary_prompt_i11.sh,summary_prompt_i11.py,spoken_memory_i9.py}
} > "$out/source-fingerprints.txt"
{
    uname -smr
    uptime
    /usr/sbin/sysctl vm.swapusage 2>/dev/null || true
    df -h "$repo"
} > "$out/host-before.txt"
llama-server --version > "$out/llama-version.log" 2>&1

ports=$(python3 - <<'PY'
import socket
with socket.socket() as a, socket.socket() as b:
    for s in (a, b):
        s.bind(("127.0.0.1", 0))
        print(s.getsockname()[1], end=" ")
PY
)
read -r llm_port tts_port <<< "$ports"
llama-server -m "$llm" --host 127.0.0.1 --port "$llm_port" --alias local \
    -c 4096 -ngl 99 -np 1 --no-webui > "$out/llm.log" 2>&1 &
llm_pid=$!
HF_HUB_OFFLINE=1 "$pocket" serve --language english_18m_2026-10 --host 127.0.0.1 \
    --port "$tts_port" --quantize > "$out/pocket.log" 2>&1 &
tts_pid=$!
cleanup() {
    local original=$? status=0
    trap - EXIT
    kill "$llm_pid" "$tts_pid" 2>/dev/null || true
    wait "$llm_pid" || status=$?
    printf 'llm_exit=%d\n' "$status" >> "$out/status.txt"
    status=0
    wait "$tts_pid" || status=$?
    printf 'tts_exit=%d\nouter_exit=%d\n' "$status" "$original" >> "$out/status.txt"
    { uptime; /usr/sbin/sysctl vm.swapusage 2>/dev/null || true; } > "$out/host-after.txt"
    exit "$original"
}
trap cleanup EXIT
for port in "$llm_port" "$tts_port"; do
    for attempt in {1..90}; do
        if curl -fsS --max-time 1 "http://127.0.0.1:$port/health" >/dev/null 2>&1; then break; fi
        if [[ $attempt == 90 ]]; then exit 1; fi
        sleep .5
    done
done
export DYLD_LIBRARY_PATH="$SHERPA_ONNX_LIB_DIR${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}"
export VOICE_DUPLEX_LOCAL_STT_PROVIDER=zipformer VOICE_DUPLEX_LOCAL_ZIPFORMER_DIR="$zipformer"
export VOICE_DUPLEX_LOCAL_TTS_PROVIDER=pocket VOICE_DUPLEX_LOCAL_TTS_URL="http://127.0.0.1:$tts_port"
export PYTHONDONTWRITEBYTECODE=1
unset VOICE_DUPLEX_EMBED_ADDR VOICE_DUPLEX_MIXED_LOAD
final=0
for backend in sqlite native; do
    backend_status=0
    backend_binary="$binary"
    if [[ "$backend" == native ]]; then backend_binary="$native_binary"; fi
    mkdir "$out/$backend"
    for scenario in correction forget consent source-edit source-delete; do
        case_status=0
        python3 "$repo/scripts/phase16/summary_prompt_i11.py" --relaydb "$backend_binary" \
            --contract "$contract" --speech "$speech" --app "$repo/../voice-duplex" \
            --wav "$wav" --model "$llm" --output "$out/$backend/$scenario" --backend "$backend" \
            --scenario "$scenario" --llm-url "http://127.0.0.1:$llm_port/v1" \
            > "$out/$backend/$scenario.jsonl" 2> "$out/$backend/$scenario.stderr" || case_status=$?
        printf '%s/%s=%d\n' "$backend" "$scenario" "$case_status" >> "$out/status.txt"
        if (( case_status )); then backend_status=1; fi
    done
    printf '%s=%d\n' "$backend" "$backend_status" >> "$out/status.txt"
    if (( backend_status )); then final=1; fi
done
exit "$final"
