#!/usr/bin/env bash
# Run from the RelayDB checkout with final executables and cached models.
set -euo pipefail

out=${1:?new evidence directory}
app=../voice-duplex
models=../voice_agents/models
dual=target/phase16-iteration8-release/release/relaydb
native=target/phase16-iteration8-native/release/relaydb
voice=target/phase16-iteration8-voice
fixture=scripts/phase16/postcall_approval_fixture.py
: "${SHERPA_ONNX_LIB_DIR:?cached Sherpa library path}"
export PYTHONDONTWRITEBYTECODE=1
export VOICE_DUPLEX_RELAYDB_COMPOUND_SETUP=1
# This fixture checks approved memory attachment. The separate cascade fixture
# checks persistence of playback-aligned segments.
export VOICE_DUPLEX_RELAYDB_PLAYBACK_ALIGNMENT=${VOICE_DUPLEX_RELAYDB_PLAYBACK_ALIGNMENT:-0}
export VOICE_DUPLEX_LOCAL_STT_PROVIDER=zipformer
export VOICE_DUPLEX_LOCAL_ZIPFORMER_DIR="$models/stt/zipformer-streaming-en-20m"
export VOICE_DUPLEX_LOCAL_TTS_PROVIDER=pocket
export HF_HUB_OFFLINE=1
unset VOICE_DUPLEX_EMBED_ADDR VOICE_DUPLEX_MIXED_LOAD

mkdir "$out"
llm_pid=
pocket_pid=
cleanup() {
    local code=$?
    trap - EXIT
    local pid
    for pid in "$llm_pid" "$pocket_pid"; do
        if [[ -n $pid ]]; then
            kill "$pid" 2>/dev/null || true
            wait "$pid" 2>/dev/null || true
        fi
    done
    printf '{"exit_code":%d}\n' "$code" > "$out/run-status.json"
    exit "$code"
}
trap cleanup EXIT
say -r 145 -o "$out/stimulus.aiff" 'I prefer short replies. Do I prefer short replies? My preference is short replies.'
afconvert -f WAVE -d LEI16@16000 -c 1 "$out/stimulus.aiff" "$out/stimulus-converted.wav"
python3 - "$out" <<'PY'
from pathlib import Path
import sys, wave
out = Path(sys.argv[1])
with wave.open(str(out / "stimulus-converted.wav")) as source:
    assert (source.getnchannels(), source.getsampwidth(), source.getframerate()) == (1, 2, 16000)
    pcm = source.readframes(source.getnframes())
with wave.open(str(out / "stimulus.wav"), "wb") as fixture:
    fixture.setparams((1, 2, 16000, 0, "NONE", "not compressed"))
    fixture.writeframes(pcm)
PY
export VOICE_DUPLEX_LOCAL_SAMPLE_WAV="$out/stimulus.wav"
ports=$(python3 - <<'PY'
import socket
with socket.socket() as one, socket.socket() as two:
    for process in (one, two):
        process.bind(("127.0.0.1", 0))
        print(process.getsockname()[1], end=" ")
PY
)
read -r llm_port tts_port <<< "$ports"
export VOICE_DUPLEX_LOCAL_LLM_URL="http://127.0.0.1:$llm_port/v1"
export VOICE_DUPLEX_LOCAL_TTS_URL="http://127.0.0.1:$tts_port"
llm="$models/llm/LFM2.5-350M-Q5_K_M.gguf"
pocket="$models/tts/pocket/pocket-tts"
shasum -a 256 "$out/stimulus.wav" "$llm" "$pocket" "$dual" "$native" "$voice/store_contract" \
    "$voice/local_models_benchmark" "$fixture" /usr/bin/say /usr/bin/afconvert > "$out/inputs.sha256"
llama-server -m "$llm" --host 127.0.0.1 --port "$llm_port" --alias local \
    -c 4096 -ngl 99 -np 1 --no-webui > "$out/llm.log" 2>&1 &
llm_pid=$!
"$pocket" serve --language english_18m_2026-10 --host 127.0.0.1 --port "$tts_port" \
    --quantize > "$out/pocket.log" 2>&1 &
pocket_pid=$!
for port in "$llm_port" "$tts_port"; do
    for attempt in {1..70}; do
        if curl -fsS --max-time 1 "http://127.0.0.1:$port/health" >/dev/null 2>&1; then
            break
        fi
        if [[ $attempt == 70 ]]; then exit 1; fi
        sleep .5
    done
done
result=0
for engine in sqlite native; do
    binary=$dual
    if [[ $engine == native ]]; then binary=$native; fi
    args=(--relaydb "$binary" --app "$app" --contract "$voice/store_contract"
        --speech "$voice/local_models_benchmark" --endpoint "$VOICE_DUPLEX_LOCAL_LLM_URL"
        --output "$out/$engine")
    if [[ $engine == native ]]; then args+=(--native); fi
    code=0
    python3 "$fixture" "${args[@]}" > "$out/$engine.jsonl" 2> "$out/$engine.stderr" || code=$?
    printf '%s=%d\n' "$engine" "$code" >> "$out/status.txt"
    if (( code )); then result=1; fi
done
[[ $(wc -l < "$out/status.txt") -eq 2 ]]
exit "$result"
