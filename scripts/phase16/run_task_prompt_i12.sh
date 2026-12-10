#!/usr/bin/env bash
# Run the real task and optional summary-freshness fixtures with local providers.
set -eu
repo=$(cd "$(dirname "$0")/../.." && pwd)
out=${1:?new evidence directory}
binary=${2:?frozen dual RelayDB executable with unified-agent-context}
speech=${3:?frozen Voice Duplex local_models_benchmark executable}
app=${4:-"$repo/../voice-duplex"}
contract=${5:-}
duplex=${6:-}
smoke=${7:-}
backend=${BACKEND:-both}
mode=${VOICE_FIXTURE:-task}
case "$mode" in
    task|checkpoint) ;;
    declared-i14) : "${VOICE_DECLARED_WAV:?recorded declared task request WAV}" ;;
    cache|both) test -n "$contract" ;;
    application|pressure-pair|pressure-i14) test -n "$contract" && test -n "$duplex" && test -n "$smoke" ;;
    barge-i14) test -n "$smoke" ;;
    *) exit 2 ;;
esac
: "${SHERPA_ONNX_LIB_DIR:?Sherpa ONNX runtime directory}"
models="$repo/../voice_agents/models"
llm="$models/llm/LFM2.5-350M-Q5_K_M.gguf"
pocket="$models/tts/pocket/pocket-tts"
zipformer="$models/stt/zipformer-streaming-en-20m"
wav="$repo/docs/benchmarks/phase16-parallel-iteration9/spoken-packaged-native-quiet/native/question.wav"
barge_wav="$zipformer/test_wavs/0.wav"

mkdir "$out"
shasum -a 256 "$binary" "$speech" "$llm" "$pocket" "$wav" \
    "$zipformer"/*.onnx "$zipformer/tokens.txt" \
    "$repo/scripts/phase16"/{run_task_prompt_i12.sh,task_prompt_i12.py,summary_prompt_i11.py} \
    "$app/src"/{model/local_models.rs,store/relaydb/task_context.rs,store/relaydb/summary.rs} \
    > "$out/inputs.sha256"
if [[ -n "$contract" ]]; then
    shasum -a 256 "$contract" >> "$out/inputs.sha256"
fi
if [[ "$mode" == application || "$mode" == pressure-pair || "$mode" == pressure-i14 ]]; then
    shasum -a 256 "$duplex" "$smoke" "$barge_wav" \
        "$repo/scripts/phase16/voice_duplex_integration.py" \
        "$repo/scripts/phase16/voice_mixed_pressure.py" \
        "$app/scripts/postcall-worker.py" >> "$out/inputs.sha256"
fi
if [[ "$mode" == declared-i14 ]]; then
    shasum -a 256 "$VOICE_DECLARED_WAV" "$repo/scripts/phase16/declared_voice_i14.py" \
        "$repo/scripts/phase16/spoken_memory_i9.py" \
        "$app/tests/local_models_benchmark.rs" >> "$out/inputs.sha256"
fi
if [[ "$mode" == barge-i14 ]]; then
    shasum -a 256 "$smoke" "$barge_wav" "$app/tests/local_models_smoke.rs" \
        "$repo/scripts/phase16/voice_barge_i14.py" >> "$out/inputs.sha256"
fi
if [[ -n "${RELAYDB_NATIVE_BINARY:-}" ]]; then
    shasum -a 256 "$RELAYDB_NATIVE_BINARY" >> "$out/inputs.sha256"
fi
{ uname -smr; uptime; /usr/sbin/sysctl vm.swapusage 2>/dev/null || true; } > "$out/host-before.txt"
llama-server --version > "$out/llama-version.log" 2>&1
ports=$(python3 - <<'PY'
import socket

with socket.socket() as llm, socket.socket() as tts:
    for listener in (llm, tts):
        listener.bind(("127.0.0.1", 0))
        print(listener.getsockname()[1], end=" ")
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
    local original=$? result=0
    trap - EXIT
    kill "$llm_pid" "$tts_pid" 2>/dev/null || true
    wait "$llm_pid" || result=$?
    printf 'llm_exit=%d\n' "$result" >> "$out/status.txt"
    result=0
    wait "$tts_pid" || result=$?
    printf 'tts_exit=%d\nouter_exit=%d\n' "$result" "$original" >> "$out/status.txt"
    { uptime; /usr/sbin/sysctl vm.swapusage 2>/dev/null || true; } > "$out/host-after.txt"
    exit "$original"
}
trap cleanup EXIT
for port in "$llm_port" "$tts_port"; do
    for attempt in {1..90}; do
        if curl -fsS --max-time 1 "http://127.0.0.1:$port/health" >/dev/null 2>&1; then break; fi
        if [[ "$attempt" == 90 ]]; then exit 1; fi
        sleep .5
    done
done

export DYLD_LIBRARY_PATH="$SHERPA_ONNX_LIB_DIR${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}"
export VOICE_DUPLEX_LOCAL_STT_PROVIDER=zipformer VOICE_DUPLEX_LOCAL_ZIPFORMER_DIR="$zipformer"
export VOICE_DUPLEX_LOCAL_TTS_PROVIDER=pocket VOICE_DUPLEX_LOCAL_TTS_URL="http://127.0.0.1:$tts_port"
export PYTHONDONTWRITEBYTECODE=1
unset VOICE_DUPLEX_EMBED_ADDR VOICE_DUPLEX_MIXED_LOAD
case "$backend" in
    both) backends=(sqlite native) ;;
    sqlite|native) backends=("$backend") ;;
    *) exit 2 ;;
esac
overall=0
for engine in "${backends[@]}"; do
    engine_binary="$binary"
    if [[ "$engine" == native && -n "${RELAYDB_NATIVE_BINARY:-}" ]]; then
        engine_binary="$RELAYDB_NATIVE_BINARY"
    fi
    common=(--relaydb "$engine_binary" --speech "$speech" --app "$app" --wav "$wav" \
        --model "$llm" --backend "$engine" --llm-url "http://127.0.0.1:$llm_port/v1")
    if [[ "$mode" == barge-i14 ]]; then
        result=0
        python3 "$repo/scripts/phase16/voice_barge_i14.py" --relaydb "$engine_binary" \
            --app "$app" --smoke "$smoke" --wav "$wav" --long-wav "$barge_wav" \
            --backend "$engine" --llm-url "http://127.0.0.1:$llm_port/v1" \
            --repeat-short "${VOICE_BARGE_REPEATS:-1}" --output "$out/$engine" \
            > "$out/$engine.jsonl" 2> "$out/$engine.stderr" || result=$?
        printf 'barge_%s=%d\n' "$engine" "$result" >> "$out/status.txt"
        if ((result)); then overall=1; fi
        continue
    fi
    if [[ "$mode" == application || "$mode" == pressure-pair || "$mode" == pressure-i14 ]]; then
        engine_flags=()
        if [[ "$engine" == native ]]; then engine_flags=(--native); fi
        cases=(application)
        pressure_rate=4
        extra_flags=()
        if [[ "$mode" == pressure-pair || "$mode" == pressure-i14 ]]; then
            # Alternate match order across storage engines in the shared provider run.
            cases=(pressure-off pressure-on)
            if [[ "$engine" == native ]]; then cases=(pressure-on pressure-off); fi
        fi
        if [[ "$mode" == pressure-i14 ]]; then
            pressure_rate=${VOICE_PRESSURE_RATE:-12}
            extra_flags=(--pressure-turns "${VOICE_PRESSURE_TURNS:-10}" --integrated-pressure)
        fi
        for case_name in "${cases[@]}"; do
            result=0
            case "$case_name" in
                application) case_flags=(--postcall --mock-runs 1) ;;
                pressure-off) case_flags=(--pressure-only) ;;
                pressure-on) case_flags=(--pressure-only --bounded-background-progress) ;;
            esac
            capture="$out/$engine-$case_name"
            VOICE_DUPLEX_LOCAL_LLM_URL="http://127.0.0.1:$llm_port/v1" \
            VOICE_DUPLEX_LOCAL_SAMPLE_WAV="$wav" VOICE_DUPLEX_SYNTHETIC_LIFECYCLE=1 \
            VOICE_DUPLEX_SETUP_TRACE=1 VOICE_DUPLEX_POSTCALL_MODEL=local \
            python3 "$repo/scripts/phase16/voice_duplex_integration.py" --relaydb "$engine_binary" \
                --app "$app" --contract "$contract" --duplex "$duplex" --speech "$speech" --smoke "$smoke" \
                --barge-wav "$barge_wav" \
                --pressure-hz "$pressure_rate" "${case_flags[@]}" ${engine_flags[@]+"${engine_flags[@]}"} \
                ${extra_flags[@]+"${extra_flags[@]}"} \
                --output "$capture" > "$capture.jsonl" 2> "$capture.stderr" || result=$?
            printf '%s_%s=%d\n' "$case_name" "$engine" "$result" >> "$out/status.txt"
            if ((result)); then overall=1; fi
        done
        continue
    fi
    if [[ "$mode" != cache ]]; then
        result=0
        task_flags=()
        if [[ "$mode" == checkpoint ]]; then task_flags=(--context-checkpoint); fi
        if [[ "$mode" == declared-i14 ]]; then task_flags=(--declared "$VOICE_DECLARED_WAV"); fi
        python3 "$repo/scripts/phase16/task_prompt_i12.py" "${common[@]}" \
            ${task_flags[@]+"${task_flags[@]}"} \
            --output "$out/$engine" > "$out/$engine.jsonl" 2> "$out/$engine.stderr" || result=$?
        printf 'task_%s=%d\n' "$engine" "$result" >> "$out/status.txt"
        if ((result)); then overall=1; fi
    fi
    if [[ "$mode" == cache || "$mode" == both ]]; then
        result=0
        python3 "$repo/scripts/phase16/summary_prompt_i11.py" "${common[@]}" --contract "$contract" \
            --scenario cache-freshness --output "$out/$engine-cache" \
            > "$out/$engine-cache.jsonl" 2> "$out/$engine-cache.stderr" || result=$?
        printf 'cache_%s=%d\n' "$engine" "$result" >> "$out/status.txt"
        if ((result)); then overall=1; fi
    fi
done
exit "$overall"
