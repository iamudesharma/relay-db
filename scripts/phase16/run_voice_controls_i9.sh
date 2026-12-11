#!/usr/bin/env bash
# Serialized latency and correctness controls. All input binaries must be built.
set -euo pipefail
repo=$(cd "$(dirname "$0")/../.." && pwd)
out=${1:?new evidence directory}
dual=${2:?frozen dual release}
native=${3:?frozen Native-only release}
voice=${4:?frozen Voice Duplex release}
duplex=${5:?frozen Voice Duplex readiness test}
: "${SHERPA_ONNX_LIB_DIR:?Sherpa library location}"
export DYLD_LIBRARY_PATH="$SHERPA_ONNX_LIB_DIR${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}"
export PYTHONDONTWRITEBYTECODE=1
app="$repo/../voice-duplex"
models="$repo/../voice_agents/models"
prior_dual="$repo/target/phase16-iteration8-release/release/relaydb"
prior_native="$repo/target/phase16-iteration8-native/release/relaydb"
haru_assets="${RELAYDB_HARU_ASSETS:-/private/tmp/relaydb-i8-haru}"
mkdir "$out"
shasum -a 256 "$dual" "$native" "$voice" "$duplex" "$prior_dual" "$prior_native" > "$out/executables.sha256"

host() {
    uname -srv
    sysctl hw.model hw.ncpu hw.memsize vm.swapusage
    uptime
    vm_stat
    df -h "$repo"
    ps -axo comm= | awk '/\/(cargo|rustc)$/ { print }'
}
host > "$out/host-before.log"
status=0
run() {
    local label=$1
    shift
    local code=0
    "$@" > "$out/$label.stdout" 2> "$out/$label.stderr" || code=$?
    printf '%s=%d\n' "$label" "$code" >> "$out/status.txt"
    if (( code )); then status=1; fi
}
run readiness python3 "$repo/scripts/phase16/voice_readiness_i9.py" --app "$app" --output "$out/readiness" \
    --dual "$dual" --native "$native" --duplex "$duplex" --prior-dual "$prior_dual" --prior-native "$prior_native"

for arm in sqlite:1 native:1 native:2 sqlite:2 sqlite:4 native:4; do
    backend=${arm%:*}
    slots=${arm#*:}
    label="$backend-$slots"
    args=(--relaydb "$dual")
    if [[ $backend == native ]]; then args=(--relaydb "$native" --native); fi
    run "$label" python3 "$repo/scripts/phase16/voice_cascade_slots_i8.py" --multiturn \
        "${args[@]}" --voice "$voice" --app "$app" --models "$models" --output "$out/$label" --slots "$slots"
done

for backend in native sqlite; do
    binary=$dual
    if [[ $backend == native ]]; then binary=$native; fi
    run "haru-$backend" python3 "$repo/scripts/phase16/voice_haru_i8.py" --backend "$backend" \
        --relaydb "$binary" --voice "$voice" --app "$app" --model "$haru_assets/Haru-4B-Q4_K.gguf" \
        --library "$haru_assets/libspeech.4.dylib" \
        --wav "$models/stt/zipformer-streaming-en-20m/test_wavs/0.wav" --output "$out/haru-$backend"
done
host > "$out/host-after.log"
printf 'outer_exit=%d\n' "$status" >> "$out/status.txt"
exit "$status"
