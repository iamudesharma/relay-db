#!/usr/bin/env bash
# Run the real local cascade on two pinned database executables, in serial.
set -eu
repo=$(cd "$(dirname "$0")/../.." && pwd)
out=${1:?new evidence directory}
voice=${2:?frozen Voice Duplex executable}
dual=${3:?frozen dual executable}
native=${4:?frozen Native-only executable}
seconds=${5:-300}
slots=${6:-4}
pressure_hz=${7:-4}
pressure_profile=${8:-documents}
: "${SHERPA_ONNX_LIB_DIR:?Sherpa library location}"
export DYLD_LIBRARY_PATH="$SHERPA_ONNX_LIB_DIR${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}"
export PYTHONDONTWRITEBYTECODE=1
mkdir "$out"
shasum -a 256 "$voice" "$dual" "$native" "$repo/scripts/phase16/voice_cascade_slots_i8.py" \
    "$repo/scripts/phase16/voice_cascade_multiturn_i9.mjs" > "$out/inputs.sha256"
if [[ "$pressure_profile" == mixed ]]; then
    shasum -a 256 "$repo/scripts/phase16/voice_mixed_pressure.py" >> "$out/inputs.sha256"
fi

host() {
    uname -srv
    sysctl hw.model hw.ncpu hw.memsize vm.swapusage
    uptime
    vm_stat
    df -h "$repo"
    ps -axo comm= | awk '/\/(cargo|rustc|llama-server)$/ { print }'
}

overall=0
host > "$out/host-before.log"
for backend in native sqlite; do
    args=(--relaydb "$dual")
    if [[ $backend == native ]]; then args=(--relaydb "$native" --native); fi
    code=0
    python3 "$repo/scripts/phase16/voice_cascade_slots_i8.py" --multiturn \
        --screen-seconds "$seconds" --pressure-hz "$pressure_hz" --slots "$slots" \
        --pressure-profile "$pressure_profile" "${args[@]}" --voice "$voice" \
        --app "$repo/../voice-duplex" --models "$repo/../voice_agents/models" \
        --output "$out/$backend" > "$out/$backend.stdout" 2> "$out/$backend.stderr" || code=$?
    printf '%s=%d\n' "$backend" "$code" >> "$out/status.txt"
    if (( code )); then overall=1; fi
done
host > "$out/host-after.log"
printf 'outer_exit=%d\n' "$overall" >> "$out/status.txt"
exit "$overall"
