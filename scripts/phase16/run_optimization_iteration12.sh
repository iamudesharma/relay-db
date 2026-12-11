#!/usr/bin/env bash
# Use independently frozen release binaries. Run only when builds and other workloads are idle.
set -u
repo=$(cd "$(dirname "$0")/../.." && pwd)
frozen=${1:?directory with frozen capacity, phrase and HTTP binaries}
out=${2:?new evidence directory}
mkdir "$out" || exit 1
export PYTHONDONTWRITEBYTECODE=1
export PYTHONPATH="$repo/scripts${PYTHONPATH:+:$PYTHONPATH}"
capture() {
    local name=$1 status=0
    shift
    "$@" > "$out/$name.log" 2>&1 || status=$?
    printf '%s=%d\n' "$name" "$status" >> "$out/status.txt"
}

uptime > "$out/host-before.log"
shasum -a 256 "$frozen"/{capacity-before,capacity-after,phrase-before,phrase-after,http-before,http-after,language.json} \
    "$repo"/scripts/phase16/{capacity.py,phrase_http.py,phrase_holdout.py} "$0" > "$out/inputs.sha256"

for pair in before-after after-before before-after after-before before-after; do
    echo "$pair" >> "$out/phrase-embedded.log"
    for side in "${pair%-*}" "${pair#*-}"; do
        echo "$side" >> "$out/phrase-embedded.log"
        "$frozen/phrase-$side" >> "$out/phrase-embedded.log" 2>&1 || exit 1
    done
done
capture phrases python3 "$repo/scripts/phase16/phrase_http.py" \
    "$frozen/http-before" "$frozen/http-after" "$out/phrase-http.jsonl" --language-fixture "$frozen/language.json"

capacity="$repo/scripts/phase16/capacity.py"
for workload in "400:1:6" "1300:32:8" "1920:32:10"; do
    IFS=: read -r rate records seconds <<< "$workload"
    capture "generator-$rate" python3 "$capacity" "$out/generator-$rate" generator "$rate" "$seconds" --records "$records"
    modes=(default compact prepared both)
    if [[ "$rate" = 1920 ]]; then modes=(default); fi
    for mode in "${modes[@]}"; do
        label="native-$rate-$mode"
        capture "$label" python3 "$capacity" "$out/$label" native "$rate" "$seconds" \
            --records "$records" --binary "$frozen/capacity-after" --wal-mode "$mode" --verify-reopen
    done
    if [[ "$rate" != 400 ]]; then
        label="sqlite-$rate-default"
        capture "$label" python3 "$capacity" "$out/$label" sqlite "$rate" "$seconds" \
            --records "$records" --binary "$frozen/capacity-after" --verify-reopen
    fi
done
capture generator-mixed python3 "$capacity" "$out/generator-mixed" generator 1300 10 --bulk-every 4
for arm in sqlite-before native-after native-before sqlite-after; do
    backend=${arm%-*}
    variant=${arm#*-}
    capture "$arm-mixed" python3 "$capacity" "$out/$arm-mixed" "$backend" 1300 10 \
        --bulk-every 4 --binary "$frozen/capacity-$variant" --verify-reopen
done
uptime > "$out/host-after.log"
