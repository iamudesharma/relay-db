#!/usr/bin/env bash
# Execute the disk and hybrid passage fixtures serially on an idle host.
set -eu
repo=$(cd "$(dirname "$0")/../.." && pwd)
out=${1:?new evidence root}
scratch=${2:?fixture scratch directory}
dual=${3:?frozen dual executable}
native=${4:?frozen Native-only executable}
stage=${5:-both}
mkdir "$out"
mkdir -p "$scratch"
base="$repo/target/phase16-iteration12-frozen/passage"
frozen="$repo/target/phase16-iteration13-frozen/passage"
harness="$repo/scripts/phase16/passage_retrieval.py"
uptime > "$out/host-before.log"
shasum -a 256 "$dual" "$native" "$harness" "$0" > "$out/inputs.sha256"
export PYTHONDONTWRITEBYTECODE=1
overall=0
run() {
    local suite=$1 backend=$2 binary=$3 corpus=$4 manifest=$5 status=0
    shift 5
    python3 "$harness" "$out/$suite" "$scratch/$suite-$backend" "$corpus" "$binary" "$backend" \
        --http --fresh-manifest "$manifest" "$@" > "$out/$suite-$backend-run.log" 2>&1 || status=$?
    printf '%s-%s=%d\n' "$suite" "$backend" "$status" >> "$out/status.txt"
    if (( status )); then overall=1; fi
}
if [[ "$stage" == both || "$stage" == disk ]]; then
    for backend in sqlite native; do
        binary="$dual"
        if [[ "$backend" == native ]]; then binary="$native"; fi
        run disk "$backend" "$binary" "$base/hotpot-encoded.jsonl" "$base/passage-manifest.json" \
            --reopen-disk --arms exact linear_int8 ivf4 ivf64
    done
fi
if [[ "$stage" == both || "$stage" == hybrid ]]; then
    for backend in sqlite native; do
        binary="$dual"
        if [[ "$backend" == native ]]; then binary="$native"; fi
        run hybrid "$backend" "$binary" "$frozen/hybrid-matched-encoded.jsonl" "$frozen/hybrid-matched-manifest.json" \
            --text-plan "$frozen/hybrid-matched-plan.json" --arms exact hnsw lexical hybrid_rrf hybrid_hnsw hybrid_normalized hybrid_auto
    done
fi
uptime > "$out/host-after.log"
printf 'outer_exit=%d\n' "$overall" >> "$out/status.txt"
exit "$overall"
