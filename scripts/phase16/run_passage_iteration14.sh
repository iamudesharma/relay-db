#!/usr/bin/env bash
set -eu
repo=$(cd "$(dirname "$0")/../.." && pwd)
out=${1:?new evidence directory}
dual=${2:?frozen dual CLI}
native=${3:?frozen Native CLI}
fixture=${4:?prefix export directory}
stage=${5:-all}
mkdir "$out"
export PYTHONDONTWRITEBYTECODE=1
harness="$repo/scripts/phase16/passage_retrieval.py"
shasum -a 256 "$0" "$harness" "$dual" "$native" "$fixture"/{encoded.jsonl,manifest.json,plan.json} > "$out/inputs.sha256"
overall=0
arm() {
    local label=$1 backend=$2 binary=$3 code=0
    shift 3
    if [[ -f "$out/exact-reference.json" ]]; then
        set -- --reuse-reference "$out/exact-reference.json" "$@"
    fi
    python3 "$harness" "$out/$label" "$fixture/packed-$stage" "$fixture/encoded.jsonl" \
        "$binary" "$backend" --http --fresh-manifest "$fixture/manifest.json" "$@" \
        > "$out/$label-$backend.log" 2>&1 || code=$?
    if [[ ! -f "$out/exact-reference.json" && -f "$out/$label/$backend.reference.json" ]]; then
        cp -c "$out/$label/$backend.reference.json" "$out/exact-reference.json"
    fi
    printf '%s-%s=%d\n' "$label" "$backend" "$code" >> "$out/status.txt"
    if (( code )); then overall=1; fi
}
for backend in sqlite native; do
    binary="$dual"
    if [[ "$backend" == native ]]; then binary="$native"; fi
    if [[ "$stage" == all || "$stage" == vector ]]; then
        arm vector "$backend" "$binary" --arms exact hnsw linear_int8 ivf4 ivf64 --reopen-disk
    fi
    if [[ "$stage" == all || "$stage" == text ]]; then
        arm hybrid "$backend" "$binary" --text-plan "$fixture/plan.json" --arms hybrid_rrf hybrid_auto
        arm lexical "$backend" "$binary" --text-plan "$fixture/plan.json" --arms lexical
    fi
    if [[ "$stage" == mutation ]]; then
        arm mutation "$backend" "$binary" --arms exact ivf64 --query-limit 2 --mutation-check --id-filter-screen
    fi
done
printf 'outer_exit=%d\n' "$overall" >> "$out/status.txt"
exit "$overall"
