#!/usr/bin/env bash
# Encode the fixed passage cohort and measure its matched HTTP strategy screen.
set -u
repo=$(cd "$(dirname "$0")/../.." && pwd)
mode=${1:?encode or search}
out=${2:?evidence directory}
scratch=${3:?scratch directory}
mkdir -p "$out" "$scratch"
out=$(cd "$out" && pwd)
scratch=$(cd "$scratch" && pwd)
dataset="$repo/target/phase11-fixtures/hotpot-validation.parquet"
model="$repo/target/phase10-text/e5-model.onnx"
tokenizer="$repo/target/phase10-text/e5-tokenizer.json"
reference="$repo/docs/benchmarks/phase11-graphrag/hotpot-corpus.json"
encoder="$repo/scripts/phase11/prepare_hotpot.py"
harness="$repo/scripts/phase16/passage_retrieval.py"
runner="$repo/scripts/phase16/run_passage_iteration11.sh"
python_deps="$repo/target/phase16-iteration11-passage/deps"
onnx_deps="$repo/target/phase10-text/onnx"
export PYTHONDONTWRITEBYTECODE=1
encoded="$scratch/hotpot-encoded.jsonl"
manifest="$out/hotpot-corpus.json"

host_snapshot() {
    uname -a
    uptime
    sysctl hw.ncpu hw.memsize vm.swapusage
    vm_stat
    df -h "$scratch"
    ps -axo comm= | awk '/(cargo|rustc|llama-server|pocket-tts|relaydb)/'
}

case "$mode" in
    encode)
        [[ ! -e "$encoded" && ! -e "$manifest" ]] || exit 2
        export PYTHONPATH="$python_deps:$onnx_deps"
        python3 - "$reference" "$dataset" "$model" "$tokenizer" > "$out/input-verification.log" 2>&1 <<'PY'
import hashlib
import json
import sys
from pathlib import Path
import numpy
import onnxruntime
import pyarrow
import tokenizers

reference, *assets = map(Path, sys.argv[1:])
expected = json.loads(reference.read_text())["sha256"]
for path in assets:
    with path.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    if digest != expected[path.name]:
        raise SystemExit(f"pinned asset digest mismatch for {path.name}")
    print(digest, path.name)
print(json.dumps({module.__name__: module.__version__
                  for module in (numpy, onnxruntime, pyarrow, tokenizers)}, sort_keys=True))
PY
        preflight=$?
        printf 'input_verification=%d\n' "$preflight" > "$out/encode.status"
        if ((preflight)); then exit "$preflight"; fi
        shasum -a 256 "$encoder" "$harness" "$runner" > "$out/workloads.sha256"
        host_snapshot > "$out/encode-host-before.log" 2>&1
        python3 "$encoder" "$dataset" "$model" "$tokenizer" "$encoded" "$manifest" \
            --offset 64 --cases 112 --threads 2 > "$out/encode.log" 2>&1
        result=$?
        host_snapshot > "$out/encode-host-after.log" 2>&1
        printf 'encoder=%d\nouter_exit=%d\n' "$result" "$result" >> "$out/encode.status"
        exit "$result"
        ;;
    search)
        dual=${4:?frozen dual-backend CLI}
        native=${5:?frozen Native-only CLI}
        [[ -f "$encoded" && -f "$manifest" && ! -e "$out/search.status" ]] || exit 2
        shasum -a 256 "$dual" "$native" > "$out/search-executables.sha256"
        host_snapshot > "$out/search-host-before.log" 2>&1
        overall=0
        for backend in sqlite native; do
            binary="$dual"
            if [[ "$backend" == native ]]; then binary="$native"; fi
            python3 "$harness" --http --fresh-manifest "$manifest" --query-limit 32 \
                "$out" "$scratch/retrieval-fixture" "$encoded" "$binary" "$backend" \
                > "$out/$backend.runner.log" 2>&1
            result=$?
            printf '%s=%d\n' "$backend" "$result" >> "$out/search.status"
            if ((result)); then overall=1; fi
        done
        host_snapshot > "$out/search-host-after.log" 2>&1
        printf 'outer_exit=%d\n' "$overall" >> "$out/search.status"
        exit "$overall"
        ;;
    *)
        printf 'Expected encode or search mode.\n' >&2
        exit 2
        ;;
esac
