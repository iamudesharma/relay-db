#!/usr/bin/env bash
# Stage and verify already-built Iteration 6 releases on Apple Silicon.
set -euo pipefail

if [[ $# -ne 3 ]]; then
    printf 'usage: %s NEW_EVIDENCE_DIR NEW_PACKAGE_DIR FROZEN_SOURCE_ARCHIVE\n' "$0" >&2
    exit 2
fi

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$repo"
source_archive=$3
dual_target=target/phase16-iteration6-release
native_target=target/phase16-iteration6-native
dual="$dual_target/release/relaydb"
native="$native_target/release/relaydb"
legacy=target/phase15-1-frozen/relaydb
studio=target/phase16-iteration4-dual/release/relaydb-studio
rust_probe=target/phase15-frozen/phase12_memory
sdk_python=sdks/python/.venv/bin/python
dart="$repo/target/phase9-sdk-tools/dart-sdk/bin/dart"
platform=aarch64-apple-darwin
features=graph,native-shared-wal,studio,workflow-runtime,remote-durable-workflows,reactive-shared-evaluation,optimizer-statistics,remote-relayql,derived-vector-hw-sha

if [[ $(uname -s -m) != "Darwin arm64" || ! -f "$source_archive" ]]; then
    printf 'Apple Silicon and the frozen source archive are required.\n' >&2
    exit 2
fi
for binary in "$dual" "$native" "$legacy" "$studio" "$rust_probe" "$sdk_python" "$dart"; do
    if [[ ! -x "$binary" ]]; then
        printf 'Missing required executable %s\n' "$binary" >&2
        exit 2
    fi
done
for command in python3 cargo rustc node openssl shasum swift; do
    command -v "$command" >/dev/null
done
while IFS= read -r setting; do
    unset "$setting"
done < <(compgen -A variable RELAYDB_)
unset PYTHONPATH PYTHONOPTIMIZE
export PYTHONDONTWRITEBYTECODE=1
"$sdk_python" -c 'import websockets'

mkdir -p "$(dirname "$1")" "$(dirname "$2")"
mkdir "$1" "$2"
out=$(cd "$1" && pwd)
staging=$(cd "$2" && pwd)

shasum -a 256 "$dual" "$native" "$legacy" "$studio" "$rust_probe" "$source_archive" \
    > "$out/executables-and-source.sha256"
python3 - "$legacy" "$studio" "$rust_probe" <<'PY' > "$out/pinned-controls.log"
import hashlib
import json
import sys
from pathlib import Path

legacy, studio, rust = map(Path, sys.argv[1:])
bench = Path("docs/benchmarks")
previous = bench / "phase16-parallel-iteration5"
legacy_report = json.loads((previous / "verification/interoperability/legacy.log").read_text())

def archived_digest(manifest, path):
    records = (line.split(maxsplit=1) for line in manifest.read_text().splitlines())
    return next(digest for digest, name in records if name == str(path))

for path, expected in [
    (legacy, legacy_report["executables"]["frozen"]["sha256"]),
    (studio, archived_digest(previous / "executables-and-packages.sha256", studio)),
    (rust, archived_digest(bench / "phase15-stabilization/fingerprints.sha256", rust)),
]:
    with path.open("rb") as stream:
        current = hashlib.file_digest(stream, "sha256").hexdigest()
    if current != expected:
        raise SystemExit(f"Archived executable checksum mismatch for {path}")
    print(f"{current}  {path}")
PY
{
    git rev-parse HEAD
    uname -srv
    rustc -vV
    cargo --version
    "$sdk_python" --version
    "$dart" --version
    node --version
    openssl version
    printf 'features=%s\npackage_dir=%s\n' "$features" "$staging"
} > "$out/configuration.log" 2>&1

failed=0
run_check() {
    local name=$1 code=0
    shift
    "$@" > "$out/$name.log" 2>&1 || code=$?
    printf '%s=%d\n' "$name" "$code" >> "$out/status.txt"
    if (( code != 0 )); then
        failed=1
    fi
}
run_mcp() {
    local name=$1 code=0
    shift
    "$@" > "$out/$name.json" 2> "$out/$name.log" || code=$?
    printf '%s=%d\n' "$name" "$code" >> "$out/status.txt"
    if (( code != 0 )); then
        failed=1
    else
        cp "$out/$name.json" "$staging/dual/"
    fi
}

mkdir "$staging/dual" "$staging/native"
run_check package-dual python3 scripts/package_release.py "$dual" "$platform" \
    --output "$staging/dual"
run_check package-native python3 scripts/package_release.py "$native" "$platform" \
    --output "$staging/native" --native-only
dual_archives=("$staging/dual"/relaydb-*.zip)
native_archives=("$staging/native"/relaydb-*.zip)

if [[ -f "${dual_archives[0]}" && -f "${native_archives[0]}" ]]; then
    run_check native-independence "$sdk_python" scripts/phase15_2/verify_native_only.py "$out/native-independence" \
        --native-target-dir "$native_target" --sqlite-target-dir "$dual_target" \
        --native-features "$features" --sqlite-features "$features" \
        --native-archive "${native_archives[0]}" --sqlite-archive "${dual_archives[0]}" \
        --source-archive "$source_archive"
else
    printf 'native-independence=blocked_by_package\n' >> "$out/status.txt"
    failed=1
fi
run_check legacy python3 scripts/phase15_2/verify_legacy_native_archive.py \
    --frozen "$legacy" --compatibility "$dual" --native "$native"

for backend in sqlite native; do
    relaydb="$dual"
    graph_flags=(--python "$sdk_python" --dart "$dart")
    if [[ "$backend" == native ]]; then
        relaydb="$native"
        graph_flags+=(--native)
    fi
    run_check "graph-$backend" python3 scripts/verify_phase9_sdks.py --relaydb "$relaydb" \
        "${graph_flags[@]}"
    run_check "memory-$backend" "$sdk_python" scripts/phase12/verify_memory.py \
        --backend "$backend" --relaydb "$relaydb" --rust-probe "$rust_probe" \
        --dart "$dart" --crash-after-commit
    run_check "studio-$backend" python3 scripts/verify_studio_macos.py \
        --relaydb "$relaydb" --studio "$studio" --backend "$backend" --memory
done

run_mcp mcp-stdio-smoke python3 scripts/verify_portable_agent.py "$dual"
run_mcp mcp-https-smoke python3 scripts/verify_remote_mcp.py "$dual"
if [[ -f "${dual_archives[0]}" ]]; then
    run_check verify-dual-archive python3 scripts/verify_release_archive.py "${dual_archives[0]}" \
        --target "$platform" --require-smoke-reports
fi
if [[ -f "${native_archives[0]}" ]]; then
    run_check verify-native-archive python3 scripts/verify_release_archive.py "${native_archives[0]}" \
        --target "$platform"
fi
shasum -a 256 -c "$out/executables-and-source.sha256" > "$out/fingerprint-recheck.log"
cat "$out/status.txt"
exit "$failed"
