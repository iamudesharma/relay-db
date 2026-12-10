#!/usr/bin/env bash
set -euo pipefail

repo=$(cd "$(dirname "$0")/../.." && pwd)
cd "$repo"
source_dir=target/phase16-iteration34
capture=${1:?provide the capture directory}
verification=${2:-$source_dir/checkout-verification}
archive=${3:-docs/benchmarks/phase16-parallel-iteration34}
if [[ -e "$archive" ]]; then
    printf 'Archive already exists: %s\n' "$archive" >&2
    exit 2
fi
test -s "$capture/status.txt"
test -s "$verification/status.txt"
test -s "$source_dir/candidate.sha256"

mkdir "$archive"
mkdir "$archive/inputs" "$archive/sustained" "$archive/verification"
for name in capacity.py observation_rows.py trace-read-overloads.py packed-driver.sha256 \
    candidate.sha256 run-quiet.sh run-host-controlled.sh reduce.sh archive.sh; do
    cp "$source_dir/$name" "$archive/inputs/"
done
for path in "$capture"/*; do
    [[ -f "$path" ]] || continue
    name=${path##*/}
    case "$name" in
        *.native-trace.jsonl|*.http-trace.jsonl)
            if [[ ! -f "$path.gz" ]]; then
                gzip -n -c "$path" > "$archive/sustained/$name.gz"
            fi
            ;;
        *) cp "$path" "$archive/sustained/" ;;
    esac
done
cp "$source_dir/run-verification.sh" "$verification/status.txt" "$archive/verification/"
awk '/^test result:/ { print FILENAME ": " $0 }' \
    "$verification/test-default.log" "$verification/test-all.log" > "$archive/verification/test-counts.txt"
for check in format clippy-default clippy-all clippy-candidate test-default test-all release; do
    if ! grep -qx "$check=0" "$verification/status.txt"; then
        cp "$verification/$check.log" "$archive/verification/"
    fi
done

cd "$archive"
find . -type f ! -name captures.sha256 -print | LC_ALL=C sort | \
    sed 's|^\./||' | while IFS= read -r path; do shasum -a 256 "$path"; done > captures.sha256
shasum -a 256 -c captures.sha256
