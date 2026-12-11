#!/usr/bin/env bash
# Reuse the frozen Apple Silicon package, recovery and interoperability fixture.
set -euo pipefail

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
baseline="$repo/scripts/phase16/verify_iteration7_release.sh"
expected=ad06aef0ac68797022a19906fa152ac0942bc33bbb9432d72e154005354f1da9
checksum=$(shasum -a 256 "$baseline")
if [[ ${checksum%% *} != "$expected" || $# -ne 3 ]]; then
    printf 'Require pinned Iteration 7 fixture and NEW_EVIDENCE_DIR NEW_PACKAGE_DIR FROZEN_SOURCE_ARCHIVE.\n' >&2
    exit 2
fi

runner=$(mktemp "${TMPDIR:-/tmp}/relaydb-i8-verify.XXXXXX")
trap 'rm -f "$runner"' EXIT
bash "$baseline" --print-runner | sed \
    -e 's/Iteration 7 releases/Iteration 8 releases/' \
    -e 's/RELAYDB_ITERATION7_REPO/RELAYDB_ITERATION8_REPO/' \
    -e 's@target/phase16-iteration7-release@target/phase16-iteration8-release@' \
    -e 's@target/phase16-iteration7-native@target/phase16-iteration8-native@' > "$runner"
RELAYDB_ITERATION8_REPO="$repo" bash "$runner" "$@"
