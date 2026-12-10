#!/usr/bin/env bash
# Verify already-built packages with the pinned interoperability matrix.
set -euo pipefail
repo=$(cd "$(dirname "$0")/../.." && pwd)
baseline="$repo/scripts/phase16/verify_iteration7_release.sh"
checksum=$(shasum -a 256 "$baseline")
if [[ ${checksum%% *} != ad06aef0ac68797022a19906fa152ac0942bc33bbb9432d72e154005354f1da9 || $# -ne 3 ]]; then
    printf 'Require pinned fixture and NEW_EVIDENCE_DIR NEW_PACKAGE_DIR FROZEN_SOURCE_ARCHIVE.\n' >&2
    exit 2
fi
runner=$(mktemp "${TMPDIR:-/tmp}/relaydb-i11-verify.XXXXXX")
trap 'rm -f "$runner"' EXIT
bash "$baseline" --print-runner | sed \
    -e 's/Iteration 7 releases/Iteration 11 releases/' \
    -e 's/RELAYDB_ITERATION7_REPO/RELAYDB_ITERATION11_REPO/' \
    -e 's@target/phase16-iteration7-release@target/phase16-iteration11-dual@' \
    -e 's@target/phase16-iteration7-native@target/phase16-iteration11-native@' \
    -e 's/remote-durable-workflows,reactive/remote-durable-workflows,agent-inbox,reactive/' > "$runner"
RELAYDB_ITERATION11_REPO="$repo" bash "$runner" "$@"
