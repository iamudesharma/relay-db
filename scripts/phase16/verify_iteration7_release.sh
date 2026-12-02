#!/usr/bin/env bash
# Verify the two frozen local releases using the previously qualified fixture.
set -euo pipefail

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
baseline="$repo/scripts/phase16/verify_iteration6_release.sh"
expected=1ed78874c8740bdc347263888215a36064edb3c70248da2962051b9dc70bb4d2
checksum=$(shasum -a 256 "$baseline")
if [[ ${checksum%% *} != "$expected" ]]; then
    printf 'Iteration 6 verification fixture does not match its qualified digest.\n' >&2
    exit 2
fi

adapt() {
    sed -e 's/Iteration 6 releases/Iteration 7 releases/' \
        -e 's@^repo=.*$@repo="${RELAYDB_ITERATION7_REPO:?}"@' \
        -e 's@^dual_target=.*$@dual_target=target/phase16-iteration7-release@' \
        -e 's@^native_target=.*$@native_target=target/phase16-iteration7-native@' \
        -e 's@^features=.*$@features=graph,native-shared-wal,studio,workflow-event-triggers,remote-durable-workflows,reactive-shared-evaluation,optimizer-statistics,remote-prepared-relayql,derived-vector-hw-sha@' \
        "$baseline"
}

if [[ $# -eq 1 && $1 == --print-runner ]]; then
    adapt
    exit
fi
if [[ $# -ne 3 ]]; then
    printf 'usage: %s NEW_EVIDENCE_DIR NEW_PACKAGE_DIR FROZEN_SOURCE_ARCHIVE\n' "$0" >&2
    exit 2
fi

# Keep the historical script and its capture manifests byte-for-byte intact.
runner=$(mktemp "${TMPDIR:-/tmp}/relaydb-i7-verify.XXXXXX")
trap 'rm -f "$runner"' EXIT
adapt > "$runner"
RELAYDB_ITERATION7_REPO="$repo" bash "$runner" "$@"
