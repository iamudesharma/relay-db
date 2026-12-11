#!/usr/bin/env bash
# Reuse the qualified matrix with independently retained release targets.
set -eu
repo=$(cd "$(dirname "$0")/../.." && pwd)
baseline="$repo/scripts/phase16/run_iteration10_verification.sh"
checksum=$(shasum -a 256 "$baseline")
if [[ ${checksum%% *} != bf6da96ab34e66c21a9dd7f711036aa5071bf51208df10e1f935a5510a60bb50 ]]; then
    printf 'The pinned verification fixture changed.\n' >&2
    exit 2
fi
case ${2:-all} in
    all|releases|tests|database-tests|voice-tests) ;;
    *) printf 'Expected all, releases, tests, database-tests or voice-tests.\n' >&2; exit 2 ;;
esac
export RELAYDB_I11_VERIFICATION_STAGE=${2:-all}
runner=$(mktemp "${TMPDIR:-/tmp}/relaydb-i11-verification.XXXXXX")
trap 'rm -f "$runner"' EXIT
python3 - "$baseline" "$runner" <<'PY'
from pathlib import Path
from sys import argv
import re

source = Path(argv[1]).read_text()
source = re.sub(r"^repo=.*$", 'repo="$RELAYDB_I11_VERIFY_REPO"', source, count=1, flags=re.M)
source = source.replace("phase16-iteration10-release", "phase16-iteration11-dual")
source = source.replace("phase16-iteration10-native", "phase16-iteration11-native")
source = source.replace("    local name=$1 result=0", """    local name=$1 result=0
    case "$RELAYDB_I11_VERIFICATION_STAGE:$name" in
        releases:release-*|releases:voice-release) ;;
        releases:*|tests:release-*|tests:voice-release) return 0 ;;
        database-tests:release-*|database-tests:voice-*) return 0 ;;
        voice-tests:voice-release) return 0 ;;
        voice-tests:voice-*) ;;
        voice-tests:*) return 0 ;;
    esac""")
source = source.replace("if ! grep -qx 'native-tree=0'", """if [[ "$RELAYDB_I11_VERIFICATION_STAGE" == releases ]]; then
    :
elif ! grep -qx 'native-tree=0'""")
source = source.replace('== releases ]]; then', '== releases || "$RELAYDB_I11_VERIFICATION_STAGE" == voice-tests ]]; then')
Path(argv[2]).write_text(source)
PY
RELAYDB_I11_VERIFY_REPO="$repo" bash "$runner" "${1:?new evidence directory}"
