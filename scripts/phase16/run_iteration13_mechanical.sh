#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
out=${1:?usage: run_iteration13_mechanical.sh OUTPUT_DIRECTORY}
mkdir "$out"
rustc --version --verbose > "$out/tool.txt"
shasum -a 256   crates/relay-core/src/request_deadline.rs   crates/relay-core/src/request_deadline/gate.rs   crates/relay-core/src/events/replay_gate.rs   scripts/phase16/iteration13_mechanical.rs   scripts/phase16/run_iteration13_mechanical.sh > "$out/source.sha256"
if rustc --edition 2024 -O -o "$out/checker" scripts/phase16/iteration13_mechanical.rs     > "$out/build.log" 2>&1; then
  shasum -a 256 "$out/checker" > "$out/executable.sha256"
  "$out/checker" > "$out/result.json" 2> "$out/checker.stderr"
  if "$out/checker" --negative-control > "$out/negative.stdout" 2> "$out/negative.stderr"; then
    echo "checker accepted a write that bypassed the atomic comparison" >&2
    exit 1
  else
    echo "$?" > "$out/negative.exit"
    rg -q 'admission violated prior cancellation' "$out/negative.stderr"
  fi
else
  cat "$out/build.log" >&2
  exit 1
fi
cat "$out/result.json"
