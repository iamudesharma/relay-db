#!/usr/bin/env bash
set -euo pipefail
evidence=${1:?provide the active updater watch directory}
out=${2:?provide a fresh capture directory}
binary=${3:?provide the frozen candidate}
for attempt in $(seq 1 480); do
    if grep -q 'observed a completed updater burst' "$evidence/watch.log"; then
        test -s "$evidence/completed-burst.json"
        exec bash target/phase16-iteration31/run-quiet.sh "$out" "$binary"
    fi
    if grep -q 'no new completed burst' "$evidence/watch.log"; then exit 75; fi
    sleep 5
done
exit 75
