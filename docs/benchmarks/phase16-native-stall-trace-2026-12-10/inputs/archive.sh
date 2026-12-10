#!/bin/bash
set -euo pipefail
probe=/private/tmp/relaydb-scheduler.31bMEK
archive=docs/benchmarks/phase16-native-stall-trace-2026-12-10
test -s "$probe/native/first-stall.json"
test -s "$probe/fullsync-check/fullsync-check.json"
mkdir "$archive"
mkdir "$archive/inputs" "$archive/probes" "$archive/native" "$archive/fullsync-check"
cp "$probe/README.md" "$archive/"
for label in scheduler.c syscalls.c syscalls-fullsync.c client_calls.py record.py decode_syscalls.py timeline.py verify.py proc-token-probe.c archive.sh; do
    cp "$probe/$label" "$archive/inputs/"
done
cp target/phase16-iteration34/candidate.sha256 "$archive/inputs/"
cp "$probe/ktrace-probe.log" "$probe/xctrace-probe.log" "$probe/proc-token-probe.log" "$archive/probes/"
for arm in native fullsync-check; do
    for input in "$probe/$arm/"*; do
        name=${input##*/}
        case "$name" in
            *.bin|*.tsv|*.jsonl)
                gzip -3 -n -c "$input" > "$archive/$arm/$name.gz"
                gzip -cd "$archive/$arm/$name.gz" | cmp - "$input"
                ;;
            *) cp "$input" "$archive/$arm/$name" ;;
        esac
    done
done
(
    cd "$archive"
    find . -type f ! -name captures.sha256 -print | LC_ALL=C sort | while IFS= read -r file; do
        shasum -a 256 "$file"
    done > captures.sha256
    shasum -a 256 -c captures.sha256
) > "$probe/archive-check.log"
