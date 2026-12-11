#!/usr/bin/env bash
set -euo pipefail
arm=${1:?provide the capture directory}
audit=${2:-docs/benchmarks/phase16-parallel-iteration32/inputs/audit.py}
python3 -B scripts/phase16/analyze_native_sustained_i19.py "$arm/compact" > "$arm/window-report.json"
python3 -B scripts/phase16/analyze_native_wal_stalls_i22.py "$arm/compact" \
    --sustained-report "$arm/window-report.json" > "$arm/compact.wal-stalls.json"
python3 -B scripts/phase16/analyze_apfs_wal_i24.py "$arm/compact" "$arm/compact.apfs.json" > "$arm/apfs-wal-report.json"
python3 -B docs/benchmarks/phase16-parallel-iteration31/inputs/host-audit.py "$arm" > "$arm/host-audit.json"
python3 -B "$audit" "$arm" > "$arm/iteration34-audit.json"
