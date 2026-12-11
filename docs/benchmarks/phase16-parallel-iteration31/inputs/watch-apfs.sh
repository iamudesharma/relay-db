#!/usr/bin/env bash
set -euo pipefail
out=${1:?provide a fresh evidence directory}
container=${2:?provide the APFS container from the fixture volume log}
previous=${3:?provide the last observed updater event in UTC}
mkdir -p "$out"
printf '%s observing %s after %s\n' "$(date -u +%FT%TZ)" "$container" "$previous" | tee "$out/watch.log"
for probe in $(seq 1 70); do
    file="$out/probe-$probe.json"
    if python3 -B scripts/phase16/capture_apfs_i24.py --container "$container" --preflight > "$file"; then
        if python3 -B - "$file" "$previous" <<'PY'
from collections import Counter
from datetime import datetime, timezone
import json
import sys

with open(sys.argv[1]) as stream:
    report = json.load(stream)
previous = datetime.fromisoformat(sys.argv[2])
events = [row for row in report["events"]
          if row["actor"] == "MobileSoftwareUpdate" and datetime.fromisoformat(row["utc"]) > previous]
opens = Counter(row["device"] for row in events if row["kind"] == "mount_start")
closes = Counter(row["device"] for row in events if row["kind"] == "unmount")
if not events or not opens or opens != closes or report["unresolved_update_actor"]:
    raise SystemExit(1)
last = max(datetime.fromisoformat(row["utc"]) for row in events)
raise SystemExit((datetime.now(timezone.utc) - last).total_seconds() < 5)
PY
        then
            cp "$file" "$out/completed-burst.json"
            printf '%s observed a completed updater burst\n' "$(date -u +%FT%TZ)" | tee -a "$out/watch.log"
            exit 0
        fi
    fi
    sleep 30
done
printf '%s no new completed burst within the watch interval\n' "$(date -u +%FT%TZ)" | tee -a "$out/watch.log"
exit 75
