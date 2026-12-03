# Reproducing the final native qualification

The 64-slot run uses the same executable as the three accepted 20-minute Phase 8.5 windows. The Python driver runs from that executable’s frozen source checkout. It checks the executable SHA-256 and the original build-input inventory before launching a new fixture. On this workstation the frozen checkout path is recorded in `target/phase85-qualified-source`; the earlier phase also includes a portable source archive. [Phase 8.5 reproduction and source](../phase8-5-native/README.md)

```sh
repo="$PWD"
frozen="$(cat target/phase85-qualified-source)"
results="$(mktemp -d)"
cd "$frozen"
python3 "$repo/docs/benchmarks/phase8-6-native/qualify.py" soak ./storage_lab \
  "$results/soak-64-7200s.jsonl" --fixtures "$results/fixtures"
python3 "$repo/docs/benchmarks/phase8-6-native/qualify.py" matched ./storage_lab \
  "$results/matched-1200s.jsonl" --fixtures "$results/fixtures"
cd "$repo"
python3 docs/benchmarks/phase8-6-native/report.py \
  "$results/soak-64-7200s.jsonl" "$results/matched-1200s.jsonl"
```

The native profile uses four physical shards, seed 7204, 1,300 arrivals/s, 80% reads, 32 mutations per write, and 64 bounded harness read slots per shard. The native WAL is global with 64 MiB segments, a 48 MiB checkpoint threshold, 1,024 clean and dirty pages per shard, background sync, static 1 ms group dwell, compact independently decodable images and the packed outbox. Each matched profile reuses the same authenticated application CRUD generator and event/receipt semantics. SQLite production and Apple device-barrier controls have distinct durability settings. The raw header captures every argument and environment override.

The mixed CRUD generator maintains its internal document indexes and writes replayable events. Its timed reads request documents by ID. The separate semantic fixture exercises application-defined graph indexes and replay. The harness’s 64 read slots have no effect on production HTTP/WebSocket admission. [Operational evidence](operations/)

The collector samples process RSS and physical footprint every two seconds, includes whole-process peak RSS via wait4 and preserves the runtime’s own allocator, reservation, WAL and coordinator snapshots. Each complete raw row reconciles offered arrivals, completions inside the window, completions during drain, refusals, expiries and errors. Process and runtime sample clocks have different origins. The memory report records the alignment offset. External development and build activity during the first part of the original soak is logged separately. [Activity record](operations/activity.txt)
