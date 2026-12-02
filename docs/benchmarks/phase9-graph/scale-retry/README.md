# Large graph ingest refusal diagnostics

The original v2 scale fixture stopped at its first refused ingest batch on native at both million-edge sizes. It completed 100,000 node inserts in the medium fixture before stopping during edge ingestion. It stopped during the initial one million node inserts in the larger fixture. Both SQLite cases completed. The original attempt logged `Overloaded` without recording the exact refusal counter or batch ID. [Medium capture](../release-scale-100k-1m.jsonl) · [Large capture](../release-scale-1m-1m.jsonl)

The follow-up changes the scale example only. The graph, page, WAL, checkpoint, admission and retry-receipt implementations match v2. On `Overloaded`, the example records the batch's stable receipt key, failed attempt number, local checkpoint and WAL counters, shared retention and coordinator counters, and native global reservations. It retries the same ordered mutations with the same key. The offer is bounded to 16 attempts with exponential pauses capped at 128 ms and a two-second elapsed-time check. All attempts, sleeps, diagnostics and fixture-side cloning count toward measured durable batch time. Other errors end the case immediately. A successful end-to-end ingest can therefore include failed first admissions. [Only source difference](fixture.patch) · [Source archive](source.tar.gz) · [Inventory](source.json)

Run the two matched sizes serially. The retry instrumentation uses a new binary and temporary root for each independent case.

```sh
repo="$PWD"
out="$(mktemp -d)"
mkdir "$out/source"
tar -xzf "$repo/docs/benchmarks/phase9-graph/scale-retry/source.tar.gz" -C "$out/source"
cd "$out/source"
export CARGO_TARGET_DIR="$out/fresh-target"
python3 scripts/benchmark_phase9_graph.py "$out/medium.jsonl" sqlite/scale/100000/1000000 native/scale/100000/1000000
python3 scripts/benchmark_phase9_graph.py "$out/large.jsonl" native/scale/1000000/1000000 sqlite/scale/1000000/1000000
python3 "$repo/docs/benchmarks/phase9-graph/scale-retry/report.py" "$out/medium.jsonl" "$out/large.jsonl"
python3 scripts/summarize_phase9_graph.py "$out/medium.jsonl" "$out/large.jsonl"
python3 "$repo/docs/benchmarks/phase9-graph/verify_scale_counts.py" "$out/medium.jsonl" "$out/large.jsonl"
```

## Retention evidence

The 100,000-node fixture's instrumented native run encountered one refused group, the first attempt at `load-e-404352`. The domain then held 536,856,080 bytes, leaving 14,832 bytes under its 512 MiB limit. The next append needs room for its encoded payload and successor-header reservation. Eight rotations had completed and zero sealed segments had been reclaimed. The sample recorded one shared group rejection, one shard checkpoint write refusal, zero failed groups, zero preparation rejections and zero failed checkpoints. Runtime reservations were 48,709,760 bytes under a 1 GiB budget. The routed shard had 13,355,200 local WAL bytes and reported checkpoint frontier 15,717 and published sequence 15,763. The domain reported `recovery_required: false`. [Native diagnostic capture](medium.jsonl) · [Runtime retention configuration](../../../../crates/relay-core/src/native_durability.rs#L149)

The coordinator checks retained capacity before appending, attempts reclamation, and can refuse the entire group while preserving its covering checkpoint and WAL records. It can reclaim consecutive sealed segments only when every participating shard's checkpoint covers the end sequence recorded for that shard. It persists the new manifest frontier before unlinking covered segments. A capacity refusal increments the rejected-group counter and requests checkpoints from members behind the oldest sealed segment's coverage requirements. These runs captured the routed shard's local frontier and domain totals. Identifying the member that prevented reclamation would require each member's frontier paired with the oldest sealed segment's end sequences. [Capacity admission](../../../../crates/relay-storage-native/src/shared_wal/domain.rs#L666) · [Covered-prefix reclamation](../../../../crates/relay-storage-native/src/shared_wal/domain.rs#L622) · [Checkpoint notification](../../../../crates/relay-storage-native/src/shared_wal/domain.rs#L777) · [Rejection accounting](../../../../crates/relay-storage-native/src/shared_wal/domain.rs#L838)
