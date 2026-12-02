# Phase 9 evidence

The original semantic controls used the [v1 source archive](qualified-source.tar.gz) and [v1 inventory](qualified-source.json). The measured graph release uses the [v2 archive](qualified-source-v2.tar.gz) and [verified source selection](release-source-selection.json). Both pin the six-crate graph workspace. The archive includes the release drivers, SDK smoke and regression tests. Extract it into an empty directory before reproducing the captures. Concurrent development added agent and MCP components to the shared checkout after the native soak started.

Run independent backend cases serially on the same host. Use a fresh result filename. Small debug captures under `verification/` check behavior only. Numeric performance comparisons use fingerprinted release captures.

```sh
repo="$PWD"
out="$(mktemp -d)"
mkdir "$out/source"
tar -xzf "$repo/docs/benchmarks/phase9-graph/qualified-source-v2.tar.gz" -C "$out/source"
cd "$out/source"
export CARGO_TARGET_DIR="$out/fresh-graph-target"
python3 scripts/benchmark_phase9_graph.py "$out/probe.jsonl" native/history_probe/16/16 sqlite/history_probe/16/16
python3 scripts/benchmark_phase9_graph.py "$out/quality.jsonl" sqlite/quality/16/16 native/quality/16/16
python3 scripts/benchmark_phase9_graph.py "$out/voice.jsonl" native/voice/16/16 sqlite/voice/16/16
python3 scripts/benchmark_phase9_graph.py "$out/mixed.jsonl" sqlite/mixed/16/16 native/mixed/16/16
python3 scripts/benchmark_phase9_graph.py "$out/small.jsonl" native/scale/10000/100000 sqlite/scale/10000/100000
python3 scripts/benchmark_phase9_graph.py "$out/medium.jsonl" sqlite/scale/100000/1000000 native/scale/100000/1000000
python3 scripts/benchmark_phase9_graph.py "$out/large.jsonl" native/scale/1000000/1000000 sqlite/scale/1000000/1000000
python3 scripts/report_phase9_graph.py "$out/quality.jsonl" > "$out/quality-scores.jsonl"
python3 scripts/summarize_phase9_graph.py "$out/quality.jsonl" "$out/voice.jsonl" "$out/mixed.jsonl" \
    "$out/small.jsonl" "$out/medium.jsonl" "$out/large.jsonl" > "$out/measured.jsonl"
python3 "$repo/docs/benchmarks/phase9-graph/verify_scale_counts.py" \
    "$out/small.jsonl" "$out/medium.jsonl" "$out/large.jsonl" > "$out/cardinality.jsonl"
```

The release example creates and removes its own temporary database and keeps the authenticated session and storage live between ingestion and warm reads. The raw capture includes work counters and latency samples, actual database/WAL writes, CPU usage, process memory samples and the final file footprint. A timed-out or overloaded operation contributes a rejection where reported. A failed experiment keeps its exit status and standard error.

[Benchmark definitions](../../graph/BENCHMARKS.md) · [Implementation](../../../experiments/native-storage/examples/phase9_graph/main.rs) · [Release runner](../../../scripts/benchmark_phase9_graph.py) · [Scoring](../../../scripts/report_phase9_graph.py)

For the original v1 default and all-feature regression suites, apply [the two legacy fixture adjustments](verification/legacy-fixtures.patch) to the extracted archive with `git apply`. The v3 and v5 tests construct an old database by downgrading a newly created fixture. They must remove the added graph table before replaying the old schema migrations. The patch changes only those two test setups. The shared checkout already includes both adjustments. The benchmark binaries use the archive directly.

The [v2 code archive](qualified-source-v2.tar.gz) includes those fixture preparations, the bounded current-metadata reader, and the warm-history regression. [Per-file manifest](qualified-source-v2.json) · [Changes from v1](qualified-source-v2-diff.json). Use a new Cargo target directory when building an extracted archive. Archive members have normalized timestamps, and reusing an old target returned a stale binary in a development probe. The final benchmark drivers fingerprint the actual executable.

The v2 release executable digest is shared by the probe, quality, voice, mixed and all three scale sizes. [Measured results](../../graph/BENCHMARKS.md) · [Checksummed raw inventory and exit codes](graph-slot-finished.json) · [Large-graph refusal diagnostics](scale-retry/) · [Independent AGE comparison](age/)
