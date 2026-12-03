# Phase 8.4 voice and multi-model benchmarks

The authenticated runtime fixture provisions four tenants across four physical shards. A foreground worker per tenant opens and reads a durable voice session, finalizes a turn, reads its transcript and conversation history, assembles bounded context, checks persisted agent metadata, replays the turn event, and advances the session fence. A concurrent bulk worker per shard updates temporal preference edges, replaces authoritative Float32 vectors, writes indexed 8 KiB overflow documents, and records idempotency receipts. It verifies edge evidence, exact search and indexed document contents after the mutation.

The Phase 8.4 fixture includes expected current and historical preferences, source evidence and a typed product constraint. It checks exact cosine top-3 against a known maximum-score embedding and checks that a same-score embedding excluded by metadata filtering never appears. The raw results include verified assembled contexts and misses when the bounded model reader is saturated. An optional context miss leaves the durable voice workflow able to finish. Database calls and local context serialization are timed independently. No AI inference or media transport participates in the fixture.

Native mixed cases use the common embedded runtime with global, grouped, or independent native durability. SQLite production and the Apple device-barrier request can run the voice-only control. The existing SQLite adapter supports the required voice operations. Its graph and vector APIs return unsupported, which prevents a matched mixed-engine comparison in this fixture.

## Reproduction

```bash
cargo build --offline --release --example phase83_mixed_models \
  --manifest-path experiments/native-storage/Cargo.toml
binary=experiments/native-storage/target/release/examples/phase83_mixed_models
evidence=docs/benchmarks/phase8-4-native
python3 scripts/benchmark_phase83_mixed.py "$binary" "$evidence/mixed-outbox.jsonl" \
  --phase84 --modes global --profile mixed --event-encodings json compact \
  --seconds 10 --repeats 2
python3 scripts/benchmark_phase83_mixed.py "$binary" "$evidence/voice-controls.jsonl" \
  --phase84 --modes sqlite sqlite-fullfsync global --profile voice-only \
  --seconds 2 --repeats 1
python3 scripts/benchmark_phase83_mixed.py "$binary" "$evidence/mixed-candidate.jsonl" \
  --phase84 --modes global --profile mixed --event-encodings compact \
  --coalesced-checkpoints --wal-pipeline --compact-wal --seconds 60 --repeats 1
```

The runner creates a fresh database per case. It records source and binary hashes, host load, CPU time and peak process RSS. Each worker reports in-window and drain counts, per-stage histogram buckets and failures. Native cases report data-file and WAL bytes, physical barrier counters, reservations and type-specific encoded document record bytes. The workers are closed-loop with one active workflow each. Use the offered-load runtime harness for the sustained throughput and latency acceptance gates.

## Paired event-encoding screens

The four 10-second mixed cases used full-page global WAL, 64 MiB segments, a 48 MiB checkpoint threshold, 1 ms dwell, 1,024 clean and dirty pages per shard, and background synchronization. P99 values merge histogram counts across shards and include the drained workflow. Voice in-window counts exclude drain. [Mixed-model raw data](../benchmarks/phase8-4-native/mixed-outbox.jsonl) · [Release build](../benchmarks/phase8-4-native/mixed-build.txt)

| Trial | Outbox | Voice workflows in window | Voice finalize p99 | Voice workflow p99 | Verified contexts / optional misses | Bulk commit acknowledgements | Bulk workflow errors | Peak RSS |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | JSON | 692 | 44.04 ms | 79.69 ms | 694 / 2 | 1,396 | 338 | 20.1 MiB |
| 1 | Compact v1 | 703 | 41.94 ms | 75.50 ms | 704 / 3 | 1,411 | 334 | 16.2 MiB |
| 2 | Compact v1 | 692 | 48.23 ms | 88.08 ms | 694 / 2 | 1,388 | 349 | 16.8 MiB |
| 2 | JSON | 708 | 41.94 ms | 75.50 ms | 710 / 2 | 1,420 | 356 | 20.6 MiB |

All four voice workers ran to deadline and reported zero voice workflow errors in every case. Bulk workflows reported overloads in the shared bounded model-reader pool after successful writes, chiefly on graph verification. Bulk commit p99 ranged from 37.75 to 44.04 ms. Foreground graph p99 ranged from 0.66 to 0.72 ms, exact-search p99 from 0.62 to 0.79 ms, history and compatibility lookups stayed below 0.45 ms at p99, and local assembly stayed below 1 ms at p99. These results verify the fixture's expected evidence and show that feature admission remains a bottleneck for concurrent model reads.

Changing only event encoding reduced physical WAL bytes per native transaction by 11.1% and 12.4% in the two pairs. The sampled data-file bytes exclude close-time checkpoint I/O. Peak native reservations stayed between 40.6 and 40.8 MiB. The aggregate latency result varied across pairs, with competing host activity and start load averages from 5.65 to 6.34. [Event-byte breakdown](EVENT_STORAGE_OPTIMIZATION.md)

## Voice-only controls

Each two-second control used the same four embedded voice workers and completed without reported errors. The SQLite device control requests fullfsync. The runtime persistence screen contains the actual SQLite synchronization instrumentation. [Voice-only raw data](../benchmarks/phase8-4-native/voice-controls.jsonl) · [Runtime persistence screen](../benchmarks/phase8-4-native/report.md)

| Profile | Voice workflows in window | Voice finalize p99 | Full workflow p99 |
| --- | ---: | ---: | ---: |
| SQLite production | 9,941 | 1.11 ms | 2.03 ms |
| SQLite device barrier | 188 | 79.69 ms | 125.83 ms |
| Native global full-page | 192 | 46.14 ms | 75.50 ms |

The controls cover embedded database calls on four synthetic sessions. Product suitability and durable real-time session capacity require longer application tests under realistic traffic.

## Fixed-group compact candidate

In the 60-second Phase 8.4 mixed run, 4,076 voice workflows finished in the window and four finished during drain. All 4,080 succeeded, including 4,044 with verified model context and 36 with a counted optional miss. Full workflow p99 was 96.47 ms, durable turn finalization p99 was 52.43 ms, and foreground graph and exact vector p99 were 3.01 and 1.77 ms. Concurrent model workers finished 6,472 workflows in the window and three during drain. They reported 1,682 workflow errors. Peak process RSS was 30.30 MiB. [Mixed candidate raw capture](../benchmarks/phase8-4-native/mixed-candidate-60s.jsonl)

## Phase 8.5 hybrid support evidence

The opt-in retrieval fixture adds the existing authenticated `MemoryRequest::Search` to the voice workflow. SQLite uses its FTS5 and exact vector implementation. Native uses its snapshot-scoped tokenizer, exact score and ranking. Both execute the same 384-dimensional query, current-evidence tag filter, phrase match and ranked top-two check. The expected first result confirms the current quiet-room preference. An archived record has the same phrase and vector and must be excluded by the retention tag filter. The second result is a current policy record that ranks through its vector score alone. A setup request verifies that the same collection rejects an embedding dimension mismatch. [Memory scoring and validation](../../crates/relay-core/src/memory.rs) · [Native retrieval](../../crates/relay-core/src/native_adapter/memory_store.rs)

Phase 8.5 mixed native cases also exercise the existing temporal preference graph, provenance, product constraints and exact filtered vector context alongside background ingestion. The voice-only comparison isolates the operations implemented by both backends. Optional support misses count separately from model misses and voice commit errors. The test verifies retrieval and assembly under these fixtures. The `Memory` protocol command and the Rust, Python and Flutter request formats stay compatible with it. [Protocol dispatch](../../crates/relay-server/src/lib.rs) · [Native mixed-model transaction regression](../../crates/relay-core/tests/native_models.rs)

```sh
cargo build --locked --offline --release --manifest-path experiments/native-storage/Cargo.toml \
  --example phase83_mixed_models
binary=experiments/native-storage/target/release/examples/phase83_mixed_models
results="$(mktemp -d)"
python3 scripts/benchmark_phase83_mixed.py "$binary" "$results/voice-retrieval-controls.jsonl" \
  --phase84 --phase85-retrieval --modes sqlite sqlite-fullfsync global --profile voice-only \
  --event-encodings compact --coalesced-checkpoints --wal-pipeline --compact-wal --seconds 15 --repeats 2
python3 scripts/benchmark_phase83_mixed.py "$binary" "$results/mixed-retrieval.jsonl" \
  --phase84 --phase85-retrieval --modes global --profile mixed --event-encodings compact \
  --coalesced-checkpoints --wal-pipeline --compact-wal --seconds 60 --repeats 1
```

### Measured Phase 8.5 retrieval

Each voice-only arm used four closed-loop tenant workers for 15 seconds, with reversed engine order in the second trial. A verified lookup returned both expected current evidence records in order and excluded the archived decoy. Every admitted successful support lookup passed those checks. Optional reader overloads appear in the miss column, including when the surrounding voice turn succeeded. The workflow p99 includes the drained turns. [Alternating controls](../benchmarks/phase8-5-native/voice-retrieval-controls.jsonl) · [Verified aggregate histograms](../benchmarks/phase8-5-native/retrieval-results.jsonl)

| Profile | Voice workflows including drain, both trials | Verified support / optional misses | Hybrid support p99 across trials | Full workflow p99 across trials |
| --- | ---: | ---: | ---: | ---: |
| SQLite production | 100,856 | 85,944 / 14,912 | 0.79–0.82 ms | 2.23–2.36 ms |
| SQLite device barrier | 3,286 | 3,246 / 40 | 1.84–1.97 ms | 71.30–79.69 ms |
| Native compact | 3,436 | 3,432 / 4 | 2.62–3.15 ms | 44.04–46.14 ms |

Under 60 seconds of concurrent native ingestion, all 4,603 voice workflows completed, with four finishing during drain. The foreground verified 4,599 support retrievals and 4,600 complete model contexts. Four support lookups and three model contexts encountered optional misses. Hybrid support p99 was 2.49 ms, foreground current graph and exact vector p99 were each 0.79 ms, durable finalization p99 was 39.85 ms, and the full workflow p99 was 71.30 ms. All 9,206 bulk transactions committed. Subsequent model verification saw 2,190 overloaded workflows, including 2,180 at graph reads. Peak process RSS was 33.58 MiB. This deterministic relevance fixture checks ranking, filters and temporal evidence under the embedded workload. The optional-miss rates and different closed-loop throughputs matter when comparing the engines. [Mixed raw capture](../benchmarks/phase8-5-native/mixed-retrieval.jsonl) · [Fingerprint and histogram checker](../benchmarks/phase8-5-native/retrieval_quality.py)
