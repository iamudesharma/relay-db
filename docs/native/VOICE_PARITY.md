# Native voice and memory

Set `Options::native_storage = true` on an experimental native data root compiled with `relay-core/native-storage`. The existing authenticated tenant APIs select the native shard through the catalog. Collection-limited credentials must target `voice` for session operations or the named collection for general memory. Both backends use the same session coordinator, priority writer, cancellation gates, media fanout, playback validation and request admission.

## Durable records and replay

The shard stores sessions, provider leases, generation and epoch, idempotent transition receipts, final transcripts, original generated output, playback acknowledgements and bounded alignments. A committed turn writes its history index entry, partition context revision and durable `finalize_turn` event in the same batch. An exact retry succeeds without appending a second event. Changing the turn or alignment for the same fence returns an idempotency conflict. The event has collection `voice`, the session ID as record ID, the conversation ID and a topic of `<generation>/<turn_epoch>`. A consumer can reconstruct the fence and read the original turn after restart. The event payload contains metadata only. SQLite records the same event and both backends notify waiting readers after commit.

The shard stores versioned per-session JSON snapshots for agent configuration, tool claims and completions, normalized conversation memories and ordered conversation history. Context reads pin one snapshot, visit up to 33 indexed turn references and return up to 32 turns and eight ranked memories under the caller's text budget. Text and alignment occupy separate native values so a 64 KiB unaligned turn and 4,096 alignment points fit the existing overflow format. The runtime carries partial transcripts, tokens, audio and cancellation signals in memory. A durable interruption receipt and epoch fence prevent delayed provider writes from committing.

Voice and memory queue admission charges allocated vector and string capacities and nested JSON, including requests with a small logical size and a large retained allocation. Native reads carry the decode reservation until the receiver takes the result. Native voice frame fanout reserves bytes for the frame and its allocated payload and fence capacities against both the voice semaphore and the shared native budget. Gate keys, cancellation state and the broadcast slots have separate reservations. Resource rejection leaves the sequence available for retry. After a receiver takes a frame, the caller owns its returned reference.

At database open, active sessions receive new generations and expired lease deadlines. If the old fence finalized a turn, its epoch advances. Historical turns keep their original fences. Idle shard unload and reload preserve the current generation. Catalog backup captures voice records, the history index, memories and the outbox in the shard image.

## Hybrid memory

The existing `Tenant::memory` API stores up to 1,024 entries per collection and applies each batch of up to 16 entries atomically. Phrase matching uses the same bundled SQLite FTS5 `unicode61` tokenizer on a transient in-memory input table for one text at a time. Native records persist the token sequence, original text, tag and embedding. A search scans only that tenant, partition and collection from one native snapshot, four records at a time, and shares the exact vector scoring and rank-fusion functions used by SQLite. Native lexical and vector search are bounded scans. SQLite has a persisted FTS index. The two plans have different costs.

## Verification and reproduction

Run the parity cases with the opt-in feature. The common voice cases run against both backends, including stale provider rejection, idempotent interruption, restart, lease expiry, aligned playback, guarded snapshots and exact tool reconciliation retries. Additional tests verify a maximum-size final transcript, an exact retry producing one durable event and catalog restore of historical turns, agent configuration, private memories, replay and ownership fencing. The Phase 5 memory tests compare Unicode phrase matching for cosine, dot and Euclidean ranking, and check tenant/partition isolation, quote-containing queries, vector ranking, a failing mixed-dimension batch, deletion and restart.

```sh
cargo test --locked -p relay-core --features native-storage --test voice --test phase5
cargo build --locked --release --manifest-path experiments/native-storage/Cargo.toml --example storage_lab
python3 scripts/benchmark_phase82.py experiments/native-storage/target/release/examples/storage_lab voice-results.jsonl --suite voice --repeats 5
```

The voice lifecycle fixture covers 100 authenticated clients on eight shards, admission for two active clients per shard, ephemeral fanout, finalization, history, context, interruption, persisted delivery and reconnect replay. The sustained fixture uses four physical shards, four closed-loop voice clients and one bulk and one realtime document client. It counts successful voice completions during the 60-second measurement window after a 750 ms warmup. Historical Phase 7.2 isolation rates included warmup and drain completions in their numerator. Its latencies include embedded authentication, scheduling and database work. Both fixtures run in process with supplied transcripts and generated output. The sustained fixture records voice errors and tolerates document overload in both background lanes.

The first screening run on the shared development host completed all 100 lifecycles per backend. SQLite sustained 381.07 completed turns/s with a 21.82 ms finalization p99, and native sustained 91.83/s with a 65.17 ms p99. Both recorded zero voice errors. Active development and benchmark processes shared the host. [Screening data](../benchmarks/phase8-2-native/voice/runs.jsonl) · [Environment](../benchmarks/phase8-2-native/voice/environment.json).

Five fresh 60-second databases per backend were measured in alternating order on a MacBookPro18,3 with a 10-core M1 Pro and 16 GiB RAM. Throughput, latency and RSS are medians of five run-level measurements. Parentheses give their minimum and maximum. Counts sum the five runs. Peak RSS is process memory observed by the operating system. Concurrent host jobs contributed to the run-to-run variation.

| Sustained voice measurement | SQLite | Native |
| --- | ---: | ---: |
| In-window completed turns/s | 188.11 (172.43–310.63) | 77.22 (67.63–83.65) |
| Advance p99, ms | 38.86 (22.46–45.66) | 86.52 (73.99–90.67) |
| Finalization p99, ms | 49.62 (25.65–68.58) | 82.30 (73.01–104.48) |
| Peak RSS, MiB | 15.19 (12.86–16.56) | 34.36 (32.50–35.38) |
| Completed turns across five windows | 67,119 | 22,767 |
| Voice errors across five windows | 0 | 0 |
| Completed 100-client lifecycle cases | 500/500 | 500/500 |

The repeat binary was built from a private copy of the source. Native was slower on the write stages throughout these runs and used more resident memory. The raw captures include source-file SHA-256 values, release binary SHA-256, process CPU time, load averages and each stage's sample counts. [Five-run voice results](../benchmarks/phase8-2-native/voice/qualified.jsonl) · [Voice and memory conformance tests](../benchmarks/phase8-2-native/voice/conformance.txt).

A later source snapshot included shared frame and gate budgets, retained request capacities and response charges held through worker delivery. In its additional 60-second pair, SQLite completed 12,168 turns (202.79/s, 66.13 ms finalization p99, 15.39 MiB peak RSS), and native completed 4,764 (79.40/s, 79.72 ms, 35.16 MiB). Each backend completed all 100 lifecycle cases and reported zero voice errors. [Capture with admission accounting](../benchmarks/phase8-2-native/voice/admission.jsonl).

The source patches reconstruct the measured inputs on base commit `0c347461b7bfc3ede6881c7b88ca47fcc4dfe088`. Each patch was applied to a disposable archive of that commit and verified against every source SHA-256 in the corresponding capture. In a clean checkout of the base, pipe the selected patch through `gzip -dc` into `git apply`, then run the release build and suite above. Set `--repeats 1` for the admission capture. [Five-run source patch](../benchmarks/phase8-2-native/voice/qualified-source.patch.gz) · [Admission capture source patch](../benchmarks/phase8-2-native/voice/admission-source.patch.gz).
