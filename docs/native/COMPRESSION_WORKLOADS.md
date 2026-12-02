# Native WAL compression workloads

The repeated-payload Phase 8.4 qualification showed large reductions in physical WAL traffic. Its four-shard fixture intentionally used one repetitive document body, so byte savings and CPU cost from that fixture describe that workload. The standalone Phase 8.5 compression probe uses RelayDB Native's existing shared durability domain, full-image `RLS1` and independently decodable `RLS2` envelopes, native tree and overflow pages, and the same file synchronization path in both arms. Only compact writing is toggled. [Phase 8.4 evidence](../benchmarks/phase8-4-native/report.md) · [WAL format and compatibility](WAL_DELTA_DESIGN.md)

| Fixture | Seeded inputs |
| --- | --- |
| Repetitive JSON | A common delivery note repeated within each document, with distinct key and revision fields. |
| Diverse structured JSON | Orders with varied currency, fulfillment state, shipping address, tracking references, SKU lines, quantities, taxes and discounts. |
| Voice transcripts | Synthetic six-turn customer support conversations with changing delivery issue, product, location, deadline, timestamps and confidence. |
| Product descriptions | Five product categories with descriptive prose, care instructions, attributes, stock and compatible accessory identifiers. |
| Graph nodes and edges | Customer and product nodes with typed preference and purchase edges, temporal fields and evidence references. |
| Float32 embeddings | Dense finite unit vectors serialized little-endian at 384, 768, 1,536 and 3,072 dimensions. |
| Random binary | Distinct 11,520-byte pseudorandom values per key and revision. |
| Already compressed | Independent zlib streams made from repeated copies of a distinct pseudorandom block per key and revision. |

The probe exercises one physical shard and one writer. Each case writes eight records per acknowledged transaction to a fixed 64-key inventory and point-reads one of the updated records. The first eight transactions populate the empty tree. Later transactions overwrite the same keys. A default arm runs 32 transactions. Each pair repeats with the same seed and checked input digest, and swaps raw/compact order in the second trial. Fresh scratch directories isolate the arms. The graph, product and embedding fixtures represent stored bytes, with authenticated graph traversal, exact similarity search and voice context measured separately. [Multi-model benchmarks](MULTIMODEL_BENCHMARKS.md)

The write process exits after acknowledging the last transaction, leaving the actual WAL segment available to the parent process. The single bounded segment is scanned with the native WAL reader, which checks record headers, checksums, ordering and decoded length. A separate timed `SharedDomain::open` replays the segment with compact writing off and validates the final sequence and all 64 values against the deterministic fixture. The validation scan can warm the OS page cache before reopen. These measurements exercise a process-exit recovery path on the development host. Physical power-loss qualification remains separate. [Production readiness](PRODUCTION_READINESS.md)

The writer records decoded WAL bytes, stored payload bytes, physical appends with header overhead, actual compact and raw-frame counts, data-file VFS traffic, and peak native reservations by class. Physical byte counts describe RelayDB file writes. Storage controller writes and filesystem amplification lie outside that measurement. Foreground timing includes commit through acknowledgement and point-read value materialization. `producer_prepare_ns` includes encoding or raw fallback and checksum calculation on the shard committer. Foreground process CPU includes all engine and caller work during the timed commits. The separate frame probe measures process CPU and wall time across actual reading, checksum validation and decoding. The paired CPU deltas estimate the effect of enabling compression under the recorded fixture and host cache. This short closed-loop case can compare codec and byte costs. Sustained admission and latency use the open-loop qualification. [Coordinator comparisons](COORDINATOR_CAPACITY.md)

## Measured results

The frozen release completed 44 cases and 22 matched raw/compact pairs. Each case recorded 32 timed commits and 32 point reads and verified all 64 values after replay. The offline verifier matched the input digests, decoded WAL layout, native reservations, source fingerprints and executable SHA-256. [Raw captures](../benchmarks/phase8-5-native/compression-workloads.jsonl) · [Verified tables](../benchmarks/phase8-5-native/compression-results.md)

- Repetitive JSON, diverse JSON, voice, products and graph records reduced WAL payload bytes by **86.4–96.8%**. Compact WAL payload for the voice fixture fell from 1,164.5 KiB to 91.5 KiB. Producer preparation including encoding and checksums rose from 23.85 to 130.62 µs per commit. [Verified tables](../benchmarks/phase8-5-native/compression-results.md)
- Dense Float32 fixtures saved **32.4–66.9%**. Compact producer preparation reached 303.30–558.34 µs per commit across the four dimensions. For 3,072 dimensions, foreground file write amplification dropped from 1.85× to 1.40× per input value byte. Frame scan CPU rose from 2.85 to 15.13 ms, and reopen wall time rose from 34.97 to 43.03 ms for the 32-commit case. [Verified tables](../benchmarks/phase8-5-native/compression-results.md)
- Random binary and precompressed zlib wrote all frames in `RLS1` even with compact writing enabled. The attempted compression left physical WAL bytes unchanged and increased producer preparation from 31.20 to 633.46 µs per random-binary commit and from 29.58 to 409.40 µs per zlib commit. Foreground process CPU per commit rose from 327.94 to 1,033.47 µs and from 377.45 to 741.38 µs respectively. [Verified tables](../benchmarks/phase8-5-native/compression-results.md)

Recovery data-file bytes matched between arms for every fixture. Median reopen wall times across the fixture profiles ranged from 18.73 to 34.97 ms for raw and 16.84 to 43.03 ms for compact. Foreground peak native reservations ranged from 5.58 to 6.16 MiB in the raw cases and 5.96 to 6.65 MiB with compact enabled. These results support independently decodable compact envelopes with the existing raw fallback. The payload profile determines whether the physical byte savings warrant the producer and recovery cost. [Raw captures](../benchmarks/phase8-5-native/compression-workloads.jsonl) · [Verified tables](../benchmarks/phase8-5-native/compression-results.md)

## Reproduction

Run on a host without another benchmark using the same storage device and keep the raw and compact cases serial. The runner records executable SHA-256, per-file source hashes, host, compiler, seed, case order, timings and failures in JSONL. It rejects pairs with differing input digests or differing decoded WAL size.

```sh
cargo build --offline --locked --release --manifest-path experiments/native-storage/Cargo.toml \
  --example phase85_compression
results="$(mktemp -d)"
python3 scripts/benchmark_phase85_compression.py \
  experiments/native-storage/target/release/examples/phase85_compression \
  "$results/compression-workloads.jsonl" --batches 32 --repeats 2 --seed 7204
```

Verify the capture and create the measurement tables offline with the exact executable and source snapshot used above. The verifier checks both fingerprints, the complete alternating case inventory, identical payloads and decoded WAL layouts across both arms, complete recovery, frame byte accounting, and memory budget bounds. [Capture summarizer](../benchmarks/phase8-5-native/compression_summary.py)

```sh
python3 docs/benchmarks/phase8-5-native/compression_summary.py "$results/compression-workloads.jsonl" \
  --source-root "$PWD" --binary experiments/native-storage/target/release/examples/phase85_compression
```
