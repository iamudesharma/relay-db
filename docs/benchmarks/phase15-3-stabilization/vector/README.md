# Vector index maintenance and retrieval

## Baseline and stabilization scope

Inspecting the current runtime showed that every disk `rebuild` reread and encoded the authoritative vectors and replaced the file. The archived 100K by 384 ESCI screen measured complete IVF verification at 0.192 s Native and 0.168 s SQLite, compared with 5.90 s and 6.36 s for a fresh IVF build. Linear Int8 verification took 0.136 s and 0.140 s, compared with 4.52 s and 5.80 s to build. The archived clustered million-vector IVF measurements also separate roughly 1.36–1.47 s of verification from 108.49–165.31 s of building. Those fixed-source measurements motivated removing duplicate rebuild work. [Archived build and verification captures](../../phase10-2-retrieval-performance/disk/README.md)

The runtime uses the existing maintenance lane and the verification memory reservation to open a matching disk watermark and check the whole artifact. On successful verification it removes that collection's interrupted staging and posting spool and retains the verified generation. On a missing, corrupt or stale snapshot it takes the existing atomic replacement path with the full construction reservation and caller's deadline. An authoritative insertion, replacement or deletion still advances the source watermark. Real source changes still require full disk replacement. A resident index retains its bounded incremental journal replay. [Rebuild path](../../../../crates/relay-core/src/retrieval/catalog.rs) · [Disk lifecycle](../../../../crates/relay-core/src/retrieval/disk.rs)

The existing serving path continues to report logical posting traffic separately from authoritative rerank and physical-device reads. It excludes explicit IDs and hard filter or completeness requests from disk approximate search. The Phase 15 matched Float32 Faiss control also had low uniform-vector recall at comparable probe and row budgets. This release keeps IVF opt-in, preserves source watermark checks and keeps the probe configuration. Component-specific distance and decoding profiles, streaming mutation-cost qualification and a representative million-row real-embedding evaluation remain open. [Uniform routing control](../../phase15-stabilization/vector/README.md) · [Query plan and reranking](../../../vector/DISK_BACKED_ANN.md)

## Matched local measurements

The serial embedded runs used the same locked binary, source fixtures and read budgets on Native global WAL and SQLite WAL/FULL. Native ran first for ESCI and SQLite ran first for the wide fixture. Each arm used fresh disposable data and verified and reopened its derived artifact before the timed queries. All processes exited zero. Preflight on the shared Apple Silicon host reported load 4.02 on ten logical CPUs, no compilers and no new swap-outs. These short local samples qualify the measured behaviors. Dedicated hardware and broader sustained qualification remain pending. [Preflight](../hosts/before-vector.json) · [Executable and driver hashes](candidate.sha256) · [Executable recheck](candidate-check.log) · [Process ledger](processes.jsonl) · [Raw reconciliation](summary.json)

### Repeated maintenance on ESCI 100K × 384

| Backend and artifact | Verified-current rebuild median | Warm fresh rebuild median |
| --- | ---: | ---: |
| Native linear Int8 | 145.96 ms | 3,122.57 ms |
| SQLite linear Int8 | 138.37 ms | 4,213.04 ms |
| Native IVF Int8 | 141.93 ms | 4,285.53 ms |
| SQLite IVF Int8 | 147.70 ms | 5,407.61 ms |

Each cell is the median of three trials. Both arms kept the same definition, watermark and artifact length. Linear Int8 occupied 42,327,496 bytes and IVF Int8 occupied 43,012,844 bytes. The whole-process peaks were 41.23 MiB Native and 30.83 MiB SQLite. Native `IndexWork` peaked at 28.10 MiB through the IVF lifecycle and had released its charge at the last capture. The warm fresh control is a rebuild after explicit release. It measures full construction without the extra storage occupied by a stale prior artifact. [Native raw](esci-100k-native.jsonl) · [SQLite raw](esci-100k-sqlite.jsonl)

### Retrieval controls

| Fixture and route | Recall@10 | Native p50 / p95 / p99 (ms) | SQLite p50 / p95 / p99 (ms) | Logical artifact bytes at p95 |
| --- | ---: | ---: | ---: | ---: |
| ESCI 100K × 384, linear Int8 | 1.000 | 169.52 / 173.47 / 177.16 | 172.94 / 183.52 / 195.57 | 42,327,496 |
| ESCI 100K × 384, IVF at 32 probes | 0.950 | 27.40 / 34.81 / 36.11 | 31.39 / 37.67 / 50.55 | 7,775,972 |
| Mixed 10K × 1536, IVF at 32 probes | 0.867 | 26.72 / 30.68 / 32.38 | 29.91 / 32.33 / 33.44 | 4,357,829 |
| Mixed 10K × 1536, IVF at 64 probes | 0.900 | 38.91 / 44.06 / 44.64 | 41.74 / 45.04 / 45.35 | 7,324,490 |

Each ESCI arm completed its 168 assigned queries. Together they reproduced all 336 archived ordered top tens and the exact ground truth. The four separate unbuilt exact preflights reached the two-second budget. At 32 probes IVF screened 16,900 postings at p95 out of 100,000 rows and used 18.08% of artifact bytes. Native verified the IVF artifact in 136.80 ms and reported ready on reopen in 51.69 ms. SQLite reported 133.88 ms and 7.18 ms. The earlier ESCI 32-probe p95 was 85.18 ms Native and 39.33 ms SQLite on a shared host with overlapping work. This pass changed maintenance only. The latency observations describe the current host window, and the ordered results verify repeatable recall on these inputs. [Archived ESCI benchmark](../../phase10-2-retrieval-performance/disk/README.md#esci-100000-by-384) · [Measured ESCI results](summary.json)

Each wide arm completed all 144 assigned IVF queries. At 64 probes, recall was 1.000 in the clustered and near-duplicate families and 0.700 for the uniform family. Eight queries per family limit conclusions. IVF screened 3,938 entries at p95, read 43.35% of artifact bytes and used 178 posting lists overall. The 16,895,828-byte artifact built in 1.59 s Native and 1.87 s SQLite. Whole-process peak RSS was 49.75 MiB and 35.08 MiB respectively. Native peak charged `IndexWork` was 27.30 MiB. Both arms could serve the single unbuilt exact preflight within its two-second deadline. [Wide Native raw](mixed-10k-1536-native.jsonl) · [Wide SQLite raw](mixed-10k-1536-sqlite.jsonl) · [Per-family results and lifecycle metrics](summary.json)

The samples had zero assigned-route errors and fallbacks. Logical bytes count the selected artifact regions and omit authoritative reranking reads. Whole-process resource counters showed zero reported block I/O events on this platform and do not resolve physical-device bytes. The experiment establishes faster unchanged maintenance and preserves the recorded ESCI ranking. The million-vector real and sustained mutation acceptance targets remain open. The wide aggregate also fell short of 0.95 recall at the reported probe settings. [Raw reconciliation](summary.json)

## Regression coverage

The disk lifecycle suite exercises sequential Int8 and Float16 and indexed Int8, including reopening, staging cleanup, corrupt artifact repair and scoped access. The verified rebuild regressions check that the published inode is retained on Unix. The IVF lifecycle races an authoritative deletion with a read. The response must agree with the watermark of its pinned snapshot, and reads after the write acknowledgment must omit the deletion from fallback and after rebuilding. All four focused Native-only integration tests passed. [Disk regressions](../../../../crates/relay-core/tests/phase10_1_disk.rs) · [Native-only log](native-only-disk-tests.log)

```sh
CARGO_TARGET_DIR=target/phase15-2-native-tests cargo test --locked --offline --jobs 2 \
  -p relay-core --no-default-features --features native-multimodel,native-shared-wal \
  --test phase10_1_disk -- --test-threads=1
```

## Reproduction

Build before timed measurements. Both backend arms use the same dual-backend example and the authenticated embedded API on disposable roots. The warm real-data arm uses the same first 100,000 ESCI product vectors and the same independent 24 queries as the archive. Ground truth is computed directly from Float32 files. Each codec alternates three measured pairs of verified-current `rebuild` and fresh `rebuild` after an explicit release on the same watermark. The release itself is outside the timed fresh-build operation. The fresh arm measures construction in a warm process, before an old artifact adds extra storage usage. This isolates unchanged maintenance cost from a mutation and stale-replacement workload. [ESCI input hashes](esci-fixtures.sha256) · [Input checksum check](esci-fixtures-check.log) · [Runner](../../../../scripts/phase10_2/run_disk_index.py) · [Example](../../../../crates/relay-core/examples/phase10_1_disk_vectors.rs)

The independent wide diagnostic has 5,000 clustered rows, 2,500 uniform rows and 2,500 near-duplicate rows at 1536 dimensions. The 24 held-out queries use separate seeds, eight per family, with independently sampled directions and noise in the shared latent space. Use the recorded NumPy version and verify the raw vectors against the manifest. [Wide fixture manifest](mixed-1536-fixture.json) · [Fixture generator](../../../../scripts/phase15_3/vector_mixed_fixture.py)

```sh
target_dir=target/phase15-3-dual
cargo build --locked --offline --release --target-dir "$target_dir" \
  -p relay-core --features native-multimodel,native-shared-wal --example phase10_1_disk_vectors
binary="$target_dir/release/examples/phase10_1_disk_vectors"
capture=target/phase15-3-vector-reproduction
runner=scripts/phase10_2/run_disk_index.py
shasum -a 256 -c docs/benchmarks/phase15-3-stabilization/vector/esci-fixtures.sha256
for backend in native sqlite; do
  python3 "$runner" "$capture" "esci-100k-$backend" "$binary" "$backend" 100000 \
    target/phase10-vector-data/esci-products.f32 target/phase10-2-disk-fixtures/esci-holdout.f32 \
    esci-multilingual-e5-small --measure-maintenance
done
fixture=target/phase15-3-vector-reproduction-fixture
python3 scripts/phase15_3/vector_mixed_fixture.py "$fixture"
for backend in sqlite native; do
  python3 "$runner" "$capture" "mixed-10k-1536-$backend" "$binary" "$backend" 10000 \
    "$fixture/corpus.f32" "$fixture/heldout.f32" mixed-10k-1536 --mode ivf-only --dimensions 1536
done
```
