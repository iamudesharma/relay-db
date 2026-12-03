# Phase 10.2 disk inverted-file comparison

The harness calls the authenticated embedded collection API on SQLite and experimental native storage. It ingests identical Float32 vectors and evaluates each request against a separately computed full-precision top ten. The linear Int8 control and indexed Int8 use the same scalar encoding and an exact rerank cap of 128. Each indexed request scans up to 1, 4, 8, 16, 32 or 64 posting lists. Query order rotates across probe settings. Rebuild, full checksum verification and process-side database close and reopen happen before the measured queries. The operating-system page cache can retain the verified file during reopen.

The 100,000-row fixture uses public multilingual E5 embeddings encoded for the Phase 10 ESCI evaluation. The one-million-row fixture contains 384-dimensional synthetic vectors drawn around 1,024 directions, with regular duplicates. The clustered holdout uses independent noise and samples 24 distinct cluster centers. The ESCI holdout is a separate slice of 24 queries starting at offset 64. [Holdout manifest](holdouts.json) · [Public-embedding fixture](../../phase10-vector-fulltext/vector/README.md) · [Clustered corpus generator](../../phase10-1-scalable-retrieval/disk/clustered.py)

## ESCI 100,000 by 384

The following rows each contain 24 queries per backend. All 336 requests completed through their assigned plan. Both backends produced identical recall and logical I/O across the probe settings. The workload ran on a shared development host alongside build activity.

| Plan | Recall@10 | Lowest per-query Recall@10 | SQLite p95 | Native p95 | Logical artifact bytes at p95 |
|---|---:|---:|---:|---:|---:|
| Linear Int8 | 1.0000 | 1.000 | 193.06 ms | 207.26 ms | 100% |
| IVF, 1 probe | 0.5167 | 0.000 | 16.77 ms | 17.77 ms | 2.69% |
| IVF, 4 probes | 0.7875 | 0.000 | 17.38 ms | 31.35 ms | 4.03% |
| IVF, 8 probes | 0.8583 | 0.300 | 17.88 ms | 34.31 ms | 6.38% |
| IVF, 16 probes | 0.9125 | 0.500 | 27.15 ms | 46.75 ms | 10.39% |
| IVF, 32 probes | 0.9500 | 0.500 | 39.33 ms | 85.18 ms | 18.08% |
| IVF, 64 probes | 0.9667 | 0.700 | 67.82 ms | 116.09 ms | 33.77% |

At 32 probes, logical artifact traffic at p95 fell by 81.6% from the linear control and observed mean Recall@10 reached 0.950. Per-query recall varied, including a 0.5 minimum at that setting. Indexed artifacts were 43,012,844 bytes with 382 lists. Linear artifacts were 42,327,496 bytes. The indexed build took 6.36 seconds on SQLite and 5.90 seconds on native, compared with 5.80 and 4.52 seconds for linear. All four unbuilt exact requests hit the two-second deadline. Whole-process RSS peaks were 29.42 MiB for SQLite and 40.95 MiB for native, including ingestion and exact references. Native indexing peaked at 28.10 MiB charged `index_work` and had released that charge at the end. [SQLite raw capture](esci-100k-sqlite.jsonl) · [Native raw capture](esci-100k-native.jsonl) · [Reconciliation](summary-100k.jsonl) · [Exit and process metrics](processes.jsonl)

## Clustered 1,000,000 by 384

Both backends reopened the verified 494-list snapshot and reproduced all 288 ordered exact top tens across the six indexed settings. Each probe setting used 24 queries per backend. The linear control reproduced the exact result order for all successful requests. P95 below uses successful requests for each plan, with acceptance reported separately.

| Plan | SQLite results / offered | SQLite p95 | Native results / offered | Native p95 | Logical artifact bytes at p95 |
|---|---:|---:|---:|---:|---:|
| Linear Int8 | 9 / 24 | 1,989.17 ms | 24 / 24 | 1,903.70 ms | 100% |
| IVF, 1 probe | 24 / 24 | 246.92 ms | 24 / 24 | 68.94 ms | 0.68% |
| IVF, 4 probes | 24 / 24 | 225.60 ms | 24 / 24 | 87.89 ms | 1.55% |
| IVF, 8 probes | 24 / 24 | 250.31 ms | 24 / 24 | 98.80 ms | 2.34% |
| IVF, 16 probes | 24 / 24 | 349.99 ms | 24 / 24 | 141.42 ms | 4.36% |
| IVF, 32 probes | 24 / 24 | 327.22 ms | 24 / 24 | 179.39 ms | 7.22% |
| IVF, 64 probes | 24 / 24 | 458.43 ms | 24 / 24 | 326.41 ms | 14.41% |

The indexed artifact held 424,744,692 bytes, compared with 423,237,880 bytes for the linear artifact. Indexed builds took 165.31 seconds on SQLite and 108.49 seconds on native. The linear builds took 100.45 and 75.69 seconds, respectively. Whole-child peak RSS was 28.17 MiB on SQLite and 45.36 MiB on native. Native peak total reservations were 120.92 MiB, including 28.10 MiB peak index work. Index work was zero at the end. The SQLite linear arm hit 15 two-second request deadlines. The two scale processes overlapped on the shared development host and reached query timing at different times. The clustered family and shared-host variations limit absolute latency and recall conclusions. The 10 ms p95 objective remains open. [SQLite raw capture](clustered-1m-sqlite.jsonl) · [Native raw capture](clustered-1m-native.jsonl) · [Reconciliation](summary-million.jsonl) · [Process exits and usage](processes.jsonl)

## Uniform 100,000 by 768

A separate serial screen with 24 independently seeded uniform queries reached 0.2958 mean Recall@10 at 64 probes on both backends, versus 1.000 for linear Int8. All 336 assigned requests completed. The 64-probe p95 was 82.87 ms on SQLite and 78.45 ms on native with 20.53% of indexed artifact bytes read at p95. Four unbuilt exact preflights reached the deadline. [Independent wider-dimension screen](uniform-768/README.md)

## Reproduction

Run from the repository root with the earlier Phase 10 fixture files available and sufficient disposable disk space. The benchmark creates and deletes its own temporary database. It persists the raw responses, exact ranking references, build and integrity timings, child resource usage, fingerprints and actual exit status. A run needs a new case name to preserve existing captures. The exact benchmark source is the frozen Phase 11 V3 archive with the nine-file disk overlay applied. [Base archive](../../phase11-graphrag/candidate-v3/source.tar.gz) · [Disk overlay](source-overlay.tar.gz) · [Source fingerprints](source.sha256) · [Focused recovery tests](focused-tests.log)

```sh
repro="$PWD/target/phase10-2-disk-reproduction"
mkdir -p "$repro/source"
tar -xzf docs/benchmarks/phase11-graphrag/candidate-v3/source.tar.gz -C "$repro/source"
tar -xzf docs/benchmarks/phase10-2-retrieval-performance/disk/source-overlay.tar.gz -C "$repro/source"
(
  cd "$repro/source"
  CARGO_TARGET_DIR="$repro/build" CARGO_INCREMENTAL=0 \
    cargo build --locked --offline --release -j 1 -p relay-core \
      --features native-multimodel,native-shared-wal --example phase10_1_disk_vectors
)
bin="$repro/build/release/examples/phase10_1_disk_vectors"
capture=target/phase10-2-disk-reproduction-captures
esci=target/phase10-vector-data
fixture=target/phase10-2-disk-reproduction-fixtures
python3 scripts/phase10_2/disk_holdouts.py "$fixture" "$esci/esci-heldout.f32"
for backend in sqlite native; do
  python3 scripts/phase10_2/run_disk_index.py "$capture" "esci-100k-$backend" \
    "$bin" "$backend" 100000 "$esci/esci-products.f32" \
    "$fixture/esci-holdout.f32" esci-multilingual-e5-small
done
python3 scripts/phase10_2/run_disk_index.py "$capture" clustered-1m-sqlite \
  "$bin" sqlite 1000000 target/phase10-1-disk-clustered/clustered.f32 \
  "$fixture/clustered-holdout.f32" clustered-10-2 &
sqlite_job=$!
python3 scripts/phase10_2/run_disk_index.py "$capture" clustered-1m-native \
  "$bin" native 1000000 target/phase10-1-disk-clustered/clustered.f32 \
  "$fixture/clustered-holdout.f32" clustered-10-2 &
native_job=$!
wait "$sqlite_job"
wait "$native_job"
python3 scripts/phase10_2/summarize_disk_index.py "$capture"/esci-100k-*.jsonl \
  "$capture"/clustered-1m-*.jsonl
```

Logical snapshot bytes include the checked routing directory and posting regions, excluding authoritative rerank reads. Reported process RSS is the whole-child high-water value. Native reservations measure the database's reservation counters separately. CPU usage covers the whole process including ingestion and exact ground truth. The release and focused test targets passed using the benchmark source. [Provenance](provenance.json) · [Fixture fingerprints](fixtures.sha256) · [Binary fingerprint](binary.sha256) · [Release log](release.log) · [Strict Clippy](clippy.log)
