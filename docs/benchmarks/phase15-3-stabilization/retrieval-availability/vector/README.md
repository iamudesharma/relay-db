# IVF query availability during publication

The archived incremental IVF diagnostic already published bounded sidecars at the current authoritative watermark, but the foreground planner required one to be present at precisely that watermark. Any successful collection mutation between publications sent broad queries to exact fallback. The fixture's existing two-second budget stopped all 30 concurrent searches. The archived forced-full arm explicitly deleted the base before rebuilding. The 1,000-mutation normal arm had an immutable base with more writes than the 128-entry journal retained. [Archived captures and limitations](../../continuation/vector/README.md)

The candidate replays the missing suffix in each reader's pinned view using the same collection-local journal and touched-record overlay as maintenance. An in-memory overlay still masks old vector and metadata versions, admits live touched vectors and reranks authoritative Float32 records. Query results record the current stamp, selected base watermark, number of replayed entries and touched records. Index readiness and integrity verification remain tied to the atomic publication.

## Matched ESCI workload

Keep the archived 100,000 384-dimensional ESCI product vectors, 24 independent queries, 32 disk probes, `ef=128`, top ten and two-second query deadline. Run the same mutation acknowledgements and publish race for both backends on fresh disposable data directories. Both arms use the existing authenticated embedded API. The concurrent query uses the first held-out vector and verifies its returned watermark and deletion exclusion. Its recall compares against the updated exact ground truth. Separate mutation acknowledgement, publication, concurrent query and post-publication query latencies.

Each backend offers the 15 original concurrent probes: eight journal-covered, one behind an exhausted journal and six after explicit artifact release. It then adds one separately scored metadata-only update and checks exact filtered eligibility against its new evidence. The covered class exercises the proposed behavior. The exhausted and release classes retain exact fallback when possible, and count all deadline or other errors separately. Returned approximate and incomplete answers count as available responses only.

The bench records relative query and publication timing and the selected overlay. Individual syscall intervals and atomic rename timing remain unmeasured. The five focused integration tests passed and exercise unfinished staging, a query racing verification and publication, metadata and visibility changes, corrupt sidecar fallback, journal exhaustion, and restart. The pinned-watermark unit passed a controlled case where an older journal view encounters a sidecar for a newer snapshot. [Integration test log](../verification/ivf-focused.log) · [Pinned-watermark unit test log](../verification/ivf-pinned-unit.log)

## Representative million-vector gate

The local ESCI asset has 164,772 independent vectors. The Big ANN `caselaw-1M` benchmark is a separate public candidate with one million single-vector court cases, Float32 1,536-dimensional `text-embedding-3-small` embeddings, an independent single-vector query pool, and exact Euclidean top-100 ground truth for the one-million prefix. The source case data uses CC0 and the embedding and auxiliary files use CDLA-2.0. A RelayDB cosine run would establish that the Euclidean ordering is equivalent under normalization or compute its own exact cosine reference on the pinned subset and query split. The fixture was identified from publisher documentation and remains unrun. Its base input alone is about 6.14 GB and the hex-encoded authoritative Float32 field adds about 12.29 GB before index builds, reservations and engine overhead. The available developer workspace could not stage that combination alongside the pinned artifacts. The archived clustered synthetic, uniform and 100K real ESCI results retain their distinct scope. [Dataset preparation and terms](https://github.com/harsha-simhadri/big-ann-benchmarks/blob/main/dataset_preparation/caselaw_dataset.md#single-vector-files) · [Dataset dimensions and Euclidean metric](https://github.com/harsha-simhadri/big-ann-benchmarks/blob/main/benchmark/datasets.py#L3244-L3306)

## Measured results

Both final frozen example runs exited zero. They reproduced all 288 archived IVF top-ten sequences, 144 per backend, and the 0.950 Recall@10 at 32 probes on the unchanged collection.

| Concurrent cohort | Offered per engine | Archived responses per engine | Native responses | SQLite responses | Native p50 / p95 / p99 | SQLite p50 / p95 / p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Journal-covered normal publishing | 8 | 0 | 8 | 8 | 21.91 / 24.32 / 24.32 ms | 23.44 / 29.67 / 29.67 ms |
| 1,000 mutations, journal exhausted | 1 | 0 | 0 | 0 | deadline | deadline |
| Explicit release before rebuilding | 6 | 0 | 0 | 0 | six deadlines | six deadlines |
| Separate metadata-only control | 1 | — | 1 | 1 | 24.53 ms | 26.25 ms |

All 16 covered original queries used journal overlays and answered before their publication calls completed. Each was approximate and incomplete, returned its pinned current watermark, excluded deleted IDs and reached 1.000 Recall@10 on the same held-out probe. The remaining 14 original queries reached the existing two-second exact-fallback deadline, including 12 explicit-release controls and two journal-exhausted controls. No complete retrieval was counted among the 30 races. Both additional metadata-only races used one journal entry and matched their current exact reference. A separate exact ID and metadata filter verified the new evidence and current watermark on each backend before publication. [Case-level response and failure counts](summary.json) · [Archived cohort baseline](baseline-concurrent.json)

| Resource or duration | Native | SQLite WAL/FULL |
| --- | ---: | ---: |
| Incremental publication, covered cases | 151.73–160.20 ms | 152.39–170.13 ms |
| Incremental derived bytes, covered cases | 434–4,458 | 432–4,456 |
| Forced-full publication | 4.25–4.66 s | 5.52–6.04 s |
| Normal 1,000-mutation rebuild | 4.56 s | 6.02 s |
| Acknowledge 100 / 1,000 mutations | 49.62 / 367.91 ms | 8.86 / 76.71 ms |
| Reopen and readiness / full integrity verify | 52.51 / 136.19 ms | 9.42 / 136.53 ms |
| Whole-process peak RSS | 58.00 MiB | 34.84 MiB |

The covered searches replayed 1–100 journal entries, with 1–100 touched IDs and approximately 4.11–4.49 MB of logical candidate-file reads per request. Those bytes include the opened sidecar where present, and exclude the authoritative journal and reranking lookups. Full publication wrote about 43 MB of final derived files plus a temporary posting spool. The Native reservation reached 66.88 MiB globally and 28.10 MiB in index work, with zero index-work bytes retained at the report. The reported block I/O counters were zero, so these figures describe logical and artifact bytes. The paired series had zero compiler processes in preflight and the arm-boundary samples. Host swap-outs stayed constant. [Process ledger](processes.jsonl) · [Preflight](host-preflight.json) · [Native postflight](host-native-after.json) · [SQLite postflight](host-sqlite-after.json)

All 768 post-publication observations returned current-watermark results without deleted IDs, including 48 from the new metadata control. Recall@10 ranged from 0.9458 to 0.9625 per case and mode. Per-case p95 was 34.89–43.34 ms Native and 35.83–46.41 ms SQLite. Per-case p99 was 35.49–71.51 ms Native and 37.63–47.51 ms SQLite. Restart restored the current sidecar and both full verification requests passed. These measurements establish availability with covered journal overlays in this local fixture. Availability after base release, wider mutation bursts, sustained multi-tenant query ranges, and dedicated performance qualification remain open. [Native capture](ivf-esci-100k-native.jsonl) · [SQLite capture](ivf-esci-100k-sqlite.jsonl) · [Executable fingerprint](candidate-example.sha256) · [Fixture verification](esci-input-check.log)

## Reproduce

```sh
target_dir=target/phase15-3-retrieval-dual
cargo build --locked --offline --release --target-dir "$target_dir" \
  -p relay-core --features native-multimodel,native-shared-wal --example phase10_1_disk_vectors
capture=target/phase15-3-ivf-availability-reproduction
binary="$target_dir/release/examples/phase10_1_disk_vectors"
historical=docs/benchmarks/phase15-3-stabilization/vector
shasum -a 256 -c "$historical/esci-fixtures.sha256"
for backend in native sqlite; do
  python3 scripts/phase10_2/run_disk_index.py "$capture" "ivf-esci-100k-$backend" \
    "$binary" "$backend" 100000 target/phase10-vector-data/esci-products.f32 \
    target/phase10-2-disk-fixtures/esci-holdout.f32 esci-multilingual-e5-small \
    --mode ivf-only --measure-mutations
done
python3 scripts/phase15_3/analyze_ivf_mutations.py "$capture" "$historical"
```
