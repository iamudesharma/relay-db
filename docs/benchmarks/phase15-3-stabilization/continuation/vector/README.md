# Bounded IVF mutation publication

The local authenticated embedded diagnostic uses the archived 100,000 ESCI product embeddings at 384 dimensions and the same 24 independent holdouts. It uses the same binary and workload for SQLite WAL/FULL and Native global WAL. Queries use 32 IVF probes, `ef=128`, and top ten. This is a local maintenance and correctness diagnostic.

Each case applies a deterministic series of insert, update or delete mutations through authenticated transactions. Updated and inserted rows derive from different earlier corpus rows with fixed coordinate permutations. Exact scoring streams the Float32 fixture with those mutations applied, outside timed publication. For both maintenance arms a query starts alongside publication and explicitly records the chosen plan, returned watermark and any budget error. The forced full arm releases the previous artifact before recording reconstruction time. Three final 30-mutation cases retain the base and previous sidecar to test cumulative updates. A close and reopen checks availability at the final source watermark. The two-hour sustained mixed and representative real-embedding million-vector gates require separate evidence.

Artifact bytes are final derived file bytes published by that invocation. Full IVF construction also writes and cleans up a temporary posting spool. Neither published bytes nor logical per-query candidate-file bytes represent physical device traffic. Process RSS covers the entire embedded program, including ingestion, exact-ground-truth calculation and both maintenance arms. Individual request timings exclude offline exact scoring and include the ordinary runtime and authorization path.

[Native-only recovery and mutation tests](native-only-ivf-tests.log) · [Dual-backend integration tests](../workspace/tests-all-features.log) · [Archived unmodified reference](../../vector/README.md) · [Mutation benchmark source](../../../../../crates/relay-core/examples/phase10_1_disk_vectors/mutations.rs) · [Analysis](../../../../../scripts/phase15_3/analyze_ivf_mutations.py)

## Results

Both arms exited successfully. The unchanged collection reproduced all 288 archived ordered IVF top tens, 144 per backend, with mean Recall@10 of 0.950 at 32 probes. The comparisons below use the updated exact ground truth for each generation. [SQLite capture](ivf-esci-100k-sqlite.jsonl) · [Native capture](ivf-esci-100k-native.jsonl) · [Derived metrics](summary.json) · [Process ledger](processes.jsonl)

| Mutations | Native normal / forced full publication | SQLite normal / forced full publication | Normal derived bytes, Native / SQLite |
| --- | ---: | ---: | ---: |
| Insert one | 160.04 ms / 4,390.76 ms | 158.40 ms / 6,308.03 ms | 429 / 431 |
| Update one | 160.42 ms / 4,484.07 ms | 156.86 ms / 5,904.47 ms | 432 / 434 |
| Delete one | 157.27 ms / 4,484.63 ms | 158.11 ms / 5,720.42 ms | 435 / 437 |
| Mixed 10 | 157.38 ms / 4,422.06 ms | 164.23 ms / 5,894.45 ms | 803 / 805 |
| Mixed 100 | 152.66 ms / 4,267.86 ms | 160.12 ms / 6,959.24 ms | 4,453 / 4,455 |
| Mixed 1,000 | 4,366.40 ms / 4,337.38 ms | 5,941.47 ms / 5,939.35 ms | 42,930,385 / 42,930,385 |
| Successive 30 + 30 + 30 | 150.23–155.57 ms per publication | 151.94–163.13 ms per publication | 1,614–4,054 / 1,616–4,056 |

The forced rebuilds published 42.93–43.01 MB. The normal 1,000-mutation case exceeded the 128-entry replay window and exercised the same full construction path. Acknowledging the 100 mutations across seven durable transactions took 43.74 ms on Native and 9.39 ms on SQLite in total. For 1,000 mutations across 63 transactions those totals were 385.57 ms and 80.35 ms. The timings report mutation acknowledgement and index readiness independently. [Per-case traces and acknowledgement samples](summary.json)

All 720 post-publication queries completed with a current watermark and no deleted IDs. Mean Recall@10 per case and arm ranged from 0.9458 to 0.9625 on both engines. Normal query p95 ranged from 36.21 to 52.49 ms on Native and from 36.90 to 51.65 ms on SQLite. The reported p95 scanned candidates ranged from 16,901 to 19,805 and logical candidate-file traffic from 7.78 to 8.89 MB. Every query launched concurrently at the start of a publication hit `GraphOverload(Deadline)` under its existing two-second budget, 15 per backend across both arms. Queries pinned during the stale interval can enter exact fallback, which exceeded this fixture's deadline. This leaves continuous query availability during publication unqualified. [Query results and bounds](summary.json)

The final sidecar was ready after reopen in 52.72 ms on Native and 13.25 ms on SQLite, including database open, authentication and status. Full integrity checks then took 137.26 and 138.66 ms respectively. Peak process RSS was 49.22 MiB on Native and 32.52 MiB on SQLite. Native's shared budget peaked at 66.88 MiB, with 28.10 MiB charged to index work and zero remaining when reported. Captured block I/O counters were zero, so the disk byte comparisons use the artifact inventory and logical scanner counters. The host's swap-out counter was stable; swap-ins rose. Process visibility and the swap summary sysctl were denied by this sandbox. [SQLite host samples](host-sqlite-before.txt) · [Native host samples](host-native-after.txt)

**Implemented and verified locally** for bounded mutation publication, authoritative validation, restart, rollback to exact retrieval after sidecar corruption, and full rebuilding when the journal is too old. Sustained query availability during indexing, larger incremental publication, representative real-embedding million-vector qualification, and dedicated latency evidence remain open. [Release and source hashes](candidate.sha256) · [ESCI input verification](esci-input-check.log)

## Reproduction

```sh
target_dir=target/phase15-3-cont-dual
cargo build --locked --offline --release --target-dir "$target_dir" \
  -p relay-core --features native-multimodel,native-shared-wal --example phase10_1_disk_vectors
capture=target/phase15-3-cont-ivf-reproduction
binary="$target_dir/release/examples/phase10_1_disk_vectors"
historical=docs/benchmarks/phase15-3-stabilization/vector
shasum -a 256 -c "$historical/esci-fixtures.sha256"
for backend in sqlite native; do
  python3 scripts/phase10_2/run_disk_index.py "$capture" "ivf-esci-100k-$backend" \
    "$binary" "$backend" 100000 target/phase10-vector-data/esci-products.f32 \
    target/phase10-2-disk-fixtures/esci-holdout.f32 esci-multilingual-e5-small \
    --mode ivf-only --measure-mutations
done
python3 scripts/phase15_3/analyze_ivf_mutations.py "$capture" "$historical"
```
