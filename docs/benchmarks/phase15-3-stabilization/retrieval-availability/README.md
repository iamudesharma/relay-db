# Phase 15.3 retrieval quality and index availability

The earlier continuation retains its original source, executable fingerprints and failed cases. The initial integrity check for this iteration verified all 265 archived capture files, six executables and release helpers, and the Native-only package. [Prior captures](../continuation/README.md) · [Integrity checks](verification)

## Failure attribution and frozen controls

The memory index filed each record under one signed dominant coordinate. The deployed query selected at most four signed coordinates and supplemented those postings with the ordered 64-record model prefix. The archived 100,000-record shifted holdouts had their exact nearest records outside both discovery sources. Exact Float32 reranking, temporal eligibility and provenance checks were downstream of the miss. [Archived per-case results](../continuation/memory/embedded-summary.json)

IVF opened the base and required a published sidecar whose watermark exactly matched the pinned source snapshot. An acknowledged mutation could move the source ahead of the artifact while publication was still verifying or writing the sidecar. The retained journal already represented those authoritative changes. The old query routed all 30 captured races to fallback, which exhausted the deadline. [Archived query races](../continuation/vector/README.md)

The frozen embedded memory binary ran twice per backend at 10,000 records in Native, SQLite, SQLite, Native order on separate disposable roots. No observed compiler or new swap-outs overlapped the four cases. Recall@10 was 0.325 across the two archived synthetic families in each arm. Every broad request reported incomplete. Latencies here are the old binary's results and are separate from the new development and holdout datasets.

| Frozen 10,000-record case | p50 | p95 | p99 | Peak process RSS |
| --- | ---: | ---: | ---: | ---: |
| Native first | 1.43 ms | 1.73 ms | 1.89 ms | 37.03 MiB |
| SQLite first | 2.14 ms | 2.46 ms | 2.49 ms | 13.33 MiB |
| SQLite second | 2.18 ms | 5.50 ms | 8.75 ms | 13.41 MiB |
| Native second | 1.42 ms | 1.77 ms | 2.32 ms | 35.92 MiB |

```sh
old=target/phase15-3-cont-dual/release/examples/phase15_memory_scale
for case_name in native-1 sqlite-1 sqlite-2 native-2; do
  /usr/bin/time -l "$old" "${case_name%%-*}" 10000 --semantic
done
for backend in sqlite native; do
  /usr/bin/time -l "$old" "$backend" 100000 --semantic
done
```

[Frozen 10,000 summary](baseline/summary.json) · [Process order](baseline/processes.log) · [Machine details](baseline/hardware.log)

The second frozen matched pair used 100,000 records, SQLite followed by Native. Recall@10 stayed at 0.450 on both. Native p50/p95/p99 were 1.57/2.98/5.15 ms at 37.11 MiB peak RSS. SQLite measured 2.57/10.03/10.51 ms at 13.36 MiB. Neither arm recorded new swap-outs. The archived 102.14 ms Native p95 coincided with 177,716 host swap-outs and did not reproduce in either the new 100,000-record comparison or the smaller matched repeats. These observations neither isolate the scheduler nor establish a storage-specific cause. [Frozen 100,000 summary](baseline/summary-100k.json) · [Process ledger](baseline/processes-100k.log)

[Independent memory qualification](memory/README.md) · [Matched disk comparison on the same E5 vectors](vector/matched-memory-geometry/README.md) · [100,000-vector IVF publication races](vector/README.md)

## Representative million-vector gate

The prepared ESCI Float32 corpus has 164,772 vectors at 384 dimensions. It supplies independent model embeddings but falls below target size. The ANN-Benchmarks GloVe-100 corpus offers 1,183,514 angular word vectors, 10,000 prepared query vectors and precomputed top-100 neighbors. It is a useful real-vector scale control for ANN geometry. An application semantic-memory quality claim would still need representative sentence or passage embeddings and independent relevance judgments. [ANN-Benchmarks data inventory](https://github.com/erikbern/ann-benchmarks/blob/main/README.md#data-sets)

Cohere's English Wikipedia archive is a prospective passage-scale source, with text and 768-dimensional model embeddings. Its dataset card required authentication from this environment. The Big ANN implementation specifies a one-million-vector crop, 5,000 query vectors from Simple English Wikipedia and inner-product ground truth. Qualifying RelayDB's cosine path with that file requires verifying normalization or recomputing cosine ground truth. MS MARCO passage ranking provides an independently judged larger text collection that needs a pinned embedding model and exact vector truth for a selected subset. These sources were outside the local experiments. The 0.95 Recall@10 and sub-100 ms p95 representative million-vector gate remains open. [Cohere archive](https://cohere.com/blog/embedding-archives-wikipedia) · [Dataset card](https://huggingface.co/datasets/Cohere/wikipedia-22-12-en-embeddings) · [Big ANN implementation](https://github.com/harsha-simhadri/big-ann-benchmarks/blob/main/benchmark/datasets.py) · [Microsoft MS MARCO](https://microsoft.github.io/msmarco/)

## Build and verification

Build before timed runs in separate target directories. The final source archive includes the timed benchmark driver. The earlier archive belongs to the application and package audit. Only the embedded example's historical identity check differs between them. The protected comparison covers the prior native kernel, catalog and lockfile paths. [Final source archive](source-final/source.tar.gz) · [Final source fingerprints](source-final/source.json) · [Application audit source](source/source.tar.gz) · [Refreeze comparison](verification/benchmark-source-refreeze.json) · [Protected source comparison](verification/storage-source-integrity.json) · [Executable fingerprints](candidate.sha256)

```sh
cargo build --locked --offline --jobs 2 --release --target-dir target/phase15-3-retrieval-dual \
  -p relay-cli --features graph,native-shared-wal,studio
cargo build --locked --offline --jobs 2 --release --target-dir target/phase15-3-retrieval-native \
  -p relay-cli --no-default-features --features graph,native-shared-wal,studio
cargo build --locked --offline --jobs 2 --release --target-dir target/phase15-3-retrieval-dual \
  -p relay-core --features native-multimodel,native-shared-wal \
  --example phase10_1_disk_vectors --example phase15_memory_scale
```

The [workspace ledger](workspace-final/summary.jsonl) contains exact format, Clippy and default and all-feature test commands. [Native-only selection](verification/native-only-final.log) · [Standalone research ledger](workspace/summary.jsonl) · [Native link, runtime and package audit](native-independence/summary.json) · [Legacy archive conversion](verification/legacy-archive.json) · [Authenticated interop checks](verification/interop-status.log) · [Dedicated host inventory](hosts/availability.json)

From the repository root, verify the local capture archive with `shasum -a 256 -c docs/benchmarks/phase15-3-stabilization/retrieval-availability/captures.sha256`. [Capture hashes](captures.sha256)

### Authenticated workload

The selected diagnostics use private loopback, the existing permit headers and the earlier absolute 60 workflow/s arrival schedule. Each backend runs a 35-second control and a 35-second window with three additional explicit semantic recalls and IVF publications. The 4,096-vector E5 side workload is separate from the captured 100,000-vector embedded rerun. The mixed workload still supplies regular fenced voice requests, indexed memory, app retrieval and periodic GraphRAG maintenance. Raw headers distinguish permit attempts, returned refusals and queue/service timing. [Fixture source](../../../../scripts/phase15_3/retrieval_availability.py)

Both mixed diagnostics met the existing bounded-refusal window thresholds. Native completed every offered workflow, and SQLite returned one context-slot refusal in the active arm. Both captured all six per-backend IVF queries at the current watermark during publication preparation or execution. [Raw captures and recovery](http/README.md)

```sh
python=sdks/python/.venv/bin/python
for backend in sqlite native; do
  if [ "$backend" = native ]; then target=phase15-3-retrieval-native; else target=phase15-3-retrieval-dual; fi
  out="new-phase15-3-retrieval-availability-$backend"
  "$python" scripts/phase15_3/retrieval_availability.py "$out" \
    --binary "target/$target/release/relaydb" --backend "$backend" \
    --corpus target/phase10-vector-data/esci-products.f32
  "$python" scripts/phase15_1/summarize.py "$out"
  "$python" scripts/phase15_2/analyze_permit_trace.py "$out/http.jsonl" \
    --mixed-operations "$out/operations.jsonl" --output "$out/permits.json"
done
```
