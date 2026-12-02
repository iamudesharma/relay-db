# Persistent-memory Linear Int8 qualification

The authenticated embedded driver writes fresh private persistent-memory collections under each backend. Stages use 10,000 and 100,000 authoritative records. The E5 fixture retains the archived 24 queries and adds 24 disjoint ESCI query IDs per stage. The synthetic fixture retains the independent aligned, shifted, uniform and clustered cases. Exact Float32 neighbors and externally labeled ESCI relevance are scored independently. The archived and independent case families are reported separately. [Fixture provenance](fixture-provenance.json) · [Independent query vectors](esci-independent-queries.f32) · [Exact neighbors and judgments](esci-independent-reference.json)

For each stage, the driver publishes a Linear Int8 artifact using authenticated reindexing. It closes and reopens the runtime for the first recall at each budget for two fixed probes. It then verifies artifact reuse separately before the warm series. The OS file cache stays intact throughout, as in the prior control. First-request timings exclude database open, build and explicit verification, which are recorded separately. The 1,000 ms and 2,000 ms budgets match the prior workload. The 250 ms budget is a separately reported default-budget screen. Warm order rotates across queries and budgets. [Previous compact path results](../retrieval-availability/memory/README.md)

Recall and wall latency apply to the full memory request, including bounded hydration, authoritative reranking, eligibility and evidence. Candidate recall counts candidates visible after authorization. Candidate-file bytes are logical reads. Native VFS counters and whole-process RSS measure separate resource layers. Historical identity and lexical valid-time checks run outside the current-memory query series, followed by forgetting and cross-tenant isolation checks.

## Real E5 retrieval

Each backend returned all 300 current-memory requests, including 288 warm requests and 12 runtime-first requests. Responses disclosed incomplete discovery. Both exact-revision and lexical valid-time probes returned the expected revisions after reopening. Cross-tenant exclusion and forgetting checks passed. The 10,000-record warm Recall@10 was 1.000 at each budget on both backends. Its warm p95 ranged from 23.50 to 24.74 ms on SQLite and from 22.59 to 23.74 ms on Native.

| Warm 100,000 E5 results, 48 queries per budget | SQLite recall | SQLite p50 / p95 / p99 | Native recall | Native p50 / p95 / p99 |
| --- | ---: | ---: | ---: | ---: |
| 250 ms | 0.9083 | 182.77 / 212.06 / 220.61 ms | 0.8646 | 184.36 / 213.19 / 214.10 ms |
| 1,000 ms | 0.9896 | 183.06 / 206.45 / 208.80 ms | 0.9896 | 186.57 / 204.94 / 219.80 ms |
| 2,000 ms | 0.9896 | 182.43 / 202.54 / 216.05 ms | 0.9896 | 188.76 / 210.94 / 213.97 ms |

At 1,000 and 2,000 ms both engines recovered 0.9958 of archived exact neighbors and 0.9833 on independent queries. Authorized candidate recall was 1.000. The response budget omitted five exact neighbors per 48 queries. Judged E/S precision and graded nDCG@10 were 0.3500 and 0.4133 for the archived cases, and 0.2667 and 0.3680 for the independent cases. The combined judged values were 0.3083 and 0.3906. The prior compact path measured 0.7083 recall and 1,556.91 ms p95 on the same archived SQLite case set at 2,000 ms. Native measured 0.9875 and 1,201.18 ms. The matched archived partitions now measure 205.36 ms SQLite and 210.94 ms Native at 2,000 ms. These are separate local runs. [Prior memory reference](../retrieval-availability/memory/README.md#measured-e5-controls) · [SQLite raw](runs/esci-sqlite.jsonl) · [SQLite summary](runs/esci-sqlite-summary.json) · [Native raw](runs/esci-native.jsonl) · [Native summary](runs/esci-native-summary.json)

At 250 ms, four SQLite and six Native scans reached their allocated scan deadline and used bounded fallback. The other 44 SQLite and 42 Native scans completed. The 0.95 accuracy objective passed at 1,000 and 2,000 ms and missed at 250 ms on this E5 workload. The warm p95 also exceeded the 100 ms stretch objective. At 1,000 ms p95 file scan work was 184.60 ms SQLite and 188.10 ms Native. P95 authoritative hydration was 26.31 ms and 22.65 ms. File scan time includes logical reads, integrity validation and Int8 scoring. Each completed scan read 44,728,756 logical candidate-file bytes. Native recorded 76,161,024 additional VFS data-read bytes across its 144-query warm 100,000-record window, with zero additional VFS WAL-read bytes. The VFS and candidate-file counters cover distinct I/O and include service from the operating-system cache.

The first request after each 100,000-record runtime reopen reached 1.000 recall in all six probes per backend. The six measured SQLite first requests took 186.60–489.46 ms and Native took 178.15–241.39 ms. All scans found the published artifact. SQLite's two longest first requests spent 261.67 and 289.68 ms in authoritative hydration. Separate 100,000-record runtime open measurements were 5.97–245.13 ms SQLite and 39.89–50.93 ms Native. Build and verified reuse respectively took 5,839.65 and 140.39 ms SQLite, and 3,211.76 and 145.56 ms Native. Each artifact occupied 44,728,756 bytes. The Native process peaked at 63.75 MiB RSS. Its global reservation high-water was 125.08 MiB, with a 1 GiB configured capacity. The initial SQLite arm captured its full query and recovery series. Its host timing wrapper failed at the restricted clock-rate query after the child finished, leaving its peak RSS unavailable. [Raw process ledger](runs/processes.jsonl) · [Native resource log](runs/esci-native.time.log) · [Initial SQLite timing wrapper failure](runs/esci-sqlite.time.log)

The separate SQLite repeat used direct child resource accounting and exited successfully at 39.77 MiB peak RSS. It reproduced 0.9896 warm recall at 1,000 and 2,000 ms, with p95 of 207.62 and 215.50 ms. The six runtime-first requests again reached 1.000 recall and took 181.01–237.18 ms. The initial 476–489 ms hydration tails did not reproduce. The repeat's 250 ms cohort reached 0.9479 recall with two scan-deadline fallbacks, below the same 0.95 objective. The repeat's build and explicit reuse verification took 4,989.24 ms and 136.83 ms. Its host swap-out count stayed flat and its boundary samples recorded zero compiler processes. [SQLite repeat raw](runs/esci-sqlite-rusage.jsonl) · [SQLite repeat summary](runs/esci-sqlite-rusage-summary.json)

These measurements used a frozen local example executable and disposable roots. The Native arm recorded zero compiler activity at its boundaries and an increase of 33,948 host swap-out pages during the run. Ingestion completed on both engines. Native inserted the final 90,000 records in 533.67 seconds and the initial SQLite arm in 212.97 seconds. Spaced host samples after Native exited showed stable swap-outs. This local evidence keeps host-pressure causation and dedicated capacity qualification open. [Frozen inputs](runs/e5-candidate.sha256) · [First host settling sample](runs/post-native-settle-first.log) · [Second host settling sample](runs/post-native-settle-second.log)

## Synthetic holdouts

Both backends returned all 156 current-memory requests across the 10,000 and 100,000 record stages. Exact Recall@10 was 1.000 for each budget, family and runtime-first probe. All 144 warm requests per engine returned the two independently sourced opposing facts and reported a conflict. The 100,000-record graded nDCG@10 remained 0.9642. All current queries explicitly reported incomplete discovery. Both backends passed historical revision, cross-tenant isolation and forgetting checks. [SQLite raw](runs/synthetic-sqlite.jsonl) · [SQLite summary](runs/synthetic-sqlite-summary.json) · [Native raw](runs/synthetic-native.jsonl) · [Native summary](runs/synthetic-native-summary.json)

| Warm synthetic p95 at 250 / 1,000 / 2,000 ms | SQLite | Native |
| --- | ---: | ---: |
| 10,000 records | 10.48 / 8.79 / 9.84 ms | 8.60 / 8.24 / 8.11 ms |
| 100,000 records | 55.92 / 55.33 / 54.87 ms | 55.18 / 56.85 / 55.38 ms |

At 100,000 records, all six runtime-first requests per engine completed within 58.06 ms. The 12,711,080-byte artifact took 278.12 ms to build and 44.17 ms to verify on SQLite. Native built and verified it in 405.75 and 41.19 ms. Whole-process peak RSS was 13.95 MiB SQLite and 45.31 MiB Native. The previous 100,000-record warm short-budget recall was 0.050 on each backend. Its long-budget p95 reached 143.47 ms on SQLite and 184.15 ms on Native with full recall. Host swap-outs rose during both synthetic arms. The runner preserved each complete capture and paused between arms until host swap-outs stabilized. [Prior synthetic control](../retrieval-availability/memory/README.md#independent-synthetic-holdouts) · [Synthetic fixture fingerprints](runs/synthetic-candidate.sha256) · [Process ledger](runs/processes.jsonl)

## Authenticated HTTP isolation and recovery

The existing private loopback driver retained the absolute 60-workflow/s arrival schedule, 66.67 ms lateness threshold, four tenants and four shards. The new setup prepared the 192-record, three-dimensional memory artifact through authenticated maintenance. Each runtime stopped and started before the first 250 ms memory request. Both returned the expected top record, reported incomplete discovery and excluded another tenant. SQLite published the 16,804-byte file in 30.78 ms and answered first in 4.69 ms. The SQLite-free Native executable took 26.47 ms to publish and 4.19 ms to answer. The timed overlay window ran three explicit memory probes with three concurrent IVF publications and the unchanged foreground mix. [SQLite raw operations](http/sqlite/operations.jsonl) · [Native raw operations](http/native/operations.jsonl) · [Frozen binaries and driver](http/candidate.sha256)

| HTTP backend and 35-second window | In-window completions | Context p95 | Fenced turn p95 | Memory p95 | Graph p95 | ANN p95 | Write p95 | Sampled peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite quiet | 2,100/2,100 | 8.28 ms | 8.22 ms | 5.09 ms | 6.64 ms | 5.81 ms | 6.20 ms | 26.94 MiB |
| SQLite overlay | 2,100/2,100 | 7.28 ms | 7.51 ms | 4.01 ms | 6.03 ms | 4.42 ms | 4.89 ms | 37.66 MiB |
| Native quiet | 2,100/2,100 | 7.09 ms | 19.59 ms | 5.12 ms | 6.02 ms | 5.37 ms | 11.73 ms | 30.81 MiB |
| Native overlay | 2,100/2,100 | 6.66 ms | 17.38 ms | 4.02 ms | 5.06 ms | 4.25 ms | 10.74 ms | 33.44 MiB |

All four windows met the local bounded-refusal contract. Scheduling misses, admission refusals, drain completions, reader refusals and trace problems were zero. Both engines verified 420 acknowledged documents, 831 retained events, four voice epochs and their current memory revisions after reopening. All 36 side probe operations completed. Each backend's six IVF reads returned incomplete current-watermark results during preparation or publication. System swap-out counters stayed flat through the pair. These short windows qualify the small prepared memory fixture and concurrent IVF exercise on this local host. Corpus-scale foreground contention and dedicated sustained qualification remain open. [SQLite summary](http/sqlite/summary.json) · [SQLite permit trace](http/sqlite/permits.json) · [Native summary](http/native/summary.json) · [Native permit trace](http/native/permits.json) · [Original SQLite launcher failure](http/sqlite-launcher.log)

## Independent E5 IVF publication controls

The frozen disk runner uses the same 100,000 ESCI records and the 24 new query vectors. Each mutation case rotates to a distinct held-out probe. The normal and explicit-release arms for a case use the same probe. Exact reference sets are recomputed after every mutation outside the timed publication interval. Offline summarization independently checks the reported recall from the returned IDs and the updated exact reference. [Independent query vectors](esci-independent-queries.f32) · [IVF raw SQLite](ivf-independent/ivf-esci-100k-sqlite.jsonl) · [IVF raw Native](ivf-independent/ivf-esci-100k-native.jsonl) · [IVF summary](ivf-independent/summary.json)

| Concurrent IVF cohort | SQLite | Native |
| --- | ---: | ---: |
| Journal-covered normal publications | 8/8 returned at 38.61 ms p95 | 8/8 returned at 38.13 ms p95 |
| Updated exact Recall@10, covered | 0.825 | 0.825 |
| Metadata-only control | 1/1 at 34.33 ms, 1.000 recall | 1/1 at 36.63 ms, 1.000 recall |
| Journal exhausted | 1 bounded deadline | 1 bounded deadline |
| Base explicitly released | 6 bounded deadlines | 6 bounded deadlines |

Every returned race used the journal overlay and returned the current watermark before publication completed. The results disclosed incomplete retrieval. The release and exhausted-journal controls retained their bounded fallback. Each backend returned all 384 post-publication queries and verified the current generation after reopening. The analyzer checked 393 updated exact-reference comparisons per backend, including the nine returned race queries. Whole-process peak RSS was 33.39 MiB SQLite and 55.48 MiB Native. Host swap-outs rose between the HTTP close and the IVF midseries sample, then stayed constant through the second arm. [Process ledger](ivf-independent/processes.jsonl) · [Host midseries](ivf-independent/host-midseries.log) · [Host close](ivf-independent/host-after.log)

The independent unchanged-generation control returned all 144 queries per backend and reached Recall@10 of 0.850 at 32 probes. The archived 0.950 result remains scoped to its earlier queries. The independent result qualifies availability with journal coverage and misses the 0.95 recall objective for this IVF configuration. IVF remains opt-in. [Archived IVF evidence](../retrieval-availability/vector/README.md)

## Reproduce

Use the pinned offline dataset and E5 model inputs in the fixture provenance. Copy the exact archived fixture from disposable storage or regenerate it with the prior recipe. Prepare the additional ESCI holdouts and all executables before starting timed measurements. [Prior recipe](../retrieval-availability/memory/README.md#reproduce) · [Release verification](verification/README.md)

```sh
archived=target/phase15-3-avail-memory
inputs=target/phase15-3-memory-vector-reproduction-inputs
python3 scripts/phase15_3/memory_quality_fixture.py "$inputs/esci-holdout" holdout \
  --esci target/phase10-vector-data --model target/phase10-text \
  --include-esci-fixture "$archived/esci-holdout/fixture.json"
cargo build --locked --offline --jobs 2 --release --target-dir target/phase15-3-memory-vector-dual \
  -p relay-core --features native-multimodel,native-shared-wal \
  --example phase15_memory_scale --example phase10_1_disk_vectors
cargo build --locked --offline --jobs 2 --release \
  --target-dir target/phase15-3-memory-vector-dual -p relay-cli \
  --features graph,native-shared-wal,studio
cargo build --locked --offline --jobs 2 --release \
  --target-dir target/phase15-3-memory-vector-native -p relay-cli \
  --no-default-features --features graph,native-shared-wal,studio
```

Run the arms serially after builds finish. Use a new capture directory to preserve existing raw evidence. The SQLite resource repeat used the same fixture and binary.

```sh
out=target/phase15-3-memory-vector-reproduction
binary=target/phase15-3-memory-vector-dual/release/examples/phase15_memory_scale
for backend in sqlite native; do
  python3 scripts/phase15_3/run_memory_quality.py "$out" "esci-$backend" \
    "$binary" "$backend" "$inputs/esci-holdout/fixture.json"
done
python3 scripts/phase15_3/run_memory_quality.py "$out" esci-sqlite-rusage \
  "$binary" sqlite "$inputs/esci-holdout/fixture.json"
for backend in native sqlite; do
  python3 scripts/phase15_3/run_memory_quality.py "$out" "synthetic-$backend" \
    "$binary" "$backend" "$archived/synthetic-holdout/fixture.json"
done
for case in esci-sqlite esci-native esci-sqlite-rusage synthetic-native synthetic-sqlite; do
  python3 scripts/phase15_3/summarize_memory_quality.py "$out/$case.jsonl" "$out/$case-summary.json"
done
```

Run the authenticated controls serially against the two final release executables.

```sh
python=sdks/python/.venv/bin/python
for backend in sqlite native; do
  target=dual
  if [ "$backend" = native ]; then target=native; fi
  capture="$out/http/$backend"
  "$python" scripts/phase15_3/retrieval_availability.py "$capture" \
    --binary "target/phase15-3-memory-vector-$target/release/relaydb" \
    --backend "$backend" --corpus target/phase10-vector-data/esci-products.f32 --memory-linear
  "$python" scripts/phase15_1/summarize.py "$capture"
  "$python" scripts/phase15_2/analyze_permit_trace.py "$capture/http.jsonl" \
    --mixed-operations "$capture/operations.jsonl" --output "$capture/permits.json"
done
```

Use the frozen disk example and the recorded independent query file for the rotating-probe IVF pair.

```sh
evidence=docs/benchmarks/phase15-3-stabilization/memory-vector-integration
binary=target/phase15-3-memory-vector-dual/release/examples/phase10_1_disk_vectors
for backend in native sqlite; do
  python3 scripts/phase10_2/run_disk_index.py "$out/ivf-independent" "ivf-esci-100k-$backend" \
    "$binary" "$backend" 100000 target/phase10-vector-data/esci-products.f32 \
    "$evidence/esci-independent-queries.f32" esci-multilingual-e5-small \
    --mode ivf-only --measure-mutations
done
python3 scripts/phase15_3/analyze_ivf_mutations.py "$out/ivf-independent"
```

Verify the capture and workload-source checksums from the repository root with `shasum -a 256 -c`. [Capture checksums](benchmark-captures.sha256) · [Workload-source checksums](benchmark-source.sha256)
