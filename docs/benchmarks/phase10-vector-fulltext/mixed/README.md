# Sustained authenticated mixed retrieval

The two completed 20-minute windows use the same release executable. Each process opens a fresh database with four physical shards and one reader worker per shard, authenticates an application tenant and routes operations to its partition. The fixture runs against production-profile SQLite, then experimental native storage with compact global WAL, 1 ms dwell, 64 MiB target segments, 48 MiB checkpoint threshold and 1,024 clean and dirty pages per shard. Both use bounded graph and search operations. [Frozen source and file hashes](../runtime/candidate/source.json) · [Workload](../../../../experiments/native-storage/examples/phase9_graph/search_mixed.rs)

## Results

Both backends completed 28,960 operations from 14,480 scheduled lane arrivals. Each acknowledged 2,400 finalized turns and 2,400 atomic background batches. The event consumer accounted for 12,000 events through the final reopen, including all 2,400 four-record transaction chains. Each backend executed 4,800 actual HNSW queries at Recall@5 1.000 on the labeled synthetic catalog. All 84,000 returned hits per backend satisfied the hard exclusions and evidence checks. There were zero missed arrivals, admission refusals, worker errors or ranking fallbacks. Each index verified successfully after reopen and rebuild. [Reconciled results](summary.jsonl) · [Raw latencies, timing windows and operation counters](sustained-complete.jsonl)

| Operation | Completions per backend | SQLite p95 / p99, ms | Native p95 / p99, ms |
| --- | ---: | ---: | ---: |
| Foreground finalized turn, from scheduled arrival | 2,400 | 10.856 / 12.947 | 17.446 / 22.376 |
| Foreground history and fenced graph/vector/text context | 2,400 | 5.073 / 8.849 | 4.913 / 9.340 |
| Background atomic document, edge and vector mutations | 2,400 | 11.788 / 14.175 | 18.997 / 23.503 |
| Filtered exact Float32 search | 4,800 | 3.360 / 5.703 | 3.306 / 6.483 |
| Filtered HNSW | 4,800 | 0.535 / 0.972 | 0.513 / 1.437 |
| Filtered BM25 | 4,800 | 1.550 / 2.491 | 1.897 / 4.036 |
| Index rebuild | 80 | 50.402 / 98.427 | 58.613 / 94.420 |
| Checkpoint | 80 | 11.159 / 21.483 | 30.613 / 56.309 |

| In-window resource | SQLite | Native |
| --- | ---: | ---: |
| Sampled median / peak RSS, MiB | 10.00 / 11.39 | 11.05 / 13.44 |
| Peak physical footprint, MiB | 8.45 | 12.58 |
| Whole-process peak RSS including setup and reopen, MiB | 12.59 | 15.17 |
| Mean process CPU cores over sampled interval | 0.0213 | 0.0212 |
| Data-file writes / WAL appends, MiB | 55.42 / 372.26 | 35.62 / 56.34 |
| Data and WAL bytes per serialized mutation argument byte | 46.85 | 10.07 |

Each window processed 9,572,070 serialized mutation argument bytes. SQLite logged 7,682 successful normal VFS sync calls. Native logged 7,200 commit barriers, 3.25% commit synchronization occupancy and 3.35% coordinator occupancy. Its shared WAL ended at 56.54 MiB, below one 64 MiB target segment. Native reported 41.57 MiB current reservations and a 53.19 MiB lifetime high-water mark against its 1 GiB capacity. Each of the 80 rebuilt indexes per backend retained 888,236 bytes. The small catalog and paced operations characterize foreground retrieval with concurrent maintenance at this specific load. The measurement covers one window per backend on a shared Apple M1 Pro, 16 GiB host, with a one-minute system load between 3.94 and 22.41. Dedicated-host performance, larger working sets and production admission need their respective qualification runs. SQLite remains the production backend. [Hardware observation](hardware.txt) · [Host samples and clock calibration](host-complete.jsonl) · [Storage promotion gates](../../../native/PRODUCTION_READINESS.md)

The SQLite process ran from 10:47:51.495 to 11:07:53.027 UTC on 2026-12-01. Native ran from 11:07:53.030 to 11:27:55.352 UTC, including setup, measurement and recovery. Both exited with status zero. The raw SHA-256 is `ecbd18c45591567a0bd3b0a2067c8f70f6d6dcf39fcaf2d346bb5e73975d2459`. The executable SHA-256 is `ed0887b556ee7ce9497831e6b60c19c5a4a8821baa388562e2b21dda9e35918a`, built from archive `d24ba21562119ce48170dc84c56fc7186102cd6f1e68f69e619fb072ecad6a21`. The sustained measurements apply to this snapshot. Subsequent retrieval planner, indexing and native adapter changes in the working tree require independent performance evidence. [Exit records](complete-driver.log) · [Pinned archive](../runtime/candidate/source.tar.gz)

## Workload and accounting

The indexed fixture has 64 synthetic products alongside the six Phase 9 products. Each new product has a 384-dimensional Float32 embedding, a unique identifier, product text, evidence and two relationships. A customer explicitly dislikes curved displays, and the highest cosine result in each of eight query groups has that feature. The exact and HNSW queries exclude that feature through metadata and request five of 56 eligible candidates with an eight-result rank window. The fenced context query applies the customer's actual graph correction, availability and compatibility before graph, BM25 and vector fusion. The fixture checks entity, embedding and evidence IDs on every returned result. Its generated labels and one-hot vectors permit precise quality checks on a small working set.

| Lane | Scheduled arrival | Work |
| --- | ---: | --- |
| Voice foreground | 500 ms | Durably commit a finalized turn, read the latest conversation context, perform a fenced graph/vector/text search and advance the turn epoch. |
| Search | 250 ms | Issue separate exact, HNSW and BM25 queries in that order. |
| Bulk writer | 500 ms | Atomically update a temporal preference edge, update a product embedding, insert or update a feed embedding and create a unique audit document. |
| Event replay | 250 ms | Consume the tenant's ordered event cursor and verify each four-record transaction chain. |
| Index and checkpoint | 15 s | Rebuild the bounded derived index and request a passive SQLite checkpoint or native shard checkpoint. |

Each lane tracks arrivals skipped when the preceding operation runs past a complete period. The counters also distinguish dispatched attempts, successful completions and admission refusals. Durable turn, bulk writer, event replay and rebuild latencies include the wait from their scheduled arrival. Component search, context, advance and checkpoint latencies start immediately before each measured operation. The JSONL stores each successful sample in nanoseconds and each refusal with a timestamp. After orderly close and reopen the fixture reconciles the event cursor and acknowledged counts, reads the last committed document, checks an exact query against its labeled result, rebuilds and verifies the index and executes an actual HNSW query.

Window file traffic counts SQLite VFS `xWrite` bytes by file class or native shared-WAL appends and shard data-file writes. The denominator sums serialized accepted bulk mutation arguments and foreground turn/advance arguments. It includes the application inputs measured by this fixture. Device-level amplification and full-payload production traffic require separate measurements. SQLite VFS records actual synchronization flags and elapsed time. Native statistics distinguish commit synchronization from total coordinator occupancy. Operating-system samples and `wait4` peak RSS cover the benchmark child, including runtime and harness. Window samples are aligned to its recorded start and end wall clock. CPU time uses the Mach tick conversion recorded with the experiment.

## Reproduction

Extract the exact runtime archive into an empty directory. Invoke the observer from the extracted source directory. Its child driver checks source hashes before and after building, copies the executable, verifies its digest and serializes the two cases. The observer accepts unused filenames, and host load is recorded every minute. The directory used for compilation may change binary fingerprints when reproducing locally.

```sh
repo="$PWD"
work="$(mktemp -d)"
mkdir "$work/source"
tar -xzf "$repo/docs/benchmarks/phase10-vector-fulltext/runtime/candidate/source.tar.gz" -C "$work/source"
cd "$work/source"
export CARGO_TARGET_DIR="$work/build"
python3 "$repo/docs/benchmarks/phase10-vector-fulltext/mixed/observe.py" "$work/raw.jsonl" "$work/host.jsonl" sqlite/search_mixed/64/1200 native/search_mixed/64/1200
python3 "$repo/docs/benchmarks/phase10-vector-fulltext/mixed/report.py" "$work/raw.jsonl" "$work/host.jsonl"
```

Two preliminary 16-second runs exercised recovery before the event validator was tightened. Two further 16-second runs verified all 160 events per backend, 32 four-record background transactions and 32 foreground turns with the stronger validator. [SQLite smoke](refined-smoke-sqlite.jsonl) · [Native smoke](refined-smoke-native.jsonl)

The original SQLite process lost its terminal session 565.38 seconds into the window. The host process table confirmed the driver and worker exited before either produced operation totals. Its 564 saved process samples are excluded from sustained results. The replacement uses the identical verified executable in a separate process session and starts from fresh databases. [Interrupted capture metadata](interrupted.json) · [Supervisor and same-digest check](detached-run.json)
