# Matched graph, document and replay controls

The semantic fixture adds live index queries and event consumption to the four-shard authenticated embedded workload. The Phase 8.5 qualification executable and its captures are separate. SQLite production, SQLite device barrier and compact native execute identical application code, generation seed and logical transaction semantics. Each process provisions a fresh store. The reader and writer each authenticate using an independently issued, collection-restricted credential for the selected scope.

## Reproduce

From the checkout root, run the following command with a new output directory.

```sh
python3 docs/benchmarks/phase8-6-native/semantic_controls.py \
  docs/benchmarks/phase8-6-native/semantic-sustained \
  --seconds 1200 --rate 1300 --seed 7204 --repeats 1
```

The driver archives source and lockfiles, builds the archived source in a temporary directory with one compiler job, and uses a private copy of the release executable across all three profiles. It checks both the supplied file hash and the fingerprint reported by the child. Additional repeats reverse the profile order on every even trial. Raw files use exclusive creation. A short debugging run can pass `--debug --seconds 2 --rate 100`.

The standalone release entry point is also available directly.

```sh
cargo build --locked --offline --release --jobs 1 \
  --manifest-path experiments/native-storage/Cargo.toml \
  --example phase9_semantic_runtime
experiments/native-storage/target/release/examples/phase9_semantic_runtime native-compact 1200 1300 7204
```

The remaining profile arguments are `sqlite-production` and `sqlite-device`. The driver preserves the executable SHA-256, source archive, per-file hashes, UTC, compiler, host and arguments. SQLite device barrier requests the application's stronger SQLite barrier setting. The SQLite instrumentation delegates to the actual open-file VFS and records completed xSync calls, flags, time, errors and successful xWrite bytes by file class. The native raw counters distinguish shared-WAL commit barriers, segment persistence, data-file writes, manifest persistence and directory synchronization. Physical power-loss guarantees require hardware validation.

For the corrected reader, extract the pin into a clean workspace and build the three profiles once in a fresh Cargo target. The archive uses normalized modification times. Existing Cargo caches containing a different local source tree can reuse stale outputs.

```sh
repo="$PWD"
work="$(mktemp -d)"
tar -xzf "$repo/docs/benchmarks/phase9-graph/qualified-source-v2.tar.gz" -C "$work"
cd "$work"
CARGO_TARGET_DIR="$work/cargo-build" \
  python3 docs/benchmarks/phase8-6-native/semantic_controls.py \
  "$work/semantic-sustained-v2" --seconds 1200 --rate 1300 --seed 7204 --repeats 1
python3 "$repo/docs/benchmarks/phase8-6-native/semantic_report.py" \
  "$work/semantic-sustained-v2" > "$work/semantic-sustained-v2/reconciled.jsonl"
```

## Workload and correctness

| Setting | Value |
| --- | --- |
| Scheduler | Existing open-loop generator, uniform selection, seed 7204 |
| Routing | Four physical shards, eight logical scopes per shard, four tenants per shard |
| Admission | Per-shard read queue 64, write queue 32, one foreground reader and four write submitters, bounded runtime search and graph execution |
| Write | One idempotent transaction containing 30 document upserts, one indexed product upsert and one directed relationship upsert |
| Retry | Replay the identical committed request for every sixteenth write position |
| Read | Deterministically select a point read, an outgoing adjacency lookup, a scalar property lookup or an event replay page |
| Outbox | 96 events per replay page, 32 events per committed logical transaction |
| Native | Global compact WAL, bounded preparation, fixed 1 ms group delay, packed events, 64 MiB segments, 48 MiB checkpoint, coalesced dirty pages, 1,024 clean and 1,024 dirty pages per shard |
| Store footprint | 32 seeded customer/product pairs per scope, bounded document IDs, growing durable idempotency keys and bounded graph history |

The node update changes a scalar index, and the relationship can move to another product. Each event group carries the write epoch in its document topics. The reader checks group size, transaction ID, event order, record kinds, operation and scope. A bounded reference model per scope reconstructs each item's latest committed epoch in event order. After the timed work and drain, the process closes the database, opens it again, resumes the cursors, checks the count against all acknowledged transactions and compares every scoped document, indexed product, outgoing edge and recorded evidence with the reconstructed state. Recovery checks run after the measurement window.

## Reading results

`summary.jsonl` separates the complete capture and replay checks from each lane's offered, successful, refused, expired, errored and drained counts. The raw `phase9_semantic_window` record includes the scheduled-arrival latency distributions, service and queue latency, exact count of writes at or above 50 ms, one-second backlog, forward progress, fairness and storage counters. Read-operation service percentiles include authentication. End-to-end percentiles also include the load-generator and queue wait.

The generator expires arrivals that miss the measurement window. Accepted operations drain to a definitive response. Graph queries have a 250 ms execution deadline. The 50 ms write objective is evaluated on scheduled-arrival completions. When evaluating the sustained target, compare the successful fraction below 50 ms, read p99, accepted work, in-window throughput and backlog together. A fixed offered rate does not measure maximum sustainable throughput.

The driver records RSS and available platform process counters every two seconds. On macOS it also records physical footprint. The native diagnostics include reservations, allocator data when available, retained WAL, checkpoints and coordinator counters. The raw workload's observation origin and queue-window offset align these samples with timed work. Five-second observations appear in stderr as `phase83_sample` JSON records. Native `.coordinator.jsonl` files report successive observed sync and serialized occupancy intervals. SQLite pager caches and native global reservations have different accounting mechanisms. Compare the process-level observations.

## Functional screening

The initial three-profile debug screen exercised every read family, idempotent retries, event replay and recovered-state reconciliation. All three completed 160 reads and 40 logical writes. Each consumed 544 events during the window and reconciled the remaining 736 after reopening. Three retries per profile produced the original receipts. SQLite production and device each reported 44 xSync calls in the measured service interval. Native reported 40 commit barriers. The offered load was 100 requests/s for two seconds on a host also running the frozen qualification series. [Raw functional controls](operations/semantic-matched-smoke/summary.jsonl) · [Build and source fingerprints](operations/semantic-matched-smoke/environment.json)

The final three-profile source and binary smoke repeated all 200 requests per backend and reconciled every scope on reopen. The final capture includes independently decodable native interval counters and the original SQLite VFS synchronization flags. These debug service observations are for functional validation. The release driver requires matching configuration, executable and reconciled lane counts for `verified_capture`. Its separate `acceptance_and_latency_pass` requires every offered request to succeed, read p99 below 3 ms, write p99 below 50 ms and at least 99% of writes below 50 ms. Throughput, backlog and long-duration memory require separate review. [Final smoke](operations/semantic-final-smoke/summary.jsonl) · [Build environment](operations/semantic-final-smoke/environment.json)

Earlier build attempts and the first single-profile development screen are retained under `operations/`. Sustained controls use release binaries and separate output directories.

## Original sustained controls

All three release profiles completed their 1,200-second windows at 1,300 offered requests/s, seed 7204 and four shards. Each offered 1,248,000 reads and 312,000 logical writes. Every outgoing graph query had the same 128 KiB memory limit. Event counts matched the successful writes in all 32 scopes for every profile. All three failed the subsequent recovered-state comparisons when the graph query returned `Overloaded`. The driver recorded each failure and completed the other arms. [Raw and reconciled measurements](semantic-sustained/reconciled.jsonl) · [Source and executable fingerprints](semantic-sustained/environment.json) · [Run log](semantic-series-console.log)

| Profile | Successful reads | Successful writes | Read/write enqueue refusals | Read worker errors | In-window mutations/s | Successful read/write p99 (ms) | Successful writes below 50 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite production | 946,253 | 311,998 | 190 / 2 | 301,557 | 8,319.95 | 7.86 / 46.14 | 99.064% |
| Native compact | 947,420 | 311,993 | 0 / 7 | 300,580 | 8,319.73 | 3.67 / 75.50 | 98.197% |
| SQLite device barrier | 945,333 | 311,372 | 19 / 628 | 302,648 | 8,303.15 | 7.34 / 436.21 | 85.268% |

The read worker errors were runtime overloads. Each profile completed only 12,095–12,244 outgoing reads. Across profiles there were zero generator expiries and zero write-worker errors. Native completed three writes during drain, SQLite device completed four and SQLite production completed the complete accepted write lane within its window. Native had 52 outstanding writes at its highest sampled second end. SQLite production reached 87 and SQLite device reached 141. Latencies in the table include queueing and final drain for successful requests. [SQLite production](semantic-sustained/trial-1-sqlite-production.jsonl) · [Native](semantic-sustained/trial-1-native-compact.jsonl) · [SQLite device](semantic-sustained/trial-1-sqlite-device.jsonl)

| Profile | Live replay events | Further events after reopen | Successful idempotent retries | Five-minute median RSS (MiB) | Sampled timed RSS / physical footprint peaks (MiB) |
| --- | ---: | ---: | ---: | --- | ---: |
| SQLite production | 9,983,040 | 896 | 19,499 | 15.4, 15.4, 15.5, 15.7 | 17.80 / 16.08 |
| Native compact | 9,982,688 | 1,088 | 19,500 | 45.9, 48.6, 50.7, 49.2 | 69.72 / 89.03 |
| SQLite device barrier | 9,962,688 | 1,216 | 19,453 | 17.2, 16.9, 16.8, 16.9 | 18.08 / 16.78 |

Native recorded 223,471 commit barriers for 311,993 transactions, or 1.40 per barrier. Successful synchronization occupied 86.77% of the measured interval and serialized coordinator work occupied 88.86%. The highest observed rolling serialized occupancy was 95.49%. Native wrote 15,382.6 MiB to data files and appended 8,509.9 MiB to physical WAL. Retained WAL peaked at 127.96 MiB and ended at 66.36 MiB. Native live allocator bytes peaked at 36.53 MiB and allocator-reserved capacity at 208.00 MiB. Its sampled global engine reservations peaked at 55.07 MiB, with a lifetime reservation high-water mark of 58.60 MiB. Each value uses its own accounting source. [Native intervals](semantic-sustained/trial-1-native-compact.coordinator.jsonl) · [Process samples](semantic-sustained/trial-1-native-compact.memory.jsonl)

SQLite production recorded 344,062 normal VFS synchronization calls, with 21,685.83 MiB of database and 46,856.01 MiB of WAL writes. SQLite device recorded 270,368 full synchronization calls, with 21,181.22 MiB of database and 43,885.53 MiB of WAL writes. Neither VFS reported a synchronization error. The same release executable, `78045b2291233e46ebf0bd5158fac699388cfaa0de106d1415f4a83500a3b533`, ran all three profiles. These outcomes do not establish a native production promotion advantage.

## Full-history memory reproduction

An isolated one-hop probe repeated the semantic query with one authenticated worker, a 250 ms deadline and two memory budgets on identical data. A fresh result encoded to 470 bytes and succeeded with both 128 KiB and the API default of 2 MiB. After twenty edge and node revisions, both SQLite and native returned overload at 128 KiB and the correct 472-byte result at 2 MiB. Both outcomes repeated after reopen. Each call finished within 3 ms. The probe also checked an evicted time frontier, a retained historical path and rejection of a 4 KiB request. [Original probe](semantic-history-budget/baseline.log)

The original current-read path decoded the metadata for every retained revision using a budget estimate for general JSON maps. A current point or traversal read uses the recording timestamps. It can validate the stored revision rows while releasing each row before decoding the next. Historical reads still require their retained intervals. The first candidate invocation reused the original executable from a shared Cargo target without recompiling the candidate source. The isolated candidate build uses a fresh target directory. [Shared-target evidence](semantic-history-budget/candidate.log) · [Original executable fingerprint](semantic-history-budget/baseline-binary.json)

The isolated candidate passed all twelve combinations of backend, budget and database state. After the retained history filled, SQLite took 0.480 ms at 128 KiB and native took 0.404 ms. After reopen these calls took 2.556 and 1.020 ms. Each pair of budgets returned the same result, including recording timestamps. The 4 KiB limit still rejected the full-history query, the expired history still required resynchronization and a retained historical path remained readable. These are single-worker functional observations. [Candidate results](semantic-history-budget/candidate-isolated.log) · [Candidate test executable](semantic-history-budget/candidate-binary.json)

The corrected reader streams the stored history through its existing typed schema, discards each validated row on current reads and bounds the number of history rows. The changes preserve the serialized metadata and historical reader. Malformed required fields, corrupt row types and excess retained rows fail decoding. The dedicated target passed the metadata corruption test, eleven graph query tests, six graph storage tests and strict all-targets RelayDB core Clippy with the experimental module enabled. [Corruption checks](semantic-history-budget/metadata-corruption.log) · [Graph regressions](semantic-history-budget/graph-regressions.log) · [Clippy](semantic-history-budget/clippy.log) · [Qualified source changes](../phase9-graph/qualified-source-v2-diff.json)

## Corrected reader sustained controls

All three corrected profiles verified the recovered graph and document state against the replayed event stream in all 32 scopes. Each profile used the original 128 KiB graph limit, offered 1,248,000 reads and 312,000 logical writes, and ran for 1,200 seconds. Native completed 8,319.89 in-window mutations/s. Read p99 of 3.28 ms, write p99 of 58.72 ms and 2,125 failed graph reads missed the targets. SQLite production had the lowest write p99 at 29.36 ms. Every profile missed the complete admission and latency gate. [Raw summaries](semantic-sustained-v2/summary.jsonl) · [Independent reconciliation](semantic-sustained-v2/reconciled.jsonl)

| Profile | Successful reads | Successful writes | Read/write queue refusals | Read worker errors | In-window mutations/s | Successful read/write p99 (ms) | Successful writes below 50 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite production | 1,244,066 | 311,950 | 21 / 50 | 3,913 | 8,318.67 | 3.54 / 29.36 | 99.293% |
| Native compact | 1,245,875 | 311,999 | 0 / 1 | 2,125 | 8,319.89 | 3.28 / 58.72 | 98.820% |
| SQLite device barrier | 1,240,125 | 311,109 | 182 / 891 | 7,693 | 8,295.95 | 7.86 / 385.88 | 85.324% |

There were zero scheduler expiries and zero write-worker errors. SQLite production completed every successful write inside the window. Native completed three writes during drain and SQLite device completed eleven. Native write queue p99 was 6.82 ms and write service p99 was 44.04 ms. Its median end-of-second outstanding count was zero reads and two writes. Its largest sampled counts were 52 reads and 86 writes. The final second ended with zero reads and three writes outstanding. [Native raw window](semantic-sustained-v2/trial-1-native-compact.jsonl) · [SQLite production raw window](semantic-sustained-v2/trial-1-sqlite-production.jsonl) · [SQLite device raw window](semantic-sustained-v2/trial-1-sqlite-device.jsonl)

The seeded generator deterministically assigns every read to a family. The reconciler derives each family's offered count, checks it against successful operations and assigns the recorded enqueue refusals by arrival key. This accounts for every terminal outcome in both series. The original native run recorded 299,298 outgoing and 1,282 property read-worker overloads, followed by an overload in every post-reopen state check. With the corrected reader it recorded 1,056 outgoing and 1,069 property read-worker overloads. All 312,169 native document reads and 311,595 native replay reads succeeded. SQLite production reported 1,983 outgoing and 1,930 property read-worker overloads. The device-barrier control reported 3,887 outgoing and 3,806 property read-worker overloads. Neither SQLite profile recorded a document or replay worker error. [Original family counts](semantic-sustained/read-family-outcomes.jsonl) · [Corrected family counts](semantic-sustained-v2/reconciled.jsonl)

The corrected native capture retains the earliest 256 failed read samples per shard. Median dequeue-to-error time was 10.3 µs for outgoing and 9.9 µs for property queries. The longest of the 1,024 sampled failures completed in 3.79 ms, well inside the 250 ms plan deadline. The graph executor tries to acquire one of two shared search permits before submitting a plan. Both permit contention and other runtime budget failures surface as `Overloaded`. The capture identifies the failing query families and request stages. It lacks an internal rejection-site counter that could identify the precise permit or resource for each error. [Graph execution admission](../../../crates/relay-core/src/graph_tenant.rs) · [Failure sampling and counters](semantic-sustained-v2/trial-1-native-compact.jsonl)

| Profile | Replayed during window | Replayed after reopen | Verified idempotent retries | Five-minute median RSS (MiB) | Peak sampled workload RSS / physical footprint (MiB) |
| --- | ---: | ---: | ---: | --- | ---: |
| SQLite production | 9,981,504 | 896 | 19,498 | 15.69, 15.49, 15.61, 15.41 | 17.58 / 16.17 |
| Native compact | 9,982,912 | 1,056 | 19,500 | 45.67, 45.95, 47.93, 49.06 | 70.66 / 66.69 |
| SQLite device barrier | 9,954,048 | 1,440 | 19,449 | 16.80, 17.12, 16.23, 16.36 | 18.22 / 17.25 |

Native retained WAL peaked at 127.68 MiB and ended at 127.23 MiB. Of 241 runtime samples, all 241 returned counters. Sampled native reservations peaked at 52.24 MiB and ended at 38.68 MiB. Their lifetime high-water mark was 57.10 MiB. Allocator live bytes peaked and ended at 36.52 MiB. Allocator-reserved capacity reached 156.00 MiB. This single mixed window shows bounded retained WAL and a 3.39 MiB rise in five-minute median RSS from first quarter to last. The higher peak and the intentionally growing durable receipts limit comparisons with the generic two-hour memory fixture. [Process memory samples](semantic-sustained-v2/trial-1-native-compact.memory.jsonl) · [Native sampler output](semantic-sustained-v2/trial-1-native-compact.stderr)

Native completed 311,999 transactions in 226,261 commit barriers, or 1.38 transactions per barrier. Synchronization occupied 86.12% of the interval and serialized coordinator work occupied 88.25%. The highest observed five-second serialized occupancy was 95.47%. It issued 226,394 segment synchronizations, 132 manifest synchronizations and 396 directory synchronizations. It wrote 15,382.18 MiB to data files and 8,506.95 MiB to the physical WAL. SQLite production recorded 344,486 normal VFS xSync calls and wrote 21,681.53 MiB to database files and 46,862.47 MiB to WAL. SQLite device recorded 270,670 full xSync calls and wrote 21,080.52 MiB to database files and 43,723.66 MiB to WAL. Both SQLite profiles recorded zero xSync errors. Hardware power-loss equivalence and a repeatable promotion advantage remain unverified. SQLite remains the production default. [Coordinator time series](semantic-sustained-v2/trial-1-native-compact.coordinator.jsonl) · [Backend I/O counters](semantic-sustained-v2/reconciled.jsonl)

The fresh release build used 90 inputs matched by SHA-256 to the 196-file qualification manifest. All three profiles ran the same private executable, `2fc981c4af4997a420a145b5117ebc2ed565149b15d4fa157292435bdfd9c849`. The run started after the corrected graph-enabled generic CRUD process exited. All three child processes exited successfully. The driver exit code records capture and recovery integrity. Each performance gate is reported independently. [Environment and input digests](semantic-sustained-v2/environment.json) · [Serial execution log](semantic-v2-series-console.log) · [Completed qualification marker](semantic-v2-slot-finished.json)
