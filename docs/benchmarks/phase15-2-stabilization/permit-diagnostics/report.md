# Phase 15.2 permit diagnostics

The earlier Native qualification window retains its failed result. It recorded 16 missed arrivals before HTTP dispatch and, separately, 13 permit refusals. Nine of the refused requests reached the server within 13.58 ms despite spanning 183.33 ms of the original schedule. The earlier captures contain no permit identities, so the operation holding each permit in those bursts cannot be reconstructed. [Original matched window](../local-controls/report.md) · [Scheduling follow-up](../local-controls/followup/report.md)

## Instrumentation

`RELAYDB_PERMIT_TRACE=1` enables the diagnostic at server startup. An authenticated `/v1/command` request opts in with `X-RelayDB-Permit-Trace: 1`. Use this setting on a private diagnostic listener because aggregate pool occupancy spans tenants. The header exposes fixed operation labels and counts. It excludes credentials, tenant and record identifiers, and query contents. The request-scoped trace holds up to 48 transitions and 72 worker milestones. Overflow and acquisitions still live when the response is sent are explicit. [HTTP implementation](../../../../crates/relay-server/src/lib.rs) · [Trace format and pool semantics](../../../../crates/relay-core/src/permit_timing.rs)

Acquisition, rejection and release are ordered per physical semaphore. A release carries its acquisition's permit ID. Availability is sampled at the transition. Work outside the traced cohort can still occupy permits and will be anonymous. The analyzer identifies holders using complete acquire and release pairs at each rejection's position in that pool's trace. A per-request monotonic clock measures elapsed durations. Cross-request comparisons of holder age and stage use Unix anchors and are approximate. [Analyzer](../../../../scripts/phase15_2/analyze_permit_trace.py)

The stages distinguish time from Tokio submission to first poll, reader submission to start, and reader closure execution. The last interval is service wall time and can include OS preemption and I/O. A closure-owned permit can release just before the worker records its end. Context holds cover the whole context assembly and may overlap foreground child work. Stage times from different permits must not be added as request wall time. Graph and retrieval pass both the existing request timing and the new permit trace into their spawned tasks. [Reader timing](../../../../crates/relay-core/src/worker.rs) · [Graph and retrieval propagation regression](../../../../crates/relay-core/src/graph_tenant.rs)

The diagnostic uses the existing semaphores and acquisition rules. The historical mixed-workload driver and its absolute 60-workflow/s schedule, 66.666667 ms lateness threshold, fixture, bounded admission and recovery acceptance remain in force. Its opt-in adapter adds the trace header to the existing HTTP capture. The paired control is a separate read-only fixture for admission behavior, with an independently paced arm and a synchronized release arm. [Original driver](../../../../scripts/phase15_1/measure.py) · [Arrival contract](../../../../scripts/phase15_1/arrivals.py) · [Mixed trace adapter](../../../../scripts/phase15_2/measure_permit_mixed.py) · [Paired control](../../../../scripts/phase15_2/measure_permit_burst.py)

## Paired paced and burst control

Each backend served four context-only and four mixed-read wave pairs on warm, reused loopback connections. Every pair sent the same 16 authenticated operations and alternated paced-first and burst-first order. The paced wave scheduled requests 16.67 ms apart. The burst gate released all 16 after they were ready to send. The handler saw paced waves span 247–252 ms and burst waves span 0.74–3.44 ms. There were zero compiler processes and no new host swap-outs across the two preflight samples. [Host samples](host-before-paired.json) · [Run order](paired-processes.log)

| Diagnostic outcome per backend | Native | SQLite WAL/FULL |
| --- | ---: | ---: |
| Paced successes / requests | 128 / 128 | 128 / 128 |
| Burst successes / requests | 53 / 128 | 45 / 128 |
| Burst context permit refusals | 63 | 72 |
| Burst foreground permit refusals | 12 | 11 |
| Reader queue or unclassified overloads | 0 | 0 |
| Refusals with both permit holders identified | 75 / 75 | 83 / 83 |

Both pools peaked at one traced holder when paced and reached their existing capacity of two during the burst. No traces were lost, missing or still in flight. Hybrid context accounted for 108 of 126 context-holder observations on Native and 126 of 144 on SQLite. A request can be the holder for multiple simultaneous refusals, so these are observations across refusals. Lexical and graph context accounted for the other observations. Foreground holders included graph neighbor reads, HNSW, memory recall, retrieval status and lexical search. Native also recorded hybrid retrieval as a foreground holder. At 15 of 24 Native and 12 of 22 SQLite foreground-holder observations the latest cross-request stage was `WorkerStart`. At five Native and seven SQLite observations it was `WorkerSubmit`. The raw summaries preserve the request and permit IDs for each pairing. [Native summary](paired-native/summary.json) · [Native raw trace](paired-native/requests.jsonl) · [SQLite summary](paired-sqlite/summary.json) · [SQLite raw trace](paired-sqlite/requests.jsonl)

| Burst p95 wall time (ms) | Native | SQLite WAL/FULL |
| --- | ---: | ---: |
| Hybrid context permit hold | 1.730 | 2.583 |
| Graph neighbor permit hold | 0.100 | 0.218 |
| Graph neighbor Tokio scheduling delay | 0.005 | 0.005 |
| Graph neighbor reader queue delay | 0.026 | 0.057 |
| Graph neighbor reader closure service | 0.070 | 0.162 |
| HNSW permit hold | 0.276 | 0.243 |
| HNSW Tokio scheduling delay | 0.027 | 0.017 |
| HNSW reader queue delay | 0.029 | 0.043 |
| HNSW reader closure service | 0.229 | 0.199 |

These hold estimates use 32 Native and 20 SQLite hybrid context samples, 139 and 92 graph neighbor samples, and nine HNSW samples per backend. They describe successfully acquired permits. Handler arrival span differed between backends, so refusal counts do not establish a backend advantage. The controlled burst reproduced admission refusals on both backends with all client requests dispatched and no reader queue rejection. The shorter sampled scheduling and reader queue times do not establish a worker scheduling bottleneck in this fixture. [Native timing](paired-native/summary.json) · [SQLite timing](paired-sqlite/summary.json)

In the first mixed burst, Native rejected memory recall at foreground transition 1299 while two hybrid searches from context calls held permits 1297 and 1298. Both had reached `WorkerStart`. Around the same point in the SQLite fixture, a memory recall rejected at transition 1221 while HNSW held permits 1219 and 1220. One HNSW worker had started and the other was awaiting its worker. These events show which operations shared the foreground pool at the refusal. [Native burst holders](paired-native/summary.json) · [SQLite burst holders](paired-sqlite/summary.json)

## Original mixed workload diagnostic repeat

The host had zero active compiler processes and no new swap-outs in preflight. One-minute load dropped from 4.89 to 4.50 on ten logical CPUs. During the measured windows, sampled one-minute load peaked at 3.83 for Native and 3.32 for SQLite. Periodic samples showed zero compilers and no additional swap-outs in either window. The two traced runs used the original 60-workflow/s schedule, 20-second warmup, 180 measured seconds, four shards and tenants, 16 reused connections and 64 maximum outstanding workflows. Native ran first to reverse the archived match. The original workload reconciler passed both runs under its bounded-refusal profile. Each runtime verified 1,200 acknowledged documents and 2,376 retained events after reopening. [Host preflight](host-before-mixed.json) · [Process ledger](mixed-processes.log) · [Native reconciliation](mixed-native/summary.json) · [SQLite reconciliation](mixed-sqlite/summary.json)

| Measured window | Native | SQLite WAL/FULL |
| --- | ---: | ---: |
| Offered workflows | 10,800 | 10,800 |
| In-window completions | 10,799 | 10,799 |
| Scheduling misses / drain completions | 0 / 0 | 0 / 0 |
| Admission / reader queue refusals | 0 / 0 | 1 / 0 |
| `RESYNC_REQUIRED` outcomes | 1 | 0 |
| Context p95 / p99 (ms) | 7.32 / 8.48 | 8.84 / 11.84 |
| Generator lateness p99 / max (ms) | 3.65 / 18.57 | 3.30 / 52.94 |
| Sampled peak server RSS (MiB) | 31.34 | 26.78 |

The SQLite refusal was a graph-neighbor read inside context workflow 3877. A memory recall and hybrid search held both foreground permits, and each was between reader submission and reader start at the approximate refusal timestamp. Their requests spanned 33.33 ms on the original schedule and 8.71 ms at the handler. The holders' reader waits were 1.83 and 2.17 ms. Their closure service times were 0.17 and 4.12 ms, and their full permit holds were 6.69 and 6.30 ms, respectively. There was no reader queue rejection. [Exact holder attribution](mixed-sqlite/permits.json) · [SQLite raw arrivals](mixed-sqlite/operations.jsonl) · [SQLite raw HTTP](mixed-sqlite/http.jsonl)

Native's one unsuccessful workflow was a hybrid context read near a maintenance publish for the same tenant. Its trace shows completed foreground and context acquisitions with zero permit rejections. The context path checks its source watermark again before returning and uses `RESYNC_REQUIRED` when it changed. The timing is consistent with that guard firing, but the trace contains neither watermark value. The recovery checks independently verified retained replay and acknowledged documents. [Native permit attribution](mixed-native/permits.json) · [Native raw arrivals](mixed-native/operations.jsonl) · [Native raw HTTP](mixed-native/http.jsonl) · [Context watermark check](../../../../crates/relay-core/src/graphrag/context.rs#L398)

All 13,477 measured HTTP requests per backend carried a complete permit trace. The original Native scheduling misses did not recur. The burst and the one paced SQLite refusal demonstrate that compressed arrival can exhaust the existing pools while reader work is queued or running. The controls did not establish the cause of the historical client pauses or a repeatable scheduling defect in the admission policy. Permit counts, queue sizes and budgets retain their existing values. The archived Native failure remains recorded, and dedicated 20-minute, two-hour and strict Native qualification remain externally blocked. SQLite WAL/FULL remains the production default. Native remains experimental. [Historical failure](../local-controls/followup/report.md) · [Production requirements](../../../PRODUCTION_READINESS.md) · [Native requirements](../../../native/PRODUCTION_READINESS.md)

## Verification

The core regression verified that the existing per-request reader timing and the new permit span both reach spawned graph and retrieval work. The authenticated server regression checked the startup and per-request gates, unchanged response bodies and suppression of the trace on unauthorized and forbidden responses. The Python analyzer tests checked same-pool holder attribution, right-censored traces and separate worker-queue refusal reporting. Formatting, strict Clippy for both feature sets, 200 default workspace tests, 367 all-feature workspace tests, 56 Native-only core tests, 23 standalone storage research tests and both locked release builds passed. [Core and server test ledger](workspace-final/summary.jsonl) · [Native-only core tests](native-core-tests-context-final.log) · [Standalone tests](workspace/research-tests.log) · [Analyzer regression cases](../../../../scripts/phase15_2/test_analyze_permit_trace.py)

Early all-feature checks exposed two debug stack overflows. The final code avoids copying the worker future into separate timing branches and uses one boxed assembly state for fenced and direct context calls. Both targeted reruns passed before the two benchmark binaries were frozen. [Initial failures](workspace/tests-all-features.log) · [Delegated context failure](workspace-repeat/tests-all-features.log) · [CLI rerun](http-stack-repeat-2.log) · [Agent API rerun](agent-context-repeat.log)

## Reproduction

Build both locked releases before starting the workloads. Keep the previous qualification executables and use new targets. These runs use private loopback and fresh disposable roots. Run the two backends serially.

```sh
cargo build --locked --offline --release --jobs 2 -p relay-cli \
  --target-dir target/phase15-2-permit-dual --features graph,native-shared-wal,studio
cargo build --locked --offline --release --jobs 2 -p relay-cli \
  --target-dir target/phase15-2-permit-native --no-default-features \
  --features graph,native-shared-wal,studio
shasum -a 256 -c docs/benchmarks/phase15-2-stabilization/permit-diagnostics/candidates.sha256

sdks/python/.venv/bin/python scripts/phase15_2/measure_permit_burst.py new-native-burst \
  --binary target/phase15-2-permit-native/release/relaydb --backend native --width 16 --repeats 4
sdks/python/.venv/bin/python scripts/phase15_2/measure_permit_burst.py new-sqlite-burst \
  --binary target/phase15-2-permit-dual/release/relaydb --backend sqlite --width 16 --repeats 4

RELAYDB_PERMIT_TRACE=1 sdks/python/.venv/bin/python scripts/phase15_2/measure_permit_mixed.py new-native-mixed \
  --binary target/phase15-2-permit-native/release/relaydb --backend native --seconds 180 --warmup 20 --host-class shared
sdks/python/.venv/bin/python scripts/phase15_1/summarize.py new-native-mixed
sdks/python/.venv/bin/python scripts/phase15_2/analyze_permit_trace.py new-native-mixed/http.jsonl \
  --mixed-operations new-native-mixed/operations.jsonl --output new-native-mixed/permits.json
```

Repeat the mixed commands with `--backend sqlite`, the dual release and a new output directory. Use a different output directory for each attempt. Preserve the capture even when the original workload's acceptance checks fail. The evidence includes the [source bundle](source/source.tar.gz), [per-file digests](source/source.json), [new executable and original driver hashes](candidates.sha256) and [checks of the preserved executable hashes](prior-fingerprints.log). The [source comparison](storage-source-integrity.json) confirmed 41 kernel, catalog and lockfile paths match the archived Phase 15.2 candidate. The [Native link check](native-link-check.log) retained the no-SQLite build boundary.
