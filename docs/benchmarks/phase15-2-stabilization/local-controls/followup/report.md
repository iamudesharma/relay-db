# Native scheduling and admission follow-up

The original Native window still fails the zero-scheduling-miss gate. This analysis joins scheduled arrivals, HTTP requests, the operator admission counters, and host samples from the frozen pair. Both executable fingerprints matched the original ledger. No authorized dedicated host was identified in the configured environment, so the dedicated rerun remains externally blocked. [Derived evidence and input hashes](analysis.json) · [Host check](host-preflight.json) · [Executable fingerprints](../../candidate.sha256)

## Scheduling misses

All 16 missed sequence IDs are absent from the HTTP capture. The generator crossed its 66.67 ms lateness threshold before submitting the work. At most two of its 64 workflow slots were occupied at the missed arrivals.

| First scheduled arrival (s) | Missed slots | Gap between generator wakes (ms) | First wake lateness (ms) |
| ---: | ---: | ---: | ---: |
| 6.333 | 2 | 93.87 | 81.44 |
| 8.567 | 2 | 97.82 | 86.49 |
| 10.250 | 2 | 105.54 | 89.66 |
| 126.333 | 10 | 216.98 | 202.75 |

During the 8.567 and 10.250 s gaps, transport threads finished reading successful response bodies 65.37 and 94.10 ms before the awaiting client coroutines resumed. In the largest gap, another request waited 206.66 ms to enter its HTTP worker. The surrounding 1.001 s host sample interval recorded about 92 ms total CPU time in the driver process, and neither the host probes nor the maintenance workflows overlapped any of the four wake gaps. The first two observations distinguish a delayed client wake or handoff from a slow response on those specific requests. [Arrival trace](../1-candidate-native/operations.jsonl) · [HTTP trace](../1-candidate-native/http.jsonl) · [Derived gap rows](analysis.json)

The Native arm peaked at 15.22 one-minute host load and recorded a host-wide increase of 188,072 swap-outs between its first and last periodic VM samples. The samples surrounding the largest gap span about 30 seconds and include 134,484 of those swap-outs. SQLite peaked at 6.51 and its sampled swap-out delta was zero. The timing resolution links the Native run to host pressure and leaves the cause of each pause unresolved. Earlier shared-host SQLite captures also recorded generator misses. This one serial pair cannot establish a Native performance regression. [Host evidence](analysis.json) · [Earlier 20-minute SQLite evidence](../../../phase15-1-stabilization/diagnostic/historical-gaps.json)

## Admission refusals

All 13 HTTP 503s match distinct submitted workflows. The recorded operator deltas and the authenticated request paths reconcile to six retrieval, four memory and three context refusals. Memory, retrieval and graph use two shared foreground permits. Context assembly also has two separate permits. The refused memory correction lane failed during its preliminary read-only inspection. [Shared permit mapping](../../../../../crates/relay-core/src/database.rs:424) · [Context permit](../../../../../crates/relay-core/src/graphrag/context.rs:94)

| Permit | Refused workflow IDs | Evidence |
| --- | --- | --- |
| Retrieval | 1982, 2852, 2855, 2858, 2860, 2863 | Three direct ANN queries and three GraphRAG requests. The graph-only request reaches retrieval through the watermark lookup. The two lexical cases can reach the same permit through either the watermark or lexical search. |
| Memory | 1586, 2856, 2859, 2862 | Three recalls and one preliminary inspection. |
| Context | 2857, 8774, 8777 | Each HTTP response reported `context_slots`. |

Nine of the refusals were scheduled across 183.33 ms and reached the HTTP handler within 13.58 ms around 27.74 s. Their estimated socket-send-to-handler intervals were 28.30–152.12 ms. The surrounding one-second host samples showed 436 additional server page-ins. The other four refusals were spread across three episodes. The two near 126.32 s reached the handler before the ten missed arrivals. Both measured windows recorded zero catalog calls and zero reader-queue refusals. The largest writer queue and service times occurred near 39 s, separate from the missed-arrival and main refusal bursts. [Per-refusal capture](analysis.json) · [Watermark lookup](../../../../../crates/relay-core/src/graphrag/ingest.rs:385) · [Original matched report](../report.md)

HTTP timing records arrival at the application handler. The socket-send-to-handler estimate uses the client's paired wall and monotonic timestamps. The capture leaves socket, runtime scheduling, paging and client wake contributions unresolved. Spawned retrieval and graph work also lacks the outer HTTP task's per-reader timing scope. The recorded permit outcome and aggregate counters establish the admission classification. Individual permit hold intervals remain unmeasured. [Retrieval worker dispatch](../../../../../crates/relay-core/src/retrieval_tenant.rs:65) · [Graph worker dispatch](../../../../../crates/relay-core/src/graph_tenant.rs:100)

## Reproduction

From the repository root, generate the derived JSON on the original captured pair.

```sh
python3 scripts/phase15_2/analyze_contention.py \
  docs/benchmarks/phase15-2-stabilization/local-controls
```
