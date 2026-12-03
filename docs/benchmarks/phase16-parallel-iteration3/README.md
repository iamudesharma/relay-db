# Parallel development iteration 3

SQLite WAL/FULL remains the production default. Native, durable jobs, reactive
subscriptions and unqualified retrieval execution remain experimental or opt-in.
The source release and verification overlays identify the local Apple Silicon
candidate. The dedicated and publication gates retain their independent scope.

| Workstream | Delivered scope | Remaining qualification |
| --- | --- | --- |
| A · Stabilization | Correct Native catalog WAL inventory, propagate derived storage-full errors and verify tenant purge with an exhausted admission floor. | Actual multi-volume exhaustion, operator retention and sustained maintenance isolation. [Foundation tests](foundations/README.md) |
| B · Durable runtime | Bounded atomic enqueue, claim, renewal and completion batches in the existing job runtime. | Larger transaction batches, terminal retention and dedicated sustained worker interference. [Batch contract and evidence](../phase16-iteration3-jobs/README.md) |
| C · Reactive runtime | Authorized key and typed document snapshots with bounded ordered durable replay, cursor reconnect and client checkpoint acknowledgements. | Predicate-specific incremental deltas and production serving qualification. [Reactive contract](../../REACTIVE_SUBSCRIPTIONS.md) · [Transport evidence](../phase16-iteration3-reactive/README.md) |
| D · Intelligent context | Selectable graph, lexical, semantic and structured memory candidates composed through one authoritative memory snapshot. Graph, knowledge and voice evidence are revalidated across their separate boundaries. | Independent relevance, longer concurrent workload and workload-specific query mix. [Context evidence](../phase16-iteration3-context/README.md) |
| E · Query engine | Bounded scan of a competing declared index when the result proves a smaller complete interval. | Reliable collection statistics, composite coverage and grouping. [Execution evidence](foundations/README.md) |
| F · Vector execution | Format-compatible optional hardware-backed SHA-256 and IVF phase instrumentation. | Representative passage qualification, architecture-specific scoring comparisons and routing experiments. [Vector evidence](vector/README.md) |
| Independent capacity | Generator-only scheduling and matched local authenticated HTTP with a benchmark-only per-tenant policy. | Dedicated sustained capacity, equivalent PostgreSQL-backed application checks and original 36-stage raw capture access. [Capacity controls](capacity/README.md) |

The mixed correctness fixture overlaps durable batch enqueue, a document
transaction, a fenced voice turn, IVF publication and context retrieval after
capturing a reactive cursor. It verifies both committed jobs and exactly one
matching event on replay, plus the expected context. Scheduled expiry retains
its separate server test. [Mixed regression](verification/mixed-runtime-final.log)

All integrated suites passed after the chat example compatibility repair,
including 230 default tests, 420 all-feature tests, 129 Native-only tests and
23 standalone research tests. Both locked releases and the extracted
SQLite-free Native package passed their local audit and recovery checks.
[Integrated ledger](verification/README.md)

### Local results

The expanded context returned the same ordered facts, conflicts and evidence
as the comparison arms over 40 requests per engine and arm. Each returned 120
verified facts. Expanded composition retained five verified same-source aliases
per engine and used one HTTP request. SQLite p95 was 5.64 ms for expanded
composition, 4.56 ms for graph-only composition and 6.33 ms for two requests.
Native measured 4.98, 3.95 and 5.32 ms respectively. The larger candidate union
adds work over graph-only composition on this fixture. [Context controls and
resource measurements](../phase16-iteration3-context/README.md)

Reactive streaming reconciled 32 writes and 64 committed notifications on each
engine. Key and predicate dispatch-to-notification p95 were 5.76 and 5.42 ms
on SQLite and 11.08 and 10.82 ms on Native. Foreground GET p95 increased from
2.91 to 3.41 ms on SQLite and from 2.48 to 5.87 ms on Native during this small
mixed fixture. [Transport captures and limits](../phase16-iteration3-reactive/README.md)

The competing index reduced authoritative candidates from 1,024 to eight and
returned identical aggregates. Its extra eight postings avoided most document
hydration. SQLite p95 fell from 5.03 to 1.13 ms and Native p95 fell from 2.46 to
0.27 ms. [Competing-index experiment](foundations/README.md)

All 60 matched job arms completed 256 jobs each. With four transitions per
job and one Native worker on one shard, batching eight jobs moved throughput
from 48.59 to 343.46 jobs/s and reduced shared-WAL barriers from 1,024 to 128.
SQLite moved from 1,071.21 to 2,907.05 jobs/s on the corresponding fixture.
Native reached 781.45 jobs/s with batch size eight and four worker/shard
assignments. Eight and 16 offered workers encountered existing admission
refusals and lower Native throughput. The earlier sequential three-transition
workload remains a separate reference. [Batch matrix and durability counters](../phase16-iteration3-jobs/README.md)

At 64 IVF probes, the accelerated checksum path held 0.975 Recall@10 with 47.57
ms SQLite p95 and 45.73 ms Native p95 on one million true-width GloVe vectors.
SQLite's same-executable portable arm measured 146.18 ms p95. The candidate row
and byte counts stayed fixed. Representative passage qualification is still
open. [Vector controls](vector/README.md)

The 100,000-record E5 repeat reached 77.18 ms SQLite and 73.61 ms Native p95
at the original 250 ms budget. Offered-query recall was 0.9688 and 0.9896.
The SQLite arm had one deadline. Native peak process RSS increased to 71.34 MiB
in this sample, which includes ingestion. [Memory control and outliers](foundations/README.md#short-budget-persistent-memory-repeat)

At 4,800 offered HTTP requests/s, the original policy refused 32,000 of 96,000
requests per engine. The isolated higher policy removed those rate refusals.
SQLite completed 4,799.95/s in-window. Native completed 4,774.80/s and missed
latency, writer admission and scheduling objectives. SQLite missed the
zero-scheduling-miss requirement at 6,400/s for 20 seconds and at 4,800/s for
60 seconds. All dispatched requests succeeded in the 60-second repeat, which
recorded 563 pre-dispatch misses. Dedicated capacity qualification remains open.
[Capacity evidence](capacity/README.md)
