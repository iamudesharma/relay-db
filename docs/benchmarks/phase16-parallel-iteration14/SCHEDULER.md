# Wall-clock writer progress

Writer metrics record actual wait from enqueue to selection, per lane and
across worker reopen. The writer lifecycle test verifies that lane counts
partition the selected requests. Wait can include the service time of
already selected work. After selection, atomic transactions and barriers
run to completion. The scheduling request-count argument needs a bound on
that service time before it yields a wall-clock upper bound.
[Writer](../../../crates/relay-core/src/write_worker.rs) ·
[Histograms](../../../crates/relay-core/src/metrics.rs)

The default workspace run also exercised expired and cancelled realtime
selections, cancelling a queued scoped write, and WebSocket voice
interruption while a shard writer was locked.
[Deadline and cancellation regression results](release/tests-default.log)

## Four tenants, one shard

The authenticated 30-second controls offer 360 commands/s across four
tenants sharing one shard. The mix includes durable voice opens, realtime
and bulk 32-document writes, workflow submission and point reads. An
additional operation every 500 ms alternates verifying and rebuilding an
existing derived vector index. All arms used identical request weights and
ran sequentially. Native used compact global WAL. Offers, outcomes and
drain are recorded separately. End-to-end p99 uses in-window successes.

| Backend | Bounded policy | Voice p99 (ms) | Realtime p99 (ms) | Bulk p99 (ms) | Workflow enqueue p99 (ms) | Selected wait maxima, voice / realtime / bulk (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| SQLite | Off | 5.59 | 10.09 | 9.78 | 7.76 | 8.23 / 5.98 / 7.28 |
| SQLite | On | 6.22 | 9.50 | 9.37 | 7.26 | 26.63 / 29.34 / 25.04 |
| Native | Off | 349.53 | 513.79 | 134.67 | 141.81 | 95.77 / 1,773.46 / 1,822.91 |
| Native | On | 673.67 | 670.44 | 528.18 | 522.70 | 262.28 / 350.49 / 198.35 |

All four arms completed 30 index rebuilds and 30 verifies and shut down
cleanly. The 120-second voice TTL hit the existing active-session cap of
256 per tenant and partition. Each arm accepted exactly 1,024 opens. Native
also recorded overload in regular write and workflow lanes. Native policy
on had 113 generator queue drops across all operation types. These drops,
increased observed voice waits and the session cap limit policy inference.
The observed reduction in Native selected realtime and bulk wait maxima
coincides with increased successful-response tail latency. This screen
does not establish a wall-clock fairness bound or qualify policy promotion.
[Original fixture and raw results](writer-initial/) ·
[SQLite session admission](../../../crates/relay-core/src/voice.rs)

### Short session TTL repeat

Repeating the same mix with a declared three-second session TTL kept the
active population below the admission cap. Each arm verified expiry of
four known sessions through authenticated reads. All 240 derived requests
succeeded across these four arms.

| Backend | Bounded policy | Voice opens completed | Voice p99 (ms) | Realtime p99 (ms) | Bulk p99 (ms) | Workflow enqueue p99 (ms) | Selected wait maxima, voice / realtime / bulk (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite | Off | 3,600 / 3,600 | 5.63 | 9.37 | 9.19 | 6.81 | 6.56 / 5.53 / 6.42 |
| SQLite | On | 3,600 / 3,600 | 6.62 | 9.68 | 12.19 | 7.64 | 52.65 / 39.20 / 89.75 |
| Native | Off | 3,599 / 3,600 | 60.12 | 437.92 | 185.73 | 218.25 | 77.51 / 451.17 / 287.70 |
| Native | On | 3,594 / 3,600 | 432.65 | 474.43 | 373.71 | 434.99 | 194.60 / 237.30 / 110.84 |

Across all operation types Native returned 985 overloads with the policy
off and 342 with it on. The off cell also recorded two generator misses.
SQLite off completed all 10,860 requests and SQLite on returned three
workflow overloads. As in the longer TTL run, Native with the policy on
selected realtime and bulk work with lower observed maximum wait, admitted
more work overall, and had a substantially higher successful voice p99.
This tradeoff leaves the policy's wall-clock qualification open.
[Short-TTL fixture and raw results](writer-ttl/)

The separate Voice Duplex fixture uses real local recognition, inference
and synthesis and independently exercises application and memory lifecycle
behavior. Its voice, transport and database timings are distinct from
synthetic writer queue measurements.
[Voice Duplex results](../phase16-iteration14-voice/README.md)
