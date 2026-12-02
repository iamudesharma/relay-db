# Fixed-arrival capacity attribution

This is an offline reanalysis of the three Iteration 5 guest arms. Each arm offered 96,000 requests at 4,800/s over 20 seconds, with 64 client workers, a 256-entry queue and a 20 ms lateness threshold. The script verifies every original request ID, due timestamp and operation, records six input hashes and reconciles raw counts against the archived descriptors. It preserves early issue timestamps as recorded. These arms use independent time origins, and the SQLite fixture remains the archived Iteration 4 binary. [Archive, settings and original results](../phase16-parallel-iteration5/capacity/README.md)

## Where offers stopped

| Arm | Operation | In-window successes | Drain successes | Scheduling misses | Driver queue drops | HTTP overload |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Generator | Read | 76,800 | 0 | 0 | 0 | 0 |
| Generator | Write | 19,200 | 0 | 0 | 0 | 0 |
| PostgreSQL app | Read | 70,236 | 101 | 407 | 6,056 | 0 |
| PostgreSQL app | Write | 17,504 | 54 | 102 | 1,540 | 0 |
| RelayDB SQLite | Read | 74,730 | 0 | 1,485 | 533 | 52 |
| RelayDB SQLite | Write | 18,657 | 22 | 372 | 128 | 21 |

The generator checks lateness before queue capacity. A scheduling miss exceeded 20 ms at issue, and a driver queue drop stayed within the threshold and encountered a full queue. Neither type dispatched an HTTP request. All 73 SQLite overloads came back as HTTP 503 after dispatch, with zero after-window overloads. The SQLite writer counter increased by 21 rejections, with zero queued expiry or byte-budget rejection. That aggregate matches the write overload count. It lacks a per-request mapping or read rejection reason. PostgreSQL recovered all 17,558 acknowledged write receipts and 561,856 events, including successes that completed during drain. [Dispatched outcomes and counter deltas](summary.json) · [PostgreSQL reopen counts](../phase16-parallel-iteration5/capacity/matched/postgres-reopened.tsv)

## Burst overlap and observed queue state

| Arm | 100 ms due bins with a miss | With a queue drop | With both | With an overload | With a drop and overload | With a miss and overload |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Generator | 0 | 0 | 0 | 0 | 0 | 0 |
| PostgreSQL app | 4 | 69 | 1 | 0 | 0 | 0 |
| RelayDB SQLite | 12 | 9 | 3 | 12 | 1 | 1 |

Grouping by when the driver observed a failure yields two shared miss/drop bins per HTTP arm. This uses issue timestamps for pre-dispatch losses and response completion for overloads. No server-side decision timestamp was captured. Only 52 exact request IDs had a failure in both HTTP runs. Shared relative bins and IDs describe the fixture schedule across separate runs.

The archived issue and worker-start timestamps bound queue occupancy. Intervals strictly spanning the capture timestamp contribute to the lower bound. Intervals touching it may also contribute to the upper bound because the microsecond clock rounds ties. The same calculation from worker start to completion bounds active workers. At every recorded queue drop, all 64 workers were active. Queue occupancy was certainly full for 7,591 of 7,596 PostgreSQL drops and 660 of 661 SQLite drops. The remaining boundaries allow a full queue. No recorded scheduling miss could have had a full queue at issue. All 64 worker slots were active at issue for 63 of 509 PostgreSQL misses and 1,333 of 1,857 SQLite misses. These counts describe state at issue and leave earlier occupancy and the cause of the scheduler stalls unresolved.

The largest SQLite scheduling-miss run contained 955 consecutive IDs. Their due timestamps spanned 198.75 ms, while their late issue timestamps spanned 39.86 ms. Peak lateness was 205.08 ms. The largest PostgreSQL scheduling-miss run contained 125 consecutive IDs and reached 39.14 ms lateness. PostgreSQL's largest queue-drop run contained 511 consecutive IDs, with peak lateness of 2.68 ms. The two outcomes distinguish late generator bursts from losses that arrived within the lateness threshold. [Per-bin counts and p50/p95/p99](due-bins.jsonl) · [Contiguous failed-offer runs](failure-bursts.jsonl)

## Successful response stages

| Arm | Operation | In-window queue p99 (ms) | In-window client worker p99 (ms) | In-window due-to-done p99 (ms) |
| --- | --- | ---: | ---: | ---: |
| Generator | Read | 0.28 | 0.04 | 2.79 |
| Generator | Write | 0.20 | 0.24 | 2.93 |
| PostgreSQL app | Read | 143.36 | 55.82 | 161.04 |
| PostgreSQL app | Write | 143.04 | 122.66 | 184.56 |
| RelayDB SQLite | Read | 74.33 | 9.36 | 86.13 |
| RelayDB SQLite | Write | 74.76 | 109.47 | 168.71 |

The generator worker encodes a request locally. The HTTP worker interval includes request construction, socket transfer, server work, response parsing and client execution. Its timestamps cannot separate authentication, admission, writer coordination, sync and transport. Percentiles use nearest rank within each distinct population. Stage percentiles describe different requests and cannot be added. Drain completions stay separate. Their last successful replies came 57.65 ms after the PostgreSQL window and 25.59 ms after the SQLite window. [By-operation and outcome distributions](summary.json)

## Controlled discriminator and remaining gates

A matched loopback HTTP transport control can replay the same message sizes and request validation with deterministic responses, no database work and the original timestamps, thresholds and limits. Alternate it with the generator, SQLite and PostgreSQL app. Record client body-read completion and coroutine resumption, plus bounded scheduler and cgroup samples. A separate generator CPU allocation would test contention while retaining a shared-affinity reference. Correlate server receive, authentication, admission, writer queue, coordination and response timestamps by request ID where supported. This measurement remains pending. Both recorded HTTP arms failed this short capacity screen. Dedicated sustained qualification, matched durability, direct SQL comparison and Native promotion requirements remain open.

## Reproduction

```sh
capture=docs/benchmarks/phase16-parallel-iteration5/capacity/matched
output=$(mktemp -d)
python3 scripts/phase16/capacity_attribution.py "$capture" "$output"
for artifact in due-bins.jsonl failure-bursts.jsonl summary.json; do
  cmp "$output/$artifact" "docs/benchmarks/phase16-iteration6-capacity/$artifact"
done
```

[Input and frozen binary fingerprints](summary.json) · [Analyzer and capture checksums](captures.sha256)
