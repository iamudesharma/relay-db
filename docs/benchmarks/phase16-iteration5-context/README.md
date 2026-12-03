# Intelligent context tail diagnostic

Iteration 4's SQLite arm had 40 requests per strategy, so its nearest-rank p99
was its maximum. Both strategies were slowest on the same `harbor` probe at
turn 4, with 9.53 ms fixed and 13.05 ms adaptive. A second adaptive 11.92 ms
outlier paired with a 2.49 ms fixed request. The two adaptive outliers each
performed ten logical storage reads and hydrated nine and eight keys,
respectively. The archived captures establish less hydration work at those
tails and leave transport, dispatch and reader scheduling as unmeasured
causes. [Iteration 4 captures](../phase16-iteration4-context/sqlite/observations.jsonl)

This repeat seeds twelve separately authored topics, with a subject-scoped
query labeling three facts and a wider cohort query labeling twelve facts.
Each topic includes an expired and an out-of-cohort distractor. The driver
checks the evidence references, polarity, versions, order, completeness and
conflicts across fixed and adaptive execution. A wrongly scoped reader and an
other-tenant read cover the existing authorization contract. Trial order
alternates within each pair. Twelve rounds provide 144 requests per profile
and strategy for p99 and maximum observations. Requests use authenticated
loopback on the persistent HTTP connection and capture the existing
`Server-Timing` dispatch, storage queue, and storage service measurements.
The prior arm used the agent endpoint and different fixture, so the historic
times remain context for the investigation, with paired comparisons within
each current arm.

```sh
root=docs/benchmarks/phase16-iteration5-context
bin=target/phase16-iteration5-dual/release/relaydb
python=sdks/python/.venv/bin/python
for backend in sqlite native; do
  PYTHONDONTWRITEBYTECODE=1 "$python" scripts/phase16/adaptive_context_tail.py \
    "$root/$backend" --binary "$bin" --backend "$backend"
done
```

The authored labels exist to check retrieval behavior on these two scopes.
Production query distributions and cross-request caching have separate
qualification requirements.

## Local results

Each backend completed 576 requests. All 288 fixed/adaptive pairs per backend
matched in result order, conflicts and completeness. For each strategy on each
backend, all 432 subject and 1,728 cohort labels matched the authoritative
version, polarity and evidence source. No expired, unrelated, unauthorized,
extra or incomplete result was returned. The wrongly scoped credential was
forbidden and the other tenant returned an empty scope. Both strategies used
the same frozen candidate
`89fcf1c3c8e01da367089458973ff9b3bc9a35105bcf0a9df5830a9630db790d`.

| Backend | Scope | Strategy | HTTP p95 / p99 / max (ms) | Dispatch / reader queue / reader service p99 (ms) | Logical reads / hydrated keys p95 |
| --- | --- | --- | ---: | ---: | ---: |
| SQLite | Subject | Fixed | 4.18 / 4.68 / 8.56 | 3.86 / 0.17 / 3.42 | 18 / 15 |
| SQLite | Subject | Adaptive | 3.28 / 5.78 / 10.79 | 4.75 / 0.17 / 3.00 | 6 / 5 |
| SQLite | Cohort | Fixed | 5.49 / 6.67 / 6.84 | 5.51 / 0.23 / 4.01 | 15 / 48 |
| SQLite | Cohort | Adaptive | 4.43 / 5.85 / 12.93 | 4.14 / 0.09 / 2.06 | 5 / 16 |
| Native | Subject | Fixed | 3.12 / 3.95 / 4.63 | 3.13 / 0.46 / 2.67 | 18 / 15 |
| Native | Subject | Adaptive | 2.68 / 4.45 / 6.43 | 1.65 / 0.18 / 0.72 | 6 / 5 |
| Native | Cohort | Fixed | 4.77 / 5.12 / 5.49 | 4.27 / 0.12 / 3.10 | 15 / 48 |
| Native | Cohort | Adaptive | 3.98 / 4.58 / 7.39 | 3.47 / 0.19 / 2.22 | 5 / 16 |

Subject p99 was higher with adaptive execution on both backends. Cohort p99
and all four p95 measurements improved. SQLite's cohort maximum was the
adaptive `bridge` request on round 6. Its 12.93 ms elapsed time included
11.13 ms of dispatch, 0.83 ms of reader service and 0.09 ms of reader queue
time. The paired fixed request took 6.67 ms with 1.39 ms dispatch and
0.78 ms reader service. The adaptive request hydrated the usual sixteen keys
and performed five reads. Stage timings overlap and do not establish a host
scheduling or runtime cause for the remaining dispatch time. Native's largest
adaptive cohort observation had 5.37 ms of reader service, illustrating
variation within the tail. The observed logical-work reduction is
reproducible on these fixtures and the tail remains scope-dependent. The
current execution policy and authorization checks are retained.

The loopback runs on the shared host used authored retrieval scenarios and
configured pacing. This evidence leaves sustained mixed-load tail attribution
and broader query distributions open.
