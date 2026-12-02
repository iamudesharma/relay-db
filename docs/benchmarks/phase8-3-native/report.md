# Phase 8.3 runtime benchmark report

This report uses completed captures. R/W denotes reads/writes. In-window throughput excludes drain. Accepted counts include requests dequeued by a worker that later returned an error. Read and write tail latencies use successful operations during the window and drain. All durations, cache settings, mode assignments, platform information and fingerprints remain in the JSONL captures.

## Capture coverage

| Raw capture | Suite | Binary SHA-256 prefix | Completed / planned | Coverage | Start load (1 min) | Capture notes |
|---|---|---|---|---|---|---|
| [checkpoint.jsonl](checkpoint.jsonl) | checkpoint | 7f263e841f17 | 4 / 4 | Complete | 4.87 | — |
| [component-profile.jsonl](component-profile.jsonl) | component-profile | 8ae1866dab10 | 4 / 4 | Complete | 3.81 | — |
| [dwell.jsonl](dwell.jsonl) | dwell | 7f263e841f17 | 32 / 32 | Complete | 2.86 | — |
| [fixed-per-shard.jsonl](fixed-per-shard.jsonl) | fixed-per-shard | 7f263e841f17 | 12 / 12 | Complete | 2.94 | — |
| [fixed-total.jsonl](fixed-total.jsonl) | fixed-total | 7f263e841f17 | 12 / 12 | Complete | 2.80 | — |
| [headline.jsonl](headline.jsonl) | headline | 7f263e841f17 | 10 / 10 | Complete | 21.98 | — |
| [long-soak.jsonl](long-soak.jsonl) | long-soak | 7f263e841f17 | 1 / 1 | Complete | 4.01 | — |
| [phase82-qualification-replay.jsonl](phase82-qualification-replay.jsonl) | Phase 8.2 replay | 93c948303c0c | 10 / 10 | Complete | 2.74 | — |
| [qualification.jsonl](qualification.jsonl) | qualification | 7f263e841f17 | 5 / 5 | Complete | 4.48 | — |
| [rates.jsonl](rates.jsonl) | rates | 7f263e841f17 | 40 / 40 | Complete | 4.00 | — |
| [refine.jsonl](refine.jsonl) | refine | 7f263e841f17 | 12 / 12 | Complete | 3.79 | — |
| [shards.jsonl](shards.jsonl) | shards | 7f263e841f17 | 21 / 21 | Complete | 10.59 | Trial 1 case 17 exited 1. |
| [smoke.jsonl](smoke.jsonl) | smoke | db8d36fb8f29 | 5 / 5 | Complete | 4.58 | — |
| [soak.jsonl](soak.jsonl) | soak | 7f263e841f17 | 5 / 5 | Complete | 2.68 | — |

Benchmark host was Apple M1 Pro with 10 logical CPUs and 16 GiB of physical RAM. Paired arms alternate order across repetitions. The harness uses isolated fixture copies with uncontrolled operating-system cache state and records load before and after each case. [Host metadata](host.json)

## Phase 8.2 same-host replay

These trials run the archived Phase 8.2 executable. The replay uses paired 20-second runs and a different binary from Phase 8.3. Treat observed host load and the per-run captures as part of each comparison.

| Capture | Executable | Engine | Trials | Seconds | Median write rows/s | Median read p99 ms | Median write p99 ms | Total write queue refusals | Median peak RSS MiB |
|---|---|---|---|---|---|---|---|---|---|
| phase82-qualification-replay.jsonl | 93c948303c0c | native | 5 | 20 | 8,308.8 | 5.24 | 226.49 | 0 | 97.6 |
| phase82-qualification-replay.jsonl | 93c948303c0c | sqlite | 5 | 20 | 8,320.0 | 2.36 | 9.44 | 0 | 14.6 |

## Four-shard capacity

![Completed writes by offered rate](capacity.svg)

Each point is a completed 60-second observation or the median of available repeats for the same mode and executable. The figure shows rates with a completed observation for each of the five arms. The per-run table preserves received and acknowledged counts.

The latency-qualified column also requires read p99 below 3 ms, write p99 below 50 ms, and zero unsuccessful requests in every captured trial at that rate. The table describes the tested 60-second points. Longer runs determine whether the observed throughput persists.

| Mode | Highest measured zero-loss req/s | Highest latency-qualified req/s | Latency-qualified written rows/s |
|---|---|---|---|
| sqlite-production | 2,500 | 2,500 | 16,000.0 |
| sqlite-device | 1,600 | — | — |
| native-independent | 1,300 | — | — |
| native-grouped | 1,300 | — | — |
| native-global | 2,000 | — | — |

## Native rate refinement

Additional four-shard 60-second observations measure the write tail and acceptance between the main rate points.

| Offered req/s | Mode | In-window W rows/s | p99 R/W ms | Queue refusals R/W | Expired R/W | Worker errors R/W | Drain R/W |
|---|---|---|---|---|---|---|---|
| 1100 | native-independent | 7,037.9 | 6.55/150.99 | 0/0 | 0/0 | 0/0 | 0/4 |
| 1100 | native-grouped | 7,038.4 | 3.80/201.33 | 0/0 | 0/0 | 0/0 | 0/3 |
| 1100 | native-global | 7,037.3 | 3.67/121.63 | 0/0 | 0/0 | 0/0 | 0/5 |
| 1200 | native-independent | 7,672.0 | 4.98/167.77 | 0/0 | 0/0 | 0/0 | 0/15 |
| 1200 | native-grouped | 7,677.3 | 3.93/209.72 | 0/0 | 0/0 | 0/0 | 0/5 |
| 1200 | native-global | 7,678.9 | 3.67/142.61 | 0/0 | 0/0 | 0/0 | 0/2 |
| 1400 | native-independent | 8,953.6 | 4.46/226.49 | 0/0 | 0/0 | 0/0 | 0/12 |
| 1400 | native-grouped | 8,952.5 | 4.46/369.10 | 0/0 | 0/0 | 0/0 | 0/14 |
| 1400 | native-global | 8,957.9 | 4.19/150.99 | 0/0 | 0/0 | 0/0 | 0/4 |
| 1800 | native-independent | 11,106.1 | 5.24/603.98 | 0/713 | 0/0 | 0/0 | 0/63 |
| 1800 | native-grouped | 10,026.7 | 4.46/637.53 | 0/2,676 | 0/0 | 0/0 | 0/124 |
| 1800 | native-global | 11,485.9 | 3.41/301.99 | 0/58 | 0/0 | 0/0 | 0/6 |

## Local qualification indicators

For the four-shard, 1,300 requests/s fixture, the last column counts windows with at least 8,320 written rows/s, zero write refusals, zero expired or failed requests, read p99 below 3 ms and write p99 below 50 ms. Backlog, checkpoints, memory stability and repeatability require separate evidence before declaring Gate A. Gates B and C use matched device-sync and independent-WAL pairs below. Gate D considers the sampled working set and longer RSS observations. Gate E requires recovery, hardware and cross-platform qualification and explicit approval.

| Suite | Executable | Mode | Observed runs | Median W rows/s | Median p99 R/W ms | W queue refusals | Unsuccessful R+W | Windows meeting strict numeric thresholds |
|---|---|---|---|---|---|---|---|---|
| headline | 7f263e841f17 | native-global | 2 | 8,312.8 | 10.09/234.88 | 0 | 3 | 0/2 |
| headline | 7f263e841f17 | native-grouped | 2 | 8,129.6 | 7.21/679.48 | 611 | 614 | 0/2 |
| headline | 7f263e841f17 | native-independent | 2 | 8,306.4 | 11.14/377.49 | 11 | 11 | 0/2 |
| headline | 7f263e841f17 | sqlite-device | 2 | 8,317.6 | 12.85/153.09 | 0 | 0 | 0/2 |
| headline | 7f263e841f17 | sqlite-production | 2 | 8,319.2 | 6.23/14.94 | 0 | 0 | 1/2 |
| long-soak | 7f263e841f17 | native-global | 1 | 8,319.9 | 2.75/121.63 | 0 | 0 | — |
| qualification | 7f263e841f17 | native-global | 1 | 8,314.9 | 4.19/369.10 | 45 | 47 | 0/1 |
| qualification | 7f263e841f17 | native-grouped | 1 | 8,274.3 | 8.13/486.54 | 408 | 416 | 0/1 |
| qualification | 7f263e841f17 | native-independent | 1 | 8,279.6 | 6.82/637.53 | 372 | 425 | 0/1 |
| qualification | 7f263e841f17 | sqlite-device | 1 | 8,306.8 | 8.13/125.83 | 115 | 115 | 0/1 |
| qualification | 7f263e841f17 | sqlite-production | 1 | 8,319.9 | 6.82/13.63 | 0 | 43 | 0/1 |
| soak | 7f263e841f17 | native-global | 1 | 8,308.8 | 3.15/243.27 | 207 | 207 | 0/1 |
| soak | 7f263e841f17 | native-grouped | 1 | 8,281.8 | 3.80/469.76 | 705 | 737 | 0/1 |
| soak | 7f263e841f17 | native-independent | 1 | 8,298.7 | 4.72/285.21 | 393 | 393 | 0/1 |
| soak | 7f263e841f17 | sqlite-device | 1 | 8,302.9 | 10.49/335.54 | 313 | 313 | 0/1 |
| soak | 7f263e841f17 | sqlite-production | 1 | 8,320.0 | 2.88/12.06 | 0 | 0 | 1/1 |

0 of 12 completed native windows on the Gate A fixture met all listed numerical thresholds. SQLite remains the production backend.

<details>
<summary>Matched controls</summary>

Rows share a capture and trial. A positive write p99 reduction compares the candidate with the control. Interpret the result with throughput and unsuccessful request counts. The SQLite device arm and native both request the Apple device barrier on data or WAL when the corresponding file sync takes that branch. The dispatch probe covers the library calls on this host. Hardware cache guarantees and filesystem ordering require separate qualification. Native syncs per transaction count physical data, WAL, manifest and directory calls.

| Case | Req/s | Seconds | Control | Candidate | Control W rows/s | Candidate W rows/s | Control unsuccessful | Candidate unsuccessful | Control W p99 ms | Candidate W p99 ms | W p99 reduction % | Control native sync/txn | Candidate native sync/txn |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| headline t1 c1 | 1300 | 60 | sqlite-production | native-grouped | 8,318.4 | 7,947.7 | 0 | 611 | 19.92 | 1,040.19 | -5,121.1 | — | 0.621 |
| headline t2 c1 | 1300 | 60 | sqlite-production | native-grouped | 8,320.0 | 8,311.5 | 0 | 3 | 9.96 | 318.77 | -3,100.0 | — | 0.724 |
| qualification t1 c1 | 1300 | 300 | sqlite-production | native-grouped | 8,319.9 | 8,274.3 | 43 | 416 | 13.63 | 486.54 | -3,469.2 | — | 0.711 |
| rates t1 c1 | 160 | 60 | sqlite-production | native-grouped | 1,024.0 | 1,024.0 | 0 | 0 | 13.11 | 19.92 | -52.0 | — | 1.042 |
| rates t1 c6 | 400 | 60 | sqlite-production | native-grouped | 2,560.0 | 2,560.0 | 0 | 0 | 11.01 | 29.36 | -166.7 | — | 1.054 |
| rates t1 c11 | 800 | 60 | sqlite-production | native-grouped | 5,120.0 | 5,119.5 | 0 | 0 | 12.06 | 96.47 | -700.0 | — | 1.027 |
| rates t1 c16 | 1000 | 60 | sqlite-production | native-grouped | 6,400.0 | 6,399.5 | 0 | 0 | 10.49 | 150.99 | -1,340.0 | — | 0.941 |
| rates t1 c21 | 1300 | 60 | sqlite-production | native-grouped | 8,320.0 | 8,307.2 | 0 | 0 | 9.44 | 192.94 | -1,944.4 | — | 0.741 |
| rates t1 c26 | 1600 | 60 | sqlite-production | native-grouped | 10,240.0 | 10,153.1 | 0 | 108 | 8.13 | 452.98 | -5,474.2 | — | 0.597 |
| rates t1 c31 | 2000 | 60 | sqlite-production | native-grouped | 12,800.0 | 10,850.1 | 58 | 3,538 | 9.44 | 570.43 | -5,944.4 | — | 0.572 |
| rates t1 c36 | 2500 | 60 | sqlite-production | native-grouped | 16,000.0 | 10,489.1 | 0 | 10,194 | 7.08 | 671.09 | -9,381.5 | — | 0.570 |
| soak t1 c1 | 1300 | 600 | sqlite-production | native-grouped | 8,320.0 | 8,281.8 | 0 | 737 | 12.06 | 469.76 | -3,795.7 | — | 0.719 |
| headline t1 c1 | 1300 | 60 | sqlite-production | native-global | 8,318.4 | 8,314.7 | 0 | 3 | 19.92 | 335.54 | -1,584.2 | — | 0.593 |
| headline t2 c1 | 1300 | 60 | sqlite-production | native-global | 8,320.0 | 8,310.9 | 0 | 0 | 9.96 | 134.22 | -1,247.4 | — | 0.667 |
| qualification t1 c1 | 1300 | 300 | sqlite-production | native-global | 8,319.9 | 8,314.9 | 43 | 47 | 13.63 | 369.10 | -2,607.7 | — | 0.691 |
| rates t1 c1 | 160 | 60 | sqlite-production | native-global | 1,024.0 | 1,024.0 | 0 | 0 | 13.11 | 16.78 | -28.0 | — | 1.037 |
| rates t1 c6 | 400 | 60 | sqlite-production | native-global | 2,560.0 | 2,560.0 | 0 | 0 | 11.01 | 27.26 | -147.6 | — | 1.048 |
| rates t1 c11 | 800 | 60 | sqlite-production | native-global | 5,120.0 | 5,119.5 | 0 | 0 | 12.06 | 75.50 | -526.1 | — | 0.997 |
| rates t1 c16 | 1000 | 60 | sqlite-production | native-global | 6,400.0 | 6,398.9 | 0 | 0 | 10.49 | 88.08 | -740.0 | — | 0.892 |
| rates t1 c21 | 1300 | 60 | sqlite-production | native-global | 8,320.0 | 8,316.8 | 0 | 0 | 9.44 | 159.38 | -1,588.9 | — | 0.662 |
| rates t1 c26 | 1600 | 60 | sqlite-production | native-global | 10,240.0 | 10,236.3 | 0 | 0 | 8.13 | 134.22 | -1,551.6 | — | 0.568 |
| rates t1 c31 | 2000 | 60 | sqlite-production | native-global | 12,800.0 | 12,793.1 | 58 | 0 | 9.44 | 159.38 | -1,588.9 | — | 0.461 |
| rates t1 c36 | 2500 | 60 | sqlite-production | native-global | 16,000.0 | 15,666.1 | 0 | 554 | 7.08 | 369.10 | -5,114.8 | — | 0.348 |
| soak t1 c1 | 1300 | 600 | sqlite-production | native-global | 8,320.0 | 8,308.8 | 0 | 207 | 12.06 | 243.27 | -1,917.4 | — | 0.683 |
| headline t1 c2 | 1300 | 60 | sqlite-device | native-grouped | 8,317.9 | 7,947.7 | 0 | 611 | 201.33 | 1,040.19 | -416.7 | — | 0.621 |
| headline t2 c2 | 1300 | 60 | sqlite-device | native-grouped | 8,317.3 | 8,311.5 | 0 | 3 | 104.86 | 318.77 | -204.0 | — | 0.724 |
| qualification t1 c2 | 1300 | 300 | sqlite-device | native-grouped | 8,306.8 | 8,274.3 | 115 | 416 | 125.83 | 486.54 | -286.7 | — | 0.711 |
| rates t1 c2 | 160 | 60 | sqlite-device | native-grouped | 1,024.0 | 1,024.0 | 0 | 0 | 25.17 | 19.92 | 20.8 | — | 1.042 |
| rates t1 c7 | 400 | 60 | sqlite-device | native-grouped | 2,560.0 | 2,560.0 | 0 | 0 | 29.36 | 29.36 | 0.0 | — | 1.054 |
| rates t1 c12 | 800 | 60 | sqlite-device | native-grouped | 5,120.0 | 5,119.5 | 0 | 0 | 46.14 | 96.47 | -109.1 | — | 1.027 |
| rates t1 c17 | 1000 | 60 | sqlite-device | native-grouped | 6,399.5 | 6,399.5 | 0 | 0 | 71.30 | 150.99 | -111.8 | — | 0.941 |
| rates t1 c22 | 1300 | 60 | sqlite-device | native-grouped | 8,317.9 | 8,307.2 | 0 | 0 | 96.47 | 192.94 | -100.0 | — | 0.741 |
| rates t1 c27 | 1600 | 60 | sqlite-device | native-grouped | 10,236.8 | 10,153.1 | 0 | 108 | 150.99 | 452.98 | -200.0 | — | 0.597 |
| rates t1 c32 | 2000 | 60 | sqlite-device | native-grouped | 12,747.2 | 10,850.1 | 54 | 3,538 | 335.54 | 570.43 | -70.0 | — | 0.572 |
| rates t1 c37 | 2500 | 60 | sqlite-device | native-grouped | 13,328.0 | 10,489.1 | 4,931 | 10,194 | 419.43 | 671.09 | -60.0 | — | 0.570 |
| soak t1 c2 | 1300 | 600 | sqlite-device | native-grouped | 8,302.9 | 8,281.8 | 313 | 737 | 335.54 | 469.76 | -40.0 | — | 0.719 |
| headline t1 c2 | 1300 | 60 | sqlite-device | native-global | 8,317.9 | 8,314.7 | 0 | 3 | 201.33 | 335.54 | -66.7 | — | 0.593 |
| headline t2 c2 | 1300 | 60 | sqlite-device | native-global | 8,317.3 | 8,310.9 | 0 | 0 | 104.86 | 134.22 | -28.0 | — | 0.667 |
| qualification t1 c2 | 1300 | 300 | sqlite-device | native-global | 8,306.8 | 8,314.9 | 115 | 47 | 125.83 | 369.10 | -193.3 | — | 0.691 |
| rates t1 c2 | 160 | 60 | sqlite-device | native-global | 1,024.0 | 1,024.0 | 0 | 0 | 25.17 | 16.78 | 33.3 | — | 1.037 |
| rates t1 c7 | 400 | 60 | sqlite-device | native-global | 2,560.0 | 2,560.0 | 0 | 0 | 29.36 | 27.26 | 7.1 | — | 1.048 |
| rates t1 c12 | 800 | 60 | sqlite-device | native-global | 5,120.0 | 5,119.5 | 0 | 0 | 46.14 | 75.50 | -63.6 | — | 0.997 |
| rates t1 c17 | 1000 | 60 | sqlite-device | native-global | 6,399.5 | 6,398.9 | 0 | 0 | 71.30 | 88.08 | -23.5 | — | 0.892 |
| rates t1 c22 | 1300 | 60 | sqlite-device | native-global | 8,317.9 | 8,316.8 | 0 | 0 | 96.47 | 159.38 | -65.2 | — | 0.662 |
| rates t1 c27 | 1600 | 60 | sqlite-device | native-global | 10,236.8 | 10,236.3 | 0 | 0 | 150.99 | 134.22 | 11.1 | — | 0.568 |
| rates t1 c32 | 2000 | 60 | sqlite-device | native-global | 12,747.2 | 12,793.1 | 54 | 0 | 335.54 | 159.38 | 52.5 | — | 0.461 |
| rates t1 c37 | 2500 | 60 | sqlite-device | native-global | 13,328.0 | 15,666.1 | 4,931 | 554 | 419.43 | 369.10 | 12.0 | — | 0.348 |
| soak t1 c2 | 1300 | 600 | sqlite-device | native-global | 8,302.9 | 8,308.8 | 313 | 207 | 335.54 | 243.27 | 27.5 | — | 0.683 |
| headline t1 c3 | 1300 | 60 | native-independent | native-grouped | 8,304.0 | 7,947.7 | 6 | 611 | 419.43 | 1,040.19 | -148.0 | 0.676 | 0.621 |
| headline t2 c3 | 1300 | 60 | native-independent | native-grouped | 8,308.8 | 8,311.5 | 5 | 3 | 335.54 | 318.77 | 5.0 | 0.757 | 0.724 |
| qualification t1 c3 | 1300 | 300 | native-independent | native-grouped | 8,279.6 | 8,274.3 | 425 | 416 | 637.53 | 486.54 | 23.7 | 0.750 | 0.711 |
| rates t1 c3 | 160 | 60 | native-independent | native-grouped | 1,024.0 | 1,024.0 | 0 | 0 | 14.68 | 19.92 | -35.7 | 1.017 | 1.042 |
| rates t1 c8 | 400 | 60 | native-independent | native-grouped | 2,560.0 | 2,560.0 | 0 | 0 | 20.97 | 29.36 | -40.0 | 1.021 | 1.054 |
| rates t1 c13 | 800 | 60 | native-independent | native-grouped | 5,119.5 | 5,119.5 | 0 | 0 | 83.89 | 96.47 | -15.0 | 1.004 | 1.027 |
| rates t1 c18 | 1000 | 60 | native-independent | native-grouped | 6,399.5 | 6,399.5 | 0 | 0 | 104.86 | 150.99 | -44.0 | 0.960 | 0.941 |
| rates t1 c23 | 1300 | 60 | native-independent | native-grouped | 8,313.6 | 8,307.2 | 0 | 0 | 192.94 | 192.94 | 0.0 | 0.767 | 0.741 |
| rates t1 c28 | 1600 | 60 | native-independent | native-grouped | 10,232.0 | 10,153.1 | 2 | 108 | 285.21 | 452.98 | -58.8 | 0.625 | 0.597 |
| rates t1 c33 | 2000 | 60 | native-independent | native-grouped | 12,045.3 | 10,850.1 | 1,326 | 3,538 | 503.32 | 570.43 | -13.3 | 0.530 | 0.572 |
| rates t1 c38 | 2500 | 60 | native-independent | native-grouped | 12,435.2 | 10,489.1 | 6,542 | 10,194 | 536.87 | 671.09 | -25.0 | 0.528 | 0.570 |
| soak t1 c3 | 1300 | 600 | native-independent | native-grouped | 8,298.7 | 8,281.8 | 393 | 737 | 285.21 | 469.76 | -64.7 | 0.778 | 0.719 |
| headline t1 c3 | 1300 | 60 | native-independent | native-global | 8,304.0 | 8,314.7 | 6 | 3 | 419.43 | 335.54 | 20.0 | 0.676 | 0.593 |
| headline t2 c3 | 1300 | 60 | native-independent | native-global | 8,308.8 | 8,310.9 | 5 | 0 | 335.54 | 134.22 | 60.0 | 0.757 | 0.667 |
| qualification t1 c3 | 1300 | 300 | native-independent | native-global | 8,279.6 | 8,314.9 | 425 | 47 | 637.53 | 369.10 | 42.1 | 0.750 | 0.691 |
| rates t1 c3 | 160 | 60 | native-independent | native-global | 1,024.0 | 1,024.0 | 0 | 0 | 14.68 | 16.78 | -14.3 | 1.017 | 1.037 |
| rates t1 c8 | 400 | 60 | native-independent | native-global | 2,560.0 | 2,560.0 | 0 | 0 | 20.97 | 27.26 | -30.0 | 1.021 | 1.048 |
| rates t1 c13 | 800 | 60 | native-independent | native-global | 5,119.5 | 5,119.5 | 0 | 0 | 83.89 | 75.50 | 10.0 | 1.004 | 0.997 |
| rates t1 c18 | 1000 | 60 | native-independent | native-global | 6,399.5 | 6,398.9 | 0 | 0 | 104.86 | 88.08 | 16.0 | 0.960 | 0.892 |
| rates t1 c23 | 1300 | 60 | native-independent | native-global | 8,313.6 | 8,316.8 | 0 | 0 | 192.94 | 159.38 | 17.4 | 0.767 | 0.662 |
| rates t1 c28 | 1600 | 60 | native-independent | native-global | 10,232.0 | 10,236.3 | 2 | 0 | 285.21 | 134.22 | 52.9 | 0.625 | 0.568 |
| rates t1 c33 | 2000 | 60 | native-independent | native-global | 12,045.3 | 12,793.1 | 1,326 | 0 | 503.32 | 159.38 | 68.3 | 0.530 | 0.461 |
| rates t1 c38 | 2500 | 60 | native-independent | native-global | 12,435.2 | 15,666.1 | 6,542 | 554 | 536.87 | 369.10 | 31.3 | 0.528 | 0.348 |
| soak t1 c3 | 1300 | 600 | native-independent | native-global | 8,298.7 | 8,308.8 | 393 | 207 | 285.21 | 243.27 | 14.7 | 0.778 | 0.683 |

</details>

<details>
<summary>Per-run outcomes by lane</summary>

Peak RSS and CPU time include setup and cleanup. One-minute load was sampled before starting each child. A † marks load at or above the host's logical CPU count. All completed observations are preserved. Case labels show the capture name, repeat and one-based matrix position. Writers per shard are harness submitters. Queue refusals are failed harness enqueues. Worker error counts include rejections from the embedded API.

| Case | Mode | Shards | Req/s | Seconds | Width/dwell µs | Writers/shard | Checkpoint schedule | Clean/dirty page cap | Offered R/W | Accepted R/W | In-window R/W | Drain R/W | Queue refusals R/W | Expired R/W | Worker errors R/W | W rows/s | p99 R/W ms | Jain fairness R/W | CPU s | Peak RSS MiB | Start load |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| checkpoint t1 c1 | native-checkpoint-stress | 4 | 1300 | 30 | auto/0 | 4 | 0 | 4096/1024 | 31,200/7,800 | 31,200/7,017 | 31,200/6,883 | 0/134 | 0/783 | 0/0 | 0/0 | 7,341.9 | 8.91/704.64 | 1.000/0.999 | 14.28 | 84.4 | 4.87 |
| checkpoint t1 c2 | native-checkpoint-stress | 4 | 1300 | 30 | auto/0 | 4 | 1 | 4096/1024 | 31,200/7,800 | 31,200/6,721 | 31,200/6,598 | 0/123 | 0/1,079 | 0/0 | 0/0 | 7,037.9 | 6.03/771.75 | 1.000/0.998 | 13.84 | 82.9 | 4.23 |
| checkpoint t1 c3 | native-overflow | 4 | 1300 | 30 | auto/0 | 4 | 1 | 4096/1024 | 31,200/7,800 | 31,200/7,800 | 31,200/7,788 | 0/12 | 0/0 | 0/0 | 0/0 | 1,038.4 | 8.91/184.55 | 1.000/1.000 | 14.59 | 92.4 | 3.80 |
| checkpoint t1 c4 | native-global | 4 | 1300 | 30 | auto/100 | 4 | 1 | 4096/1024 | 39,000/0 | 39,000/0 | 39,000/0 | 0/0 | 0/0 | 0/0 | 0/0 | 0.0 | 2.88/— | 1.000/— | 3.26 | 43.5 | 4.08 |
| component-profile t1 c1 | native-independent | 4 | 800 | 60 | auto/100 | 4 | 1 | 4096/1024 | 38,400/9,600 | 38,400/9,600 | 38,400/9,599 | 0/1 | 0/0 | 0/0 | 0/0 | 5,119.5 | 4.06/83.89 | 1.000/1.000 | 21.50 | 93.2 | 3.81 |
| component-profile t1 c2 | native-independent | 4 | 800 | 60 | auto/100 | 4 | 1 | 1024/256 | 38,400/9,600 | 38,400/9,600 | 38,400/9,597 | 0/3 | 0/0 | 0/0 | 0/0 | 5,118.4 | 5.24/75.50 | 1.000/1.000 | 21.40 | 40.2 | 3.45 |
| component-profile t1 c3 | native-global | 8 | 1300 | 60 | auto/100 | 4 | 1 | 4096/1024 | 62,400/15,600 | 62,400/15,600 | 62,400/15,598 | 0/2 | 0/0 | 0/0 | 0/0 | 8,318.9 | 4.72/113.25 | 1.000/1.000 | 30.82 | 171.9 | 4.06 |
| component-profile t1 c4 | native-global | 8 | 1300 | 60 | auto/100 | 4 | 1 | 1024/256 | 62,400/15,600 | 62,400/15,600 | 62,400/15,597 | 0/3 | 0/0 | 0/0 | 0/0 | 8,318.4 | 2.62/92.27 | 1.000/1.000 | 22.80 | 73.9 | 4.49 |
| dwell t1 c1 | native-grouped | 8 | 160 | 5 | 2/0 | 4 | 1 | 4096/1024 | 640/160 | 640/160 | 640/160 | 0/0 | 0/0 | 0/0 | 0/0 | 1,024.0 | 3.93/14.16 | 1.000/1.000 | 2.71 | 124.8 | 2.86 |
| dwell t1 c2 | native-global | 8 | 160 | 5 | auto/0 | 4 | 1 | 4096/1024 | 640/160 | 640/160 | 640/160 | 0/0 | 0/0 | 0/0 | 0/0 | 1,024.0 | 3.93/16.78 | 1.000/1.000 | 3.20 | 124.2 | 2.63 |
| dwell t1 c3 | native-grouped | 8 | 160 | 5 | 2/25 | 4 | 1 | 4096/1024 | 640/160 | 640/160 | 640/160 | 0/0 | 0/0 | 0/0 | 0/0 | 1,024.0 | 4.06/13.11 | 1.000/1.000 | 0.64 | 32.1 | 2.68 |
| dwell t1 c4 | native-global | 8 | 160 | 5 | auto/25 | 4 | 1 | 4096/1024 | 640/160 | 640/160 | 640/160 | 0/0 | 0/0 | 0/0 | 0/0 | 1,024.0 | 3.28/17.83 | 1.000/1.000 | 0.44 | 31.5 | 2.63 |
| dwell t1 c5 | native-grouped | 8 | 160 | 5 | 2/50 | 4 | 1 | 4096/1024 | 640/160 | 640/160 | 635/159 | 5/1 | 0/0 | 0/0 | 0/0 | 1,017.6 | 29.36/56.62 | 0.999/0.999 | 0.47 | 32.3 | 2.70 |
| dwell t1 c6 | native-global | 8 | 160 | 5 | auto/50 | 4 | 1 | 4096/1024 | 640/160 | 640/160 | 640/160 | 0/0 | 0/0 | 0/0 | 0/0 | 1,024.0 | 25.17/65.01 | 1.000/1.000 | 0.38 | 31.8 | 3.84 |
| dwell t1 c7 | native-grouped | 8 | 160 | 5 | 2/100 | 4 | 1 | 4096/1024 | 640/160 | 640/160 | 640/160 | 0/0 | 0/0 | 0/0 | 0/0 | 1,024.0 | 4.72/32.51 | 1.000/1.000 | 0.72 | 32.3 | 4.10 |
| dwell t1 c8 | native-global | 8 | 160 | 5 | auto/100 | 4 | 1 | 4096/1024 | 640/160 | 640/160 | 640/160 | 0/0 | 0/0 | 0/0 | 0/0 | 1,024.0 | 7.86/18.87 | 1.000/1.000 | 0.69 | 31.7 | 3.85 |
| dwell t1 c9 | native-grouped | 8 | 160 | 5 | 2/250 | 4 | 1 | 4096/1024 | 640/160 | 640/160 | 640/160 | 0/0 | 0/0 | 0/0 | 0/0 | 1,024.0 | 3.67/15.20 | 1.000/1.000 | 0.68 | 32.4 | 3.78 |
| dwell t1 c10 | native-global | 8 | 160 | 5 | auto/250 | 4 | 1 | 4096/1024 | 640/160 | 640/160 | 640/160 | 0/0 | 0/0 | 0/0 | 0/0 | 1,024.0 | 3.80/16.25 | 1.000/1.000 | 0.68 | 31.6 | 3.72 |
| dwell t1 c11 | native-grouped | 8 | 160 | 5 | 2/500 | 4 | 1 | 4096/1024 | 640/160 | 640/160 | 640/160 | 0/0 | 0/0 | 0/0 | 0/0 | 1,024.0 | 9.96/28.31 | 1.000/1.000 | 0.39 | 32.4 | 3.42 |
| dwell t1 c12 | native-global | 8 | 160 | 5 | auto/500 | 4 | 1 | 4096/1024 | 640/160 | 640/160 | 640/160 | 0/0 | 0/0 | 0/0 | 0/0 | 1,024.0 | 29.36/83.89 | 1.000/1.000 | 0.45 | 31.7 | 3.47 |
| dwell t1 c13 | native-grouped | 8 | 160 | 5 | 2/1000 | 4 | 1 | 4096/1024 | 640/160 | 640/160 | 640/160 | 0/0 | 0/0 | 0/0 | 0/0 | 1,024.0 | 5.24/26.21 | 1.000/1.000 | 0.54 | 32.4 | 5.93 |
| dwell t1 c14 | native-global | 8 | 160 | 5 | auto/1000 | 4 | 1 | 4096/1024 | 640/160 | 640/160 | 640/160 | 0/0 | 0/0 | 0/0 | 0/0 | 1,024.0 | 4.72/25.17 | 1.000/1.000 | 0.71 | 31.9 | 7.54 |
| dwell t1 c15 | native-grouped | 8 | 160 | 5 | 2/2000 | 4 | 1 | 4096/1024 | 640/160 | 640/160 | 640/160 | 0/0 | 0/0 | 0/0 | 0/0 | 1,024.0 | 4.46/29.36 | 1.000/1.000 | 0.60 | 32.6 | 8.53 |
| dwell t1 c16 | native-global | 8 | 160 | 5 | auto/2000 | 4 | 1 | 4096/1024 | 640/160 | 640/160 | 640/160 | 0/0 | 0/0 | 0/0 | 0/0 | 1,024.0 | 4.98/26.21 | 1.000/1.000 | 0.71 | 31.7 | 8.65 |
| dwell t1 c17 | native-grouped | 8 | 1300 | 5 | 2/0 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,270 | 0/30 | 0/0 | 0/0 | 0/0 | 8,128.0 | 3.28/318.77 | 1.000/0.999 | 2.37 | 95.1 | 9.32 |
| dwell t1 c18 | native-global | 8 | 1300 | 5 | auto/0 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,290 | 0/10 | 0/0 | 0/0 | 0/0 | 8,256.0 | 2.23/134.22 | 1.000/1.000 | 1.75 | 91.4 | 10.02 † |
| dwell t1 c19 | native-grouped | 8 | 1300 | 5 | 2/25 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,271 | 0/29 | 0/0 | 0/0 | 0/0 | 8,134.4 | 4.06/301.99 | 1.000/0.999 | 2.11 | 94.9 | 10.65 † |
| dwell t1 c20 | native-global | 8 | 1300 | 5 | auto/25 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,271 | 0/29 | 0/0 | 0/0 | 0/0 | 8,134.4 | 3.54/285.21 | 1.000/0.999 | 2.27 | 94.7 | 10.43 † |
| dwell t1 c21 | native-grouped | 8 | 1300 | 5 | 2/50 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,270 | 0/30 | 0/0 | 0/0 | 0/0 | 8,128.0 | 3.80/352.32 | 1.000/0.999 | 2.18 | 95.6 | 10.07 † |
| dwell t1 c22 | native-global | 8 | 1300 | 5 | auto/50 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,292 | 0/8 | 0/0 | 0/0 | 0/0 | 8,268.8 | 3.80/109.05 | 1.000/1.000 | 1.78 | 98.4 | 9.59 |
| dwell t1 c23 | native-grouped | 8 | 1300 | 5 | 2/100 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,269 | 0/31 | 0/0 | 0/0 | 0/0 | 8,121.6 | 4.06/301.99 | 1.000/0.999 | 2.23 | 95.9 | 9.62 |
| dwell t1 c24 | native-global | 8 | 1300 | 5 | auto/100 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,290 | 0/10 | 0/0 | 0/0 | 0/0 | 8,256.0 | 3.01/150.99 | 1.000/1.000 | 2.13 | 95.0 | 8.67 |
| dwell t1 c25 | native-grouped | 8 | 1300 | 5 | 2/250 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,273 | 0/27 | 0/0 | 0/0 | 0/0 | 8,147.2 | 3.15/352.32 | 1.000/0.999 | 1.71 | 96.4 | 8.30 |
| dwell t1 c26 | native-global | 8 | 1300 | 5 | auto/250 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,182/1,276 | 18/24 | 0/0 | 0/0 | 0/0 | 8,166.4 | 134.22/209.72 | 1.000/0.999 | 1.79 | 93.5 | 7.96 |
| dwell t1 c27 | native-grouped | 8 | 1300 | 5 | 2/500 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,271 | 0/29 | 0/0 | 0/0 | 0/0 | 8,134.4 | 4.72/285.21 | 1.000/0.999 | 2.25 | 95.4 | 7.56 |
| dwell t1 c28 | native-global | 8 | 1300 | 5 | auto/500 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,289 | 0/11 | 0/0 | 0/0 | 0/0 | 8,249.6 | 2.75/109.05 | 1.000/1.000 | 2.01 | 91.6 | 6.48 |
| dwell t1 c29 | native-grouped | 8 | 1300 | 5 | 2/1000 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,268 | 0/32 | 0/0 | 0/0 | 0/0 | 8,115.2 | 4.46/301.99 | 1.000/0.999 | 2.11 | 94.6 | 5.96 |
| dwell t1 c30 | native-global | 8 | 1300 | 5 | auto/1000 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,292 | 0/8 | 0/0 | 0/0 | 0/0 | 8,268.8 | 2.75/88.08 | 1.000/1.000 | 1.77 | 92.1 | 5.56 |
| dwell t1 c31 | native-grouped | 8 | 1300 | 5 | 2/2000 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,176/1,279 | 24/21 | 0/0 | 0/0 | 0/0 | 8,185.6 | 4.72/260.05 | 1.000/1.000 | 2.33 | 94.6 | 5.68 |
| dwell t1 c32 | native-global | 8 | 1300 | 5 | auto/2000 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,290 | 0/10 | 0/0 | 0/0 | 0/0 | 8,256.0 | 2.49/121.63 | 1.000/1.000 | 2.18 | 91.3 | 5.46 |
| fixed-per-shard t1 c1 | native-independent | 1 | 200 | 5 | auto/100 | 4 | 1 | 4096/1024 | 800/200 | 800/200 | 800/200 | 0/0 | 0/0 | 0/0 | 0/0 | 1,280.0 | 2.62/26.21 | 1.000/1.000 | 0.64 | 20.7 | 2.94 |
| fixed-per-shard t1 c2 | native-global | 1 | 200 | 5 | auto/100 | 4 | 1 | 4096/1024 | 800/200 | 800/200 | 800/200 | 0/0 | 0/0 | 0/0 | 0/0 | 1,280.0 | 6.55/30.41 | 1.000/1.000 | 0.73 | 20.9 | 3.59 |
| fixed-per-shard t1 c3 | native-independent | 2 | 400 | 5 | auto/100 | 4 | 1 | 4096/1024 | 1,600/400 | 1,600/400 | 1,600/400 | 0/0 | 0/0 | 0/0 | 0/0 | 2,560.0 | 3.01/31.46 | 1.000/1.000 | 1.26 | 33.1 | 3.46 |
| fixed-per-shard t1 c4 | native-global | 2 | 400 | 5 | auto/100 | 4 | 1 | 4096/1024 | 1,600/400 | 1,600/400 | 1,599/400 | 1/0 | 0/0 | 0/0 | 0/0 | 2,560.0 | 2.49/41.94 | 1.000/1.000 | 1.34 | 34.7 | 3.34 |
| fixed-per-shard t1 c5 | native-independent | 4 | 800 | 5 | auto/100 | 4 | 1 | 4096/1024 | 3,200/800 | 3,200/800 | 3,200/800 | 0/0 | 0/0 | 0/0 | 0/0 | 5,120.0 | 3.80/121.63 | 1.000/1.000 | 1.78 | 59.1 | 3.50 |
| fixed-per-shard t1 c6 | native-global | 4 | 800 | 5 | auto/100 | 4 | 1 | 4096/1024 | 3,200/800 | 3,200/800 | 3,200/799 | 0/1 | 0/0 | 0/0 | 0/0 | 5,113.6 | 2.62/92.27 | 1.000/1.000 | 1.71 | 59.5 | 3.46 |
| fixed-per-shard t1 c7 | native-independent | 8 | 1600 | 5 | auto/100 | 4 | 1 | 4096/1024 | 6,400/1,600 | 6,400/1,600 | 6,400/1,533 | 0/67 | 0/0 | 0/0 | 0/0 | 9,811.2 | 4.72/469.76 | 1.000/0.998 | 2.73 | 109.3 | 3.27 |
| fixed-per-shard t1 c8 | native-global | 8 | 1600 | 5 | auto/100 | 4 | 1 | 4096/1024 | 6,400/1,600 | 6,369/1,600 | 6,369/1,598 | 0/2 | 31/0 | 0/0 | 0/0 | 10,227.2 | 75.50/318.77 | 1.000/1.000 | 2.63 | 112.3 | 3.00 |
| fixed-per-shard t1 c9 | native-independent | 16 | 3200 | 5 | auto/100 | 4 | 1 | 4096/1024 | 12,800/3,200 | 12,800/3,200 | 12,800/3,112 | 0/88 | 0/0 | 0/0 | 0/0 | 19,916.8 | 16.25/570.43 | 1.000/0.999 | 5.84 | 217.1 | 3.32 |
| fixed-per-shard t1 c10 | native-global | 16 | 3200 | 5 | auto/100 | 4 | 1 | 4096/1024 | 12,800/3,200 | 12,800/3,200 | 12,800/3,193 | 0/7 | 0/0 | 0/0 | 0/0 | 20,435.2 | 2.36/318.77 | 1.000/1.000 | 4.82 | 221.0 | 3.06 |
| fixed-per-shard t1 c11 | native-independent | 32 | 6400 | 5 | auto/100 | 4 | 1 | 4096/1024 | 25,600/6,400 | 25,600/5,129 | 25,600/4,018 | 0/1,111 | 0/1,271 | 0/0 | 0/0 | 25,715.2 | 37.75/1,879.05 | 1.000/0.987 | 12.62 | 378.2 | 2.89 |
| fixed-per-shard t1 c12 | native-global | 32 | 6400 | 5 | auto/100 | 4 | 1 | 4096/1024 | 25,600/6,400 | 25,600/6,398 | 25,583/5,626 | 17/32 | 0/2 | 0/0 | 0/740 | 36,006.4 | 4.72/671.09 | 1.000/0.997 | 11.87 | 468.0 | 2.83 |
| fixed-total t1 c1 | native-independent | 1 | 1300 | 5 | auto/100 | 32 | 1 | 4096/1024 | 5,200/1,300 | 5,199/1,300 | 5,199/1,279 | 0/16 | 1/0 | 0/0 | 0/5 | 8,185.6 | 11.01/79.69 | 1.000/1.000 | 1.75 | 33.5 | 2.80 |
| fixed-total t1 c2 | native-global | 1 | 1300 | 5 | auto/100 | 32 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,275 | 0/1 | 0/0 | 0/0 | 0/24 | 8,160.0 | 1.84/100.66 | 1.000/1.000 | 2.04 | 37.7 | 2.65 |
| fixed-total t1 c3 | native-independent | 2 | 1300 | 5 | auto/100 | 16 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,286 | 0/14 | 0/0 | 0/0 | 0/0 | 8,230.4 | 4.98/142.61 | 1.000/1.000 | 2.31 | 46.1 | 2.92 |
| fixed-total t1 c4 | native-global | 2 | 1300 | 5 | auto/100 | 16 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,296 | 0/4 | 0/0 | 0/0 | 0/0 | 8,294.4 | 5.51/150.99 | 1.000/1.000 | 2.48 | 52.6 | 2.69 |
| fixed-total t1 c5 | native-independent | 4 | 1300 | 5 | auto/100 | 8 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,287 | 0/13 | 0/0 | 0/0 | 0/0 | 8,236.8 | 4.72/268.44 | 1.000/1.000 | 2.19 | 73.5 | 2.63 |
| fixed-total t1 c6 | native-global | 4 | 1300 | 5 | auto/100 | 8 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,291 | 0/9 | 0/0 | 0/0 | 0/0 | 8,262.4 | 2.75/192.94 | 1.000/1.000 | 2.11 | 74.6 | 2.82 |
| fixed-total t1 c7 | native-independent | 8 | 1300 | 5 | auto/100 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,281 | 0/19 | 0/0 | 0/0 | 0/0 | 8,198.4 | 3.15/226.49 | 1.000/0.999 | 1.98 | 93.1 | 2.76 |
| fixed-total t1 c8 | native-global | 8 | 1300 | 5 | auto/100 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,291 | 0/9 | 0/0 | 0/0 | 0/0 | 8,262.4 | 2.49/117.44 | 1.000/1.000 | 2.09 | 92.0 | 2.86 |
| fixed-total t1 c9 | native-independent | 16 | 1300 | 5 | auto/100 | 2 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,298 | 0/2 | 0/0 | 0/0 | 0/0 | 8,307.2 | 2.49/56.62 | 1.000/1.000 | 2.10 | 105.3 | 2.71 |
| fixed-total t1 c10 | native-global | 16 | 1300 | 5 | auto/100 | 2 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,298 | 0/2 | 0/0 | 0/0 | 0/0 | 8,307.2 | 2.03/31.46 | 1.000/1.000 | 1.86 | 106.3 | 2.49 |
| fixed-total t1 c11 | native-independent | 32 | 1300 | 5 | auto/100 | 1 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,296 | 0/4 | 0/0 | 0/0 | 0/0 | 8,294.4 | 2.36/52.43 | 1.000/1.000 | 2.10 | 151.2 | 2.56 |
| fixed-total t1 c12 | native-global | 32 | 1300 | 5 | auto/100 | 1 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,198/1,297 | 2/3 | 0/0 | 0/0 | 0/0 | 8,300.8 | 4.72/37.75 | 1.000/1.000 | 1.91 | 152.0 | 2.68 |
| headline t1 c1 | sqlite-production | 4 | 1300 | 60 | auto/100 | 4 | 1 | 4096/1024 | 62,400/15,600 | 62,400/15,600 | 62,400/15,597 | 0/3 | 0/0 | 0/0 | 0/0 | 8,318.4 | 10.49/19.92 | 1.000/1.000 | 25.45 | 15.5 | 21.98 † |
| headline t1 c2 | sqlite-device | 4 | 1300 | 60 | auto/100 | 4 | 1 | 4096/1024 | 62,400/15,600 | 62,400/15,600 | 62,400/15,596 | 0/4 | 0/0 | 0/0 | 0/0 | 8,317.9 | 18.87/201.33 | 1.000/1.000 | 23.92 | 18.4 | 16.10 † |
| headline t1 c3 | native-independent | 4 | 1300 | 60 | auto/100 | 4 | 1 | 4096/1024 | 62,400/15,600 | 62,400/15,594 | 62,400/15,570 | 0/24 | 0/6 | 0/0 | 0/0 | 8,304.0 | 14.16/419.43 | 1.000/1.000 | 22.34 | 103.9 | 10.82 † |
| headline t1 c4 | native-grouped | 4 | 1300 | 60 | 2/100 | 4 | 1 | 4096/1024 | 62,400/15,600 | 62,400/14,989 | 62,400/14,902 | 0/87 | 0/611 | 0/0 | 0/0 | 7,947.7 | 9.96/1,040.19 | 1.000/1.000 | 20.89 | 105.1 | 10.05 † |
| headline t1 c5 | native-global | 4 | 1300 | 60 | auto/100 | 4 | 1 | 4096/1024 | 62,400/15,600 | 62,397/15,600 | 62,397/15,590 | 0/10 | 3/0 | 0/0 | 0/0 | 8,314.7 | 16.25/335.54 | 1.000/1.000 | 22.17 | 148.2 | 8.18 |
| headline t2 c5 | native-global | 4 | 1300 | 60 | auto/100 | 4 | 1 | 4096/1024 | 62,400/15,600 | 62,400/15,600 | 62,400/15,583 | 0/17 | 0/0 | 0/0 | 0/0 | 8,310.9 | 3.93/134.22 | 1.000/1.000 | 26.60 | 185.7 | 7.31 |
| headline t2 c4 | native-grouped | 4 | 1300 | 60 | 2/100 | 4 | 1 | 4096/1024 | 62,400/15,600 | 62,397/15,600 | 62,397/15,584 | 0/16 | 3/0 | 0/0 | 0/0 | 8,311.5 | 4.46/318.77 | 1.000/1.000 | 27.17 | 141.6 | 11.81 † |
| headline t2 c3 | native-independent | 4 | 1300 | 60 | auto/100 | 4 | 1 | 4096/1024 | 62,400/15,600 | 62,400/15,595 | 62,400/15,579 | 0/16 | 0/5 | 0/0 | 0/0 | 8,308.8 | 8.13/335.54 | 1.000/1.000 | 29.47 | 100.5 | 9.72 |
| headline t2 c2 | sqlite-device | 4 | 1300 | 60 | auto/100 | 4 | 1 | 4096/1024 | 62,400/15,600 | 62,400/15,600 | 62,400/15,595 | 0/5 | 0/0 | 0/0 | 0/0 | 8,317.3 | 6.82/104.86 | 1.000/1.000 | 30.87 | 17.9 | 6.01 |
| headline t2 c1 | sqlite-production | 4 | 1300 | 60 | auto/100 | 4 | 1 | 4096/1024 | 62,400/15,600 | 62,400/15,600 | 62,400/15,600 | 0/0 | 0/0 | 0/0 | 0/0 | 8,320.0 | 1.97/9.96 | 1.000/1.000 | 25.64 | 16.5 | 4.43 |
| long-soak t1 c1 | native-global | 8 | 1300 | 1200 | auto/1000 | 4 | 1 | 1024/256 | 1,248,000/312,000 | 1,248,000/312,000 | 1,248,000/311,998 | 0/2 | 0/0 | 0/0 | 0/0 | 8,319.9 | 2.75/121.63 | 1.000/1.000 | 554.11 | 269.4 | 4.01 |
| qualification t1 c1 | sqlite-production | 4 | 1300 | 300 | auto/100 | 4 | 1 | 4096/1024 | 312,000/78,000 | 311,957/78,000 | 311,957/77,999 | 0/1 | 43/0 | 0/0 | 0/0 | 8,319.9 | 6.82/13.63 | 1.000/1.000 | 138.43 | 18.3 | 4.48 |
| qualification t1 c2 | sqlite-device | 4 | 1300 | 300 | auto/100 | 4 | 1 | 4096/1024 | 312,000/78,000 | 312,000/77,885 | 311,998/77,876 | 2/9 | 0/115 | 0/0 | 0/0 | 8,306.8 | 8.13/125.83 | 1.000/1.000 | 162.12 | 17.4 | 6.08 |
| qualification t1 c3 | native-independent | 4 | 1300 | 300 | auto/100 | 4 | 1 | 4096/1024 | 312,000/78,000 | 311,947/77,628 | 311,947/77,621 | 0/7 | 53/372 | 0/0 | 0/0 | 8,279.6 | 6.82/637.53 | 1.000/1.000 | 121.50 | 156.0 | 5.44 |
| qualification t1 c4 | native-grouped | 4 | 1300 | 300 | 2/100 | 4 | 1 | 4096/1024 | 312,000/78,000 | 311,992/77,592 | 311,992/77,572 | 0/20 | 8/408 | 0/0 | 0/0 | 8,274.3 | 8.13/486.54 | 1.000/1.000 | 120.19 | 388.1 | 10.10 † |
| qualification t1 c5 | native-global | 4 | 1300 | 300 | auto/100 | 4 | 1 | 4096/1024 | 312,000/78,000 | 311,998/77,955 | 311,998/77,952 | 0/3 | 2/45 | 0/0 | 0/0 | 8,314.9 | 4.19/369.10 | 1.000/1.000 | 129.27 | 101.4 | 6.11 |
| rates t1 c1 | sqlite-production | 4 | 160 | 60 | auto/100 | 4 | 1 | 4096/1024 | 7,680/1,920 | 7,680/1,920 | 7,680/1,920 | 0/0 | 0/0 | 0/0 | 0/0 | 1,024.0 | 4.72/13.11 | 1.000/1.000 | 6.60 | 14.2 | 4.00 |
| rates t1 c2 | sqlite-device | 4 | 160 | 60 | auto/100 | 4 | 1 | 4096/1024 | 7,680/1,920 | 7,680/1,920 | 7,680/1,920 | 0/0 | 0/0 | 0/0 | 0/0 | 1,024.0 | 4.06/25.17 | 1.000/1.000 | 6.31 | 14.0 | 3.34 |
| rates t1 c3 | native-independent | 4 | 160 | 60 | auto/100 | 4 | 1 | 4096/1024 | 7,680/1,920 | 7,680/1,920 | 7,680/1,920 | 0/0 | 0/0 | 0/0 | 0/0 | 1,024.0 | 3.41/14.68 | 1.000/1.000 | 5.33 | 73.7 | 3.22 |
| rates t1 c4 | native-grouped | 4 | 160 | 60 | 2/100 | 4 | 1 | 4096/1024 | 7,680/1,920 | 7,680/1,920 | 7,680/1,920 | 0/0 | 0/0 | 0/0 | 0/0 | 1,024.0 | 3.67/19.92 | 1.000/1.000 | 5.60 | 74.2 | 3.66 |
| rates t1 c5 | native-global | 4 | 160 | 60 | auto/100 | 4 | 1 | 4096/1024 | 7,680/1,920 | 7,680/1,920 | 7,680/1,920 | 0/0 | 0/0 | 0/0 | 0/0 | 1,024.0 | 3.28/16.78 | 1.000/1.000 | 6.22 | 73.8 | 3.52 |
| rates t1 c6 | sqlite-production | 4 | 400 | 60 | auto/100 | 4 | 1 | 4096/1024 | 19,200/4,800 | 19,200/4,800 | 19,200/4,800 | 0/0 | 0/0 | 0/0 | 0/0 | 2,560.0 | 3.67/11.01 | 1.000/1.000 | 8.35 | 14.3 | 3.22 |
| rates t1 c7 | sqlite-device | 4 | 400 | 60 | auto/100 | 4 | 1 | 4096/1024 | 19,200/4,800 | 19,200/4,800 | 19,200/4,800 | 0/0 | 0/0 | 0/0 | 0/0 | 2,560.0 | 4.19/29.36 | 1.000/1.000 | 14.63 | 14.2 | 5.54 |
| rates t1 c8 | native-independent | 4 | 400 | 60 | auto/100 | 4 | 1 | 4096/1024 | 19,200/4,800 | 19,200/4,800 | 19,200/4,800 | 0/0 | 0/0 | 0/0 | 0/0 | 2,560.0 | 4.06/20.97 | 1.000/1.000 | 13.01 | 89.5 | 4.21 |
| rates t1 c9 | native-grouped | 4 | 400 | 60 | 2/100 | 4 | 1 | 4096/1024 | 19,200/4,800 | 19,200/4,800 | 19,200/4,800 | 0/0 | 0/0 | 0/0 | 0/0 | 2,560.0 | 3.80/29.36 | 1.000/1.000 | 13.17 | 90.3 | 3.56 |
| rates t1 c10 | native-global | 4 | 400 | 60 | auto/100 | 4 | 1 | 4096/1024 | 19,200/4,800 | 19,200/4,800 | 19,200/4,800 | 0/0 | 0/0 | 0/0 | 0/0 | 2,560.0 | 3.54/27.26 | 1.000/1.000 | 12.24 | 87.4 | 4.15 |
| rates t1 c11 | sqlite-production | 4 | 800 | 60 | auto/100 | 4 | 1 | 4096/1024 | 38,400/9,600 | 38,400/9,600 | 38,400/9,600 | 0/0 | 0/0 | 0/0 | 0/0 | 5,120.0 | 3.54/12.06 | 1.000/1.000 | 25.29 | 14.7 | 4.09 |
| rates t1 c12 | sqlite-device | 4 | 800 | 60 | auto/100 | 4 | 1 | 4096/1024 | 38,400/9,600 | 38,400/9,600 | 38,400/9,600 | 0/0 | 0/0 | 0/0 | 0/0 | 5,120.0 | 5.24/46.14 | 1.000/1.000 | 25.05 | 15.1 | 4.07 |
| rates t1 c13 | native-independent | 4 | 800 | 60 | auto/100 | 4 | 1 | 4096/1024 | 38,400/9,600 | 38,400/9,600 | 38,400/9,599 | 0/1 | 0/0 | 0/0 | 0/0 | 5,119.5 | 4.19/83.89 | 1.000/1.000 | 21.94 | 96.2 | 4.59 |
| rates t1 c14 | native-grouped | 4 | 800 | 60 | 2/100 | 4 | 1 | 4096/1024 | 38,400/9,600 | 38,400/9,600 | 38,400/9,599 | 0/1 | 0/0 | 0/0 | 0/0 | 5,119.5 | 3.93/96.47 | 1.000/1.000 | 22.70 | 95.6 | 3.41 |
| rates t1 c15 | native-global | 4 | 800 | 60 | auto/100 | 4 | 1 | 4096/1024 | 38,400/9,600 | 38,400/9,600 | 38,400/9,599 | 0/1 | 0/0 | 0/0 | 0/0 | 5,119.5 | 3.80/75.50 | 1.000/1.000 | 22.54 | 94.4 | 4.16 |
| rates t1 c16 | sqlite-production | 4 | 1000 | 60 | auto/100 | 4 | 1 | 4096/1024 | 48,000/12,000 | 48,000/12,000 | 48,000/12,000 | 0/0 | 0/0 | 0/0 | 0/0 | 6,400.0 | 4.06/10.49 | 1.000/1.000 | 26.27 | 15.2 | 4.67 |
| rates t1 c17 | sqlite-device | 4 | 1000 | 60 | auto/100 | 4 | 1 | 4096/1024 | 48,000/12,000 | 48,000/12,000 | 48,000/11,999 | 0/1 | 0/0 | 0/0 | 0/0 | 6,399.5 | 6.55/71.30 | 1.000/1.000 | 27.84 | 17.1 | 4.03 |
| rates t1 c18 | native-independent | 4 | 1000 | 60 | auto/100 | 4 | 1 | 4096/1024 | 48,000/12,000 | 48,000/12,000 | 48,000/11,999 | 0/1 | 0/0 | 0/0 | 0/0 | 6,399.5 | 4.72/104.86 | 1.000/1.000 | 20.22 | 92.0 | 3.54 |
| rates t1 c19 | native-grouped | 4 | 1000 | 60 | 2/100 | 4 | 1 | 4096/1024 | 48,000/12,000 | 48,000/12,000 | 48,000/11,999 | 0/1 | 0/0 | 0/0 | 0/0 | 6,399.5 | 3.93/150.99 | 1.000/1.000 | 21.85 | 100.6 | 5.96 |
| rates t1 c20 | native-global | 4 | 1000 | 60 | auto/100 | 4 | 1 | 4096/1024 | 48,000/12,000 | 48,000/12,000 | 48,000/11,998 | 0/2 | 0/0 | 0/0 | 0/0 | 6,398.9 | 3.80/88.08 | 1.000/1.000 | 22.40 | 96.1 | 4.62 |
| rates t1 c21 | sqlite-production | 4 | 1300 | 60 | auto/100 | 4 | 1 | 4096/1024 | 62,400/15,600 | 62,400/15,600 | 62,400/15,600 | 0/0 | 0/0 | 0/0 | 0/0 | 8,320.0 | 2.23/9.44 | 1.000/1.000 | 26.84 | 15.0 | 4.41 |
| rates t1 c22 | sqlite-device | 4 | 1300 | 60 | auto/100 | 4 | 1 | 4096/1024 | 62,400/15,600 | 62,400/15,600 | 62,399/15,596 | 1/4 | 0/0 | 0/0 | 0/0 | 8,317.9 | 8.13/96.47 | 1.000/1.000 | 30.56 | 16.8 | 4.41 |
| rates t1 c23 | native-independent | 4 | 1300 | 60 | auto/100 | 4 | 1 | 4096/1024 | 62,400/15,600 | 62,400/15,600 | 62,400/15,588 | 0/12 | 0/0 | 0/0 | 0/0 | 8,313.6 | 4.98/192.94 | 1.000/1.000 | 25.93 | 156.1 | 4.86 |
| rates t1 c24 | native-grouped | 4 | 1300 | 60 | 2/100 | 4 | 1 | 4096/1024 | 62,400/15,600 | 62,400/15,600 | 62,400/15,576 | 0/24 | 0/0 | 0/0 | 0/0 | 8,307.2 | 4.06/192.94 | 1.000/1.000 | 27.28 | 98.5 | 5.11 |
| rates t1 c25 | native-global | 4 | 1300 | 60 | auto/100 | 4 | 1 | 4096/1024 | 62,400/15,600 | 62,400/15,600 | 62,400/15,594 | 0/6 | 0/0 | 0/0 | 0/0 | 8,316.8 | 4.98/159.38 | 1.000/1.000 | 24.26 | 95.1 | 3.76 |
| rates t1 c26 | sqlite-production | 4 | 1600 | 60 | auto/100 | 4 | 1 | 4096/1024 | 76,800/19,200 | 76,800/19,200 | 76,800/19,200 | 0/0 | 0/0 | 0/0 | 0/0 | 10,240.0 | 1.31/8.13 | 1.000/1.000 | 28.19 | 15.7 | 5.19 |
| rates t1 c27 | sqlite-device | 4 | 1600 | 60 | auto/100 | 4 | 1 | 4096/1024 | 76,800/19,200 | 76,800/19,200 | 76,800/19,194 | 0/6 | 0/0 | 0/0 | 0/0 | 10,236.8 | 9.96/150.99 | 1.000/1.000 | 31.51 | 17.4 | 3.57 |
| rates t1 c28 | native-independent | 4 | 1600 | 60 | auto/100 | 4 | 1 | 4096/1024 | 76,800/19,200 | 76,800/19,198 | 76,800/19,185 | 0/13 | 0/2 | 0/0 | 0/0 | 10,232.0 | 5.24/285.21 | 1.000/1.000 | 29.98 | 104.0 | 3.05 |
| rates t1 c29 | native-grouped | 4 | 1600 | 60 | 2/100 | 4 | 1 | 4096/1024 | 76,800/19,200 | 76,800/19,092 | 76,800/19,037 | 0/55 | 0/108 | 0/0 | 0/0 | 10,153.1 | 4.46/452.98 | 1.000/1.000 | 31.29 | 103.2 | 2.65 |
| rates t1 c30 | native-global | 4 | 1600 | 60 | auto/100 | 4 | 1 | 4096/1024 | 76,800/19,200 | 76,800/19,200 | 76,800/19,193 | 0/7 | 0/0 | 0/0 | 0/0 | 10,236.3 | 3.41/134.22 | 1.000/1.000 | 30.90 | 126.5 | 3.34 |
| rates t1 c31 | sqlite-production | 4 | 2000 | 60 | auto/100 | 4 | 1 | 4096/1024 | 96,000/24,000 | 95,942/24,000 | 95,942/24,000 | 0/0 | 58/0 | 0/0 | 0/0 | 12,800.0 | 2.75/9.44 | 1.000/1.000 | 34.09 | 16.5 | 4.00 |
| rates t1 c32 | sqlite-device | 4 | 2000 | 60 | auto/100 | 4 | 1 | 4096/1024 | 96,000/24,000 | 96,000/23,946 | 96,000/23,901 | 0/45 | 0/54 | 0/0 | 0/0 | 12,747.2 | 9.44/335.54 | 1.000/1.000 | 41.25 | 17.7 | 3.95 |
| rates t1 c33 | native-independent | 4 | 2000 | 60 | auto/100 | 4 | 1 | 4096/1024 | 96,000/24,000 | 96,000/22,674 | 96,000/22,585 | 0/89 | 0/1,326 | 0/0 | 0/0 | 12,045.3 | 4.98/503.32 | 1.000/1.000 | 34.14 | 416.4 | 4.33 |
| rates t1 c34 | native-grouped | 4 | 2000 | 60 | 2/100 | 4 | 1 | 4096/1024 | 96,000/24,000 | 96,000/20,462 | 96,000/20,344 | 0/118 | 0/3,538 | 0/0 | 0/0 | 10,850.1 | 3.80/570.43 | 1.000/1.000 | 33.29 | 100.1 | 3.14 |
| rates t1 c35 | native-global | 4 | 2000 | 60 | auto/100 | 4 | 1 | 4096/1024 | 96,000/24,000 | 96,000/24,000 | 96,000/23,987 | 0/13 | 0/0 | 0/0 | 0/0 | 12,793.1 | 2.23/159.38 | 1.000/1.000 | 35.66 | 100.6 | 3.33 |
| rates t1 c36 | sqlite-production | 4 | 2500 | 60 | auto/100 | 4 | 1 | 4096/1024 | 120,000/30,000 | 120,000/30,000 | 120,000/30,000 | 0/0 | 0/0 | 0/0 | 0/0 | 16,000.0 | 0.17/7.08 | 1.000/1.000 | 40.65 | 15.5 | 3.60 |
| rates t1 c37 | sqlite-device | 4 | 2500 | 60 | auto/100 | 4 | 1 | 4096/1024 | 120,000/30,000 | 119,939/25,130 | 119,938/24,990 | 1/140 | 61/4,870 | 0/0 | 0/0 | 13,328.0 | 8.13/419.43 | 1.000/1.000 | 44.04 | 18.0 | 3.64 |
| rates t1 c38 | native-independent | 4 | 2500 | 60 | auto/100 | 4 | 1 | 4096/1024 | 120,000/30,000 | 120,000/23,458 | 120,000/23,316 | 0/142 | 0/6,542 | 0/0 | 0/0 | 12,435.2 | 4.06/536.87 | 1.000/1.000 | 38.45 | 301.9 | 3.37 |
| rates t1 c39 | native-grouped | 4 | 2500 | 60 | 2/100 | 4 | 1 | 4096/1024 | 120,000/30,000 | 120,000/19,806 | 120,000/19,667 | 0/139 | 0/10,194 | 0/0 | 0/0 | 10,489.1 | 2.49/671.09 | 1.000/0.999 | 38.68 | 145.2 | 2.81 |
| rates t1 c40 | native-global | 4 | 2500 | 60 | auto/100 | 4 | 1 | 4096/1024 | 120,000/30,000 | 120,000/29,446 | 120,000/29,374 | 0/72 | 0/554 | 0/0 | 0/0 | 15,666.1 | 2.49/369.10 | 1.000/1.000 | 44.46 | 112.0 | 2.75 |
| refine t1 c1 | native-independent | 4 | 1100 | 60 | auto/100 | 4 | 1 | 4096/1024 | 52,800/13,200 | 52,800/13,200 | 52,800/13,196 | 0/4 | 0/0 | 0/0 | 0/0 | 7,037.9 | 6.55/150.99 | 1.000/1.000 | 24.58 | 96.5 | 3.79 |
| refine t1 c2 | native-grouped | 4 | 1100 | 60 | 2/100 | 4 | 1 | 4096/1024 | 52,800/13,200 | 52,800/13,200 | 52,800/13,197 | 0/3 | 0/0 | 0/0 | 0/0 | 7,038.4 | 3.80/201.33 | 1.000/1.000 | 30.90 | 99.4 | 3.13 |
| refine t1 c3 | native-global | 4 | 1100 | 60 | auto/100 | 4 | 1 | 4096/1024 | 52,800/13,200 | 52,800/13,200 | 52,800/13,195 | 0/5 | 0/0 | 0/0 | 0/0 | 7,037.3 | 3.67/121.63 | 1.000/1.000 | 30.33 | 99.8 | 3.65 |
| refine t1 c4 | native-independent | 4 | 1200 | 60 | auto/100 | 4 | 1 | 4096/1024 | 57,600/14,400 | 57,600/14,400 | 57,600/14,385 | 0/15 | 0/0 | 0/0 | 0/0 | 7,672.0 | 4.98/167.77 | 1.000/1.000 | 26.99 | 92.3 | 2.88 |
| refine t1 c5 | native-grouped | 4 | 1200 | 60 | 2/100 | 4 | 1 | 4096/1024 | 57,600/14,400 | 57,600/14,400 | 57,600/14,395 | 0/5 | 0/0 | 0/0 | 0/0 | 7,677.3 | 3.93/209.72 | 1.000/1.000 | 30.52 | 101.3 | 4.09 |
| refine t1 c6 | native-global | 4 | 1200 | 60 | auto/100 | 4 | 1 | 4096/1024 | 57,600/14,400 | 57,600/14,400 | 57,600/14,398 | 0/2 | 0/0 | 0/0 | 0/0 | 7,678.9 | 3.67/142.61 | 1.000/1.000 | 29.97 | 154.9 | 3.97 |
| refine t1 c7 | native-independent | 4 | 1400 | 60 | auto/100 | 4 | 1 | 4096/1024 | 67,200/16,800 | 67,200/16,800 | 67,200/16,788 | 0/12 | 0/0 | 0/0 | 0/0 | 8,953.6 | 4.46/226.49 | 1.000/1.000 | 30.73 | 98.3 | 3.67 |
| refine t1 c8 | native-grouped | 4 | 1400 | 60 | 2/100 | 4 | 1 | 4096/1024 | 67,200/16,800 | 67,200/16,800 | 67,200/16,786 | 0/14 | 0/0 | 0/0 | 0/0 | 8,952.5 | 4.46/369.10 | 1.000/1.000 | 29.98 | 99.1 | 3.33 |
| refine t1 c9 | native-global | 4 | 1400 | 60 | auto/100 | 4 | 1 | 4096/1024 | 67,200/16,800 | 67,200/16,800 | 67,200/16,796 | 0/4 | 0/0 | 0/0 | 0/0 | 8,957.9 | 4.19/150.99 | 1.000/1.000 | 31.88 | 95.6 | 3.00 |
| refine t1 c10 | native-independent | 4 | 1800 | 60 | auto/100 | 4 | 1 | 4096/1024 | 86,400/21,600 | 86,400/20,887 | 86,400/20,824 | 0/63 | 0/713 | 0/0 | 0/0 | 11,106.1 | 5.24/603.98 | 1.000/1.000 | 32.59 | 129.9 | 2.93 |
| refine t1 c11 | native-grouped | 4 | 1800 | 60 | 2/100 | 4 | 1 | 4096/1024 | 86,400/21,600 | 86,400/18,924 | 86,400/18,800 | 0/124 | 0/2,676 | 0/0 | 0/0 | 10,026.7 | 4.46/637.53 | 1.000/0.999 | 32.76 | 202.9 | 3.89 |
| refine t1 c12 | native-global | 4 | 1800 | 60 | auto/100 | 4 | 1 | 4096/1024 | 86,400/21,600 | 86,400/21,542 | 86,400/21,536 | 0/6 | 0/58 | 0/0 | 0/0 | 11,485.9 | 3.41/301.99 | 1.000/1.000 | 35.23 | 279.3 | 4.02 |
| shards t1 c1 | native-independent | 1 | 1300 | 5 | auto/100 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,278 | 0/22 | 0/0 | 0/0 | 0/0 | 8,179.2 | 1.97/83.89 | 1.000/1.000 | 2.44 | 35.5 | 10.59 † |
| shards t1 c2 | native-global | 1 | 1300 | 5 | auto/100 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,216 | 5,200/1,183 | 0/33 | 0/84 | 0/0 | 0/0 | 7,571.2 | 1.97/209.72 | 1.000/1.000 | 2.72 | 36.3 | 11.33 † |
| shards t1 c3 | native-independent | 2 | 1300 | 5 | auto/100 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,286 | 0/14 | 0/0 | 0/0 | 0/0 | 8,230.4 | 4.46/117.44 | 1.000/1.000 | 3.25 | 52.8 | 11.63 † |
| shards t1 c4 | native-global | 2 | 1300 | 5 | auto/100 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,297 | 0/3 | 0/0 | 0/0 | 0/0 | 8,300.8 | 3.93/167.77 | 1.000/1.000 | 3.60 | 54.8 | 10.15 † |
| shards t1 c5 | native-independent | 4 | 1300 | 5 | auto/100 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,264 | 0/36 | 0/0 | 0/0 | 0/0 | 8,089.6 | 6.03/301.99 | 1.000/0.999 | 2.60 | 71.7 | 9.07 |
| shards t1 c6 | native-global | 4 | 1300 | 5 | auto/100 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,293 | 0/7 | 0/0 | 0/0 | 0/0 | 8,275.2 | 4.06/251.66 | 1.000/1.000 | 2.46 | 72.9 | 8.42 |
| shards t1 c7 | native-grouped-2 | 4 | 1300 | 5 | 2/100 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,274 | 0/26 | 0/0 | 0/0 | 0/0 | 8,153.6 | 5.77/243.27 | 1.000/0.999 | 2.44 | 73.3 | 7.75 |
| shards t1 c8 | native-independent | 8 | 1300 | 5 | auto/100 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,268 | 0/32 | 0/0 | 0/0 | 0/0 | 8,115.2 | 4.72/285.21 | 1.000/0.999 | 4.90 | 160.5 | 7.21 |
| shards t1 c9 | native-global | 8 | 1300 | 5 | auto/100 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,290 | 0/10 | 0/0 | 0/0 | 0/0 | 8,256.0 | 2.49/130.02 | 1.000/1.000 | 2.11 | 91.7 | 6.53 |
| shards t1 c10 | native-grouped-2 | 8 | 1300 | 5 | 2/100 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,252 | 0/48 | 0/0 | 0/0 | 0/0 | 8,012.8 | 3.80/419.43 | 1.000/0.998 | 2.36 | 98.4 | 6.33 |
| shards t1 c11 | native-grouped-4 | 8 | 1300 | 5 | 4/100 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,281 | 0/19 | 0/0 | 0/0 | 0/0 | 8,198.4 | 2.88/226.49 | 1.000/0.999 | 5.90 | 161.4 | 5.98 |
| shards t1 c12 | native-independent | 16 | 1300 | 5 | auto/100 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,296 | 0/4 | 0/0 | 0/0 | 0/0 | 8,294.4 | 3.93/50.33 | 1.000/1.000 | 7.99 | 268.5 | 4.71 |
| shards t1 c13 | native-global | 16 | 1300 | 5 | auto/100 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,298 | 0/2 | 0/0 | 0/0 | 0/0 | 8,307.2 | 2.03/27.26 | 1.000/1.000 | 9.13 | 268.4 | 3.68 |
| shards t1 c14 | native-grouped-2 | 16 | 1300 | 5 | 2/100 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,294 | 0/6 | 0/0 | 0/0 | 0/0 | 8,281.6 | 2.23/96.47 | 1.000/1.000 | 9.11 | 283.6 | 3.43 |
| shards t1 c15 | native-grouped-4 | 16 | 1300 | 5 | 4/100 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,294 | 0/6 | 0/0 | 0/0 | 0/0 | 8,281.6 | 4.19/92.27 | 1.000/1.000 | 8.89 | 272.1 | 2.62 |
| shards t1 c16 | native-grouped-8 | 16 | 1300 | 5 | 8/100 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,195/1,294 | 5/6 | 0/0 | 0/0 | 0/0 | 8,281.6 | 2.49/52.43 | 1.000/1.000 | 8.68 | 270.2 | 2.64 |
| shards t1 c17 | native-independent | 32 | 1300 | 5 | auto/100 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,198/1,294 | 2/6 | 0/0 | 0/0 | 0/0 | 8,281.6 | 5.24/71.30 | 1.000/1.000 | 14.51 | 528.3 | 1.94 |
| shards t1 c18 | native-global | 32 | 1300 | 5 | auto/100 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,199/1,297 | 1/3 | 0/0 | 0/0 | 0/0 | 8,300.8 | 2.36/27.26 | 1.000/1.000 | 2.01 | 154.7 | 1.98 |
| shards t1 c19 | native-grouped-2 | 32 | 1300 | 5 | 2/100 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,295 | 0/5 | 0/0 | 0/0 | 0/0 | 8,288.0 | 3.93/41.94 | 1.000/1.000 | 13.14 | 449.2 | 2.31 |
| shards t1 c20 | native-grouped-4 | 32 | 1300 | 5 | 4/100 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,199/1,295 | 1/5 | 0/0 | 0/0 | 0/0 | 8,288.0 | 4.72/121.63 | 1.000/1.000 | 15.16 | 522.1 | 3.28 |
| shards t1 c21 | native-grouped-8 | 32 | 1300 | 5 | 8/100 | 4 | 1 | 4096/1024 | 5,200/1,300 | 5,200/1,300 | 5,200/1,294 | 0/6 | 0/0 | 0/0 | 0/0 | 8,281.6 | 2.88/75.50 | 1.000/1.000 | 10.25 | 466.8 | 1.99 |
| smoke t1 c1 | sqlite-production | 4 | 400 | 2 | auto/0 | 4 | 1 | 4096/1024 | 640/160 | 640/160 | 640/160 | 0/0 | 0/0 | 0/0 | 0/0 | 2,560.0 | 1.51/6.29 | 1.000/1.000 | 0.70 | 14.5 | 4.58 |
| smoke t1 c2 | sqlite-device | 4 | 400 | 2 | auto/0 | 4 | 1 | 4096/1024 | 640/160 | 640/160 | 640/160 | 0/0 | 0/0 | 0/0 | 0/0 | 2,560.0 | 9.44/20.97 | 1.000/1.000 | 1.10 | 15.0 | 4.57 |
| smoke t1 c3 | native-independent | 4 | 400 | 2 | auto/0 | 4 | 1 | 4096/1024 | 640/160 | 640/160 | 640/160 | 0/0 | 0/0 | 0/0 | 0/0 | 2,560.0 | 4.46/15.20 | 1.000/1.000 | 1.76 | 70.1 | 4.53 |
| smoke t1 c4 | native-grouped | 4 | 400 | 2 | 2/0 | 4 | 1 | 4096/1024 | 640/160 | 640/160 | 640/157 | 0/3 | 0/0 | 0/0 | 0/0 | 2,512.0 | 5.24/117.44 | 1.000/0.998 | 1.71 | 74.6 | 4.81 |
| smoke t1 c5 | native-global | 4 | 400 | 2 | auto/0 | 4 | 1 | 4096/1024 | 640/160 | 640/160 | 640/160 | 0/0 | 0/0 | 0/0 | 0/0 | 2,560.0 | 2.88/13.63 | 1.000/1.000 | 2.13 | 70.2 | 4.31 |
| soak t1 c1 | sqlite-production | 4 | 1300 | 600 | auto/100 | 4 | 1 | 4096/1024 | 624,000/156,000 | 624,000/156,000 | 624,000/156,000 | 0/0 | 0/0 | 0/0 | 0/0 | 8,320.0 | 2.88/12.06 | 1.000/1.000 | 300.45 | 16.7 | 2.68 |
| soak t1 c2 | sqlite-device | 4 | 1300 | 600 | auto/100 | 4 | 1 | 4096/1024 | 624,000/156,000 | 624,000/155,687 | 624,000/155,679 | 0/8 | 0/313 | 0/0 | 0/0 | 8,302.9 | 10.49/335.54 | 1.000/1.000 | 288.08 | 17.8 | 3.62 |
| soak t1 c3 | native-independent | 4 | 1300 | 600 | auto/100 | 4 | 1 | 4096/1024 | 624,000/156,000 | 624,000/155,607 | 624,000/155,601 | 0/6 | 0/393 | 0/0 | 0/0 | 8,298.7 | 4.72/285.21 | 1.000/1.000 | 255.76 | 612.6 | 4.50 |
| soak t1 c4 | native-grouped | 4 | 1300 | 600 | 2/100 | 4 | 1 | 4096/1024 | 624,000/156,000 | 623,968/155,295 | 623,968/155,283 | 0/12 | 32/705 | 0/0 | 0/0 | 8,281.8 | 3.80/469.76 | 1.000/1.000 | 225.29 | 109.9 | 4.28 |
| soak t1 c5 | native-global | 4 | 1300 | 600 | auto/100 | 4 | 1 | 4096/1024 | 624,000/156,000 | 624,000/155,793 | 624,000/155,790 | 0/3 | 0/207 | 0/0 | 0/0 | 8,308.8 | 3.15/243.27 | 1.000/1.000 | 251.38 | 679.2 | 4.35 |

</details>

<details>
<summary>Physical synchronization</summary>

Physical native calls are data files, WAL or shared segment files, manifests and directories. Shared shard-local WAL VFS syncs represent virtual submissions and can share one physical barrier. The native and SQLite call columns are disjoint. SQLite xSync measurements include any catalog work in the process. FULL, NORMAL and DATAONLY are VFS flags. The SQL synchronous PRAGMA is a separate setting.

| Case | Mode | Native txn | Commit barriers | Txn/barrier | Shards/shared barrier | Physical data/WAL/manifest/dir | Virtual shard WAL calls | Physical native total | Native physical calls/txn | SQLite xSync | SQLite FULL/NORMAL/DATAONLY | SQLite sync ms | SQLite errors |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| checkpoint t1 c1 | native-checkpoint-stress | 7,017 | 3,524 | 1.99 | — | 1,750/4,399/0/0 | — | 6,149 | 0.876 | 0 | 0/0/0 | 0.00 | 0 |
| checkpoint t1 c2 | native-checkpoint-stress | 6,721 | 3,379 | 1.99 | — | 1,674/4,216/0/0 | — | 5,890 | 0.876 | 0 | 0/0/0 | 0.00 | 0 |
| checkpoint t1 c3 | native-overflow | 7,800 | 5,904 | 1.32 | — | 134/5,971/0/0 | — | 6,105 | 0.783 | 0 | 0/0/0 | 0.00 | 0 |
| checkpoint t1 c4 | native-global | 0 | 0 | — | — | — | 0 | 0 | — | 0 | 0/0/0 | 0.00 | 0 |
| component-profile t1 c1 | native-independent | 9,600 | 9,380 | 1.02 | — | 162/9,461/0/0 | — | 9,623 | 1.002 | 0 | 0/0/0 | 0.00 | 0 |
| component-profile t1 c2 | native-independent | 9,600 | 9,332 | 1.03 | — | 162/9,413/0/0 | — | 9,575 | 0.997 | 0 | 0/0/0 | 0.00 | 0 |
| component-profile t1 c3 | native-global | 15,600 | 9,322 | 1.67 | 1.57 | 250/9,436/174/348 | 14,793 | 10,208 | 0.654 | 0 | 0/0/0 | 0.00 | 0 |
| component-profile t1 c4 | native-global | 15,600 | 10,201 | 1.53 | 1.46 | 250/10,315/173/346 | 15,027 | 11,084 | 0.711 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c1 | native-grouped | 160 | 160 | 1.00 | 1.00 | 0/160/0/0 | 160 | 160 | 1.000 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c2 | native-global | 160 | 160 | 1.00 | 1.00 | 0/161/1/2 | 160 | 164 | 1.025 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c3 | native-grouped | 160 | 160 | 1.00 | 1.00 | 0/160/0/0 | 160 | 160 | 1.000 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c4 | native-global | 160 | 160 | 1.00 | 1.00 | 0/161/1/2 | 160 | 164 | 1.025 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c5 | native-grouped | 160 | 160 | 1.00 | 1.00 | 0/160/0/0 | 160 | 160 | 1.000 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c6 | native-global | 160 | 160 | 1.00 | 1.00 | 0/161/1/2 | 160 | 164 | 1.025 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c7 | native-grouped | 160 | 160 | 1.00 | 1.00 | 0/160/0/0 | 160 | 160 | 1.000 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c8 | native-global | 160 | 160 | 1.00 | 1.00 | 0/161/1/2 | 160 | 164 | 1.025 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c9 | native-grouped | 160 | 160 | 1.00 | 1.00 | 0/160/0/0 | 160 | 160 | 1.000 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c10 | native-global | 160 | 160 | 1.00 | 1.00 | 0/161/1/2 | 160 | 164 | 1.025 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c11 | native-grouped | 160 | 160 | 1.00 | 1.00 | 0/160/0/0 | 160 | 160 | 1.000 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c12 | native-global | 160 | 159 | 1.01 | 1.01 | 0/160/1/2 | 160 | 163 | 1.019 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c13 | native-grouped | 160 | 160 | 1.00 | 1.00 | 0/160/0/0 | 160 | 160 | 1.000 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c14 | native-global | 160 | 160 | 1.00 | 1.00 | 0/161/1/2 | 160 | 164 | 1.025 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c15 | native-grouped | 160 | 160 | 1.00 | 1.00 | 0/160/0/0 | 160 | 160 | 1.000 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c16 | native-global | 160 | 160 | 1.00 | 1.00 | 0/161/1/2 | 160 | 164 | 1.025 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c17 | native-grouped | 1,300 | 1,081 | 1.20 | 1.00 | 8/1,089/9/18 | 1,085 | 1,124 | 0.865 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c18 | native-global | 1,300 | 922 | 1.41 | 1.36 | 8/929/7/14 | 1,262 | 958 | 0.737 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c19 | native-grouped | 1,300 | 1,094 | 1.19 | 1.00 | 8/1,102/9/18 | 1,102 | 1,137 | 0.875 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c20 | native-global | 1,300 | 315 | 4.13 | 3.01 | 8/322/7/14 | 951 | 351 | 0.270 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c21 | native-grouped | 1,300 | 997 | 1.30 | 1.00 | 8/1,005/9/18 | 1,001 | 1,040 | 0.800 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c22 | native-global | 1,300 | 475 | 2.74 | 2.31 | 8/482/7/14 | 1,103 | 511 | 0.393 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c23 | native-grouped | 1,300 | 1,035 | 1.26 | 1.00 | 8/1,043/9/18 | 1,044 | 1,078 | 0.829 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c24 | native-global | 1,300 | 349 | 3.72 | 2.79 | 8/356/7/14 | 977 | 385 | 0.296 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c25 | native-grouped | 1,300 | 893 | 1.46 | 1.01 | 8/901/9/18 | 909 | 936 | 0.720 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c26 | native-global | 1,300 | 800 | 1.62 | 1.51 | 8/807/7/14 | 1,214 | 836 | 0.643 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c27 | native-grouped | 1,300 | 1,082 | 1.20 | 1.01 | 8/1,090/9/18 | 1,097 | 1,125 | 0.865 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c28 | native-global | 1,300 | 880 | 1.48 | 1.43 | 8/887/7/14 | 1,261 | 916 | 0.705 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c29 | native-grouped | 1,300 | 1,034 | 1.26 | 1.04 | 8/1,042/9/18 | 1,082 | 1,077 | 0.828 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c30 | native-global | 1,300 | 844 | 1.54 | 1.49 | 8/851/7/14 | 1,261 | 880 | 0.677 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c31 | native-grouped | 1,300 | 1,065 | 1.22 | 1.05 | 8/1,073/9/18 | 1,125 | 1,108 | 0.852 | 0 | 0/0/0 | 0.00 | 0 |
| dwell t1 c32 | native-global | 1,300 | 828 | 1.57 | 1.52 | 8/835/7/14 | 1,262 | 864 | 0.665 | 0 | 0/0/0 | 0.00 | 0 |
| fixed-per-shard t1 c1 | native-independent | 200 | 200 | 1.00 | — | 2/201/0/0 | — | 203 | 1.015 | 0 | 0/0/0 | 0.00 | 0 |
| fixed-per-shard t1 c2 | native-global | 200 | 200 | 1.00 | 1.00 | 2/201/2/4 | 201 | 209 | 1.045 | 0 | 0/0/0 | 0.00 | 0 |
| fixed-per-shard t1 c3 | native-independent | 400 | 398 | 1.01 | — | 4/400/0/0 | — | 404 | 1.010 | 0 | 0/0/0 | 0.00 | 0 |
| fixed-per-shard t1 c4 | native-global | 400 | 399 | 1.00 | 1.00 | 4/401/3/6 | 401 | 414 | 1.035 | 0 | 0/0/0 | 0.00 | 0 |
| fixed-per-shard t1 c5 | native-independent | 800 | 784 | 1.02 | — | 8/788/0/0 | — | 796 | 0.995 | 0 | 0/0/0 | 0.00 | 0 |
| fixed-per-shard t1 c6 | native-global | 800 | 761 | 1.05 | 1.03 | 8/766/6/12 | 788 | 792 | 0.990 | 0 | 0/0/0 | 0.00 | 0 |
| fixed-per-shard t1 c7 | native-independent | 1,600 | 1,277 | 1.25 | — | 16/1,285/0/0 | — | 1,301 | 0.813 | 0 | 0/0/0 | 0.00 | 0 |
| fixed-per-shard t1 c8 | native-global | 1,600 | 756 | 2.12 | 1.88 | 16/765/10/20 | 1,427 | 811 | 0.507 | 0 | 0/0/0 | 0.00 | 0 |
| fixed-per-shard t1 c9 | native-independent | 3,200 | 1,867 | 1.71 | — | 32/1,883/0/0 | — | 1,915 | 0.598 | 0 | 0/0/0 | 0.00 | 0 |
| fixed-per-shard t1 c10 | native-global | 3,200 | 817 | 3.92 | 3.45 | 32/835/19/38 | 2,834 | 924 | 0.289 | 0 | 0/0/0 | 0.00 | 0 |
| fixed-per-shard t1 c11 | native-independent | 5,129 | 2,605 | 1.97 | — | 36/2,623/0/0 | — | 2,659 | 0.518 | 0 | 0/0/0 | 0.00 | 0 |
| fixed-per-shard t1 c12 | native-global | 5,658 | 575 | 9.84 | 8.11 | 122/608/35/70 | 4,725 | 835 | 0.148 | 0 | 0/0/0 | 0.00 | 0 |
| fixed-total t1 c1 | native-independent | 1,295 | 702 | 1.84 | — | 20/712/0/0 | — | 732 | 0.565 | 0 | 0/0/0 | 0.00 | 0 |
| fixed-total t1 c2 | native-global | 1,276 | 608 | 2.10 | 1.00 | 16/616/15/30 | 616 | 677 | 0.531 | 0 | 0/0/0 | 0.00 | 0 |
| fixed-total t1 c3 | native-independent | 1,300 | 858 | 1.52 | — | 16/866/0/0 | — | 882 | 0.678 | 0 | 0/0/0 | 0.00 | 0 |
| fixed-total t1 c4 | native-global | 1,300 | 760 | 1.71 | 1.01 | 14/767/12/24 | 772 | 817 | 0.628 | 0 | 0/0/0 | 0.00 | 0 |
| fixed-total t1 c5 | native-independent | 1,300 | 954 | 1.36 | — | 14/961/0/0 | — | 975 | 0.750 | 0 | 0/0/0 | 0.00 | 0 |
| fixed-total t1 c6 | native-global | 1,300 | 853 | 1.52 | 1.32 | 12/861/9/18 | 1,134 | 900 | 0.692 | 0 | 0/0/0 | 0.00 | 0 |
| fixed-total t1 c7 | native-independent | 1,300 | 1,157 | 1.12 | — | 8/1,161/0/0 | — | 1,169 | 0.899 | 0 | 0/0/0 | 0.00 | 0 |
| fixed-total t1 c8 | native-global | 1,300 | 902 | 1.44 | 1.39 | 8/909/7/14 | 1,262 | 938 | 0.722 | 0 | 0/0/0 | 0.00 | 0 |
| fixed-total t1 c9 | native-independent | 1,300 | 1,300 | 1.00 | — | 0/1,300/0/0 | — | 1,300 | 1.000 | 0 | 0/0/0 | 0.00 | 0 |
| fixed-total t1 c10 | native-global | 1,300 | 926 | 1.40 | 1.40 | 0/933/7/14 | 1,300 | 954 | 0.734 | 0 | 0/0/0 | 0.00 | 0 |
| fixed-total t1 c11 | native-independent | 1,300 | 1,300 | 1.00 | — | 0/1,300/0/0 | — | 1,300 | 1.000 | 0 | 0/0/0 | 0.00 | 0 |
| fixed-total t1 c12 | native-global | 1,300 | 882 | 1.47 | 1.47 | 0/889/7/14 | 1,300 | 910 | 0.700 | 0 | 0/0/0 | 0.00 | 0 |
| headline t1 c1 | sqlite-production | — | — | — | — | — | — | — | — | 16,541 | 0/16,541/0 | 16,614.66 | 0 |
| headline t1 c2 | sqlite-device | — | — | — | — | — | — | — | — | 11,255 | 11,255/0/0 | 186,822.08 | 0 |
| headline t1 c3 | native-independent | 15,594 | 10,124 | 1.54 | — | 280/10,264/0/0 | — | 10,544 | 0.676 | 0 | 0/0/0 | 0.00 | 0 |
| headline t1 c4 | native-grouped | 14,989 | 8,275 | 1.81 | 1.00 | 278/8,393/214/428 | 8,421 | 9,313 | 0.621 | 0 | 0/0/0 | 0.00 | 0 |
| headline t1 c5 | native-global | 15,600 | 8,240 | 1.89 | 1.46 | 268/8,365/204/408 | 12,167 | 9,245 | 0.593 | 0 | 0/0/0 | 0.00 | 0 |
| headline t2 c5 | native-global | 15,600 | 9,395 | 1.66 | 1.39 | 270/9,519/207/414 | 13,196 | 10,410 | 0.667 | 0 | 0/0/0 | 0.00 | 0 |
| headline t2 c4 | native-grouped | 15,600 | 10,212 | 1.53 | 1.00 | 292/10,336/223/446 | 10,406 | 11,297 | 0.724 | 0 | 0/0/0 | 0.00 | 0 |
| headline t2 c3 | native-independent | 15,595 | 11,386 | 1.37 | — | 282/11,527/0/0 | — | 11,809 | 0.757 | 0 | 0/0/0 | 0.00 | 0 |
| headline t2 c2 | sqlite-device | — | — | — | — | — | — | — | — | 12,601 | 12,601/0/0 | 168,762.81 | 0 |
| headline t2 c1 | sqlite-production | — | — | — | — | — | — | — | — | 16,648 | 0/16,648/0 | 3,365.92 | 0 |
| long-soak t1 c1 | native-global | 312,000 | 179,925 | 1.73 | 1.62 | 6,024/182,590/4,179/8,358 | 294,921 | 201,151 | 0.645 | 0 | 0/0/0 | 0.00 | 0 |
| qualification t1 c1 | sqlite-production | — | — | — | — | — | — | — | — | 83,157 | 0/83,157/0 | 22,051.64 | 0 |
| qualification t1 c2 | sqlite-device | — | — | — | — | — | — | — | — | 61,477 | 61,477/0/0 | 862,159.83 | 0 |
| qualification t1 c3 | native-independent | 77,628 | 55,960 | 1.39 | — | 1,498/56,709/0/0 | — | 58,207 | 0.750 | 0 | 0/0/0 | 0.00 | 0 |
| qualification t1 c4 | native-grouped | 77,592 | 49,421 | 1.57 | 1.00 | 1,552/50,077/1,187/2,374 | 50,423 | 55,190 | 0.711 | 0 | 0/0/0 | 0.00 | 0 |
| qualification t1 c5 | native-global | 77,955 | 48,519 | 1.61 | 1.36 | 1,442/49,178/1,095/2,190 | 66,685 | 53,905 | 0.691 | 0 | 0/0/0 | 0.00 | 0 |
| rates t1 c1 | sqlite-production | — | — | — | — | — | — | — | — | 2,032 | 0/2,032/0 | 608.01 | 0 |
| rates t1 c2 | sqlite-device | — | — | — | — | — | — | — | — | 2,032 | 2,032/0/0 | 10,138.44 | 0 |
| rates t1 c3 | native-independent | 1,920 | 1,920 | 1.00 | — | 22/1,931/0/0 | — | 1,953 | 1.017 | 0 | 0/0/0 | 0.00 | 0 |
| rates t1 c4 | native-grouped | 1,920 | 1,920 | 1.00 | 1.00 | 22/1,930/16/32 | 1,931 | 2,000 | 1.042 | 0 | 0/0/0 | 0.00 | 0 |
| rates t1 c5 | native-global | 1,920 | 1,920 | 1.00 | 1.00 | 18/1,931/14/28 | 1,929 | 1,991 | 1.037 | 0 | 0/0/0 | 0.00 | 0 |
| rates t1 c6 | sqlite-production | — | — | — | — | — | — | — | — | 5,103 | 0/5,103/0 | 1,127.71 | 0 |
| rates t1 c7 | sqlite-device | — | — | — | — | — | — | — | — | 5,101 | 5,101/0/0 | 25,400.58 | 0 |
| rates t1 c8 | native-independent | 4,800 | 4,794 | 1.00 | — | 70/4,829/0/0 | — | 4,899 | 1.021 | 0 | 0/0/0 | 0.00 | 0 |
| rates t1 c9 | native-grouped | 4,800 | 4,789 | 1.00 | 1.00 | 72/4,821/55/110 | 4,827 | 5,058 | 1.054 | 0 | 0/0/0 | 0.00 | 0 |
| rates t1 c10 | native-global | 4,800 | 4,781 | 1.00 | 1.00 | 66/4,813/51/102 | 4,825 | 5,032 | 1.048 | 0 | 0/0/0 | 0.00 | 0 |
| rates t1 c11 | sqlite-production | — | — | — | — | — | — | — | — | 10,242 | 0/10,242/0 | 3,048.25 | 0 |
| rates t1 c12 | sqlite-device | — | — | — | — | — | — | — | — | 10,046 | 10,046/0/0 | 63,942.28 | 0 |
| rates t1 c13 | native-independent | 9,600 | 9,395 | 1.02 | — | 162/9,476/0/0 | — | 9,638 | 1.004 | 0 | 0/0/0 | 0.00 | 0 |
| rates t1 c14 | native-grouped | 9,600 | 9,239 | 1.04 | 1.00 | 170/9,311/127/254 | 9,332 | 9,862 | 1.027 | 0 | 0/0/0 | 0.00 | 0 |
| rates t1 c15 | native-global | 9,600 | 8,988 | 1.07 | 1.04 | 156/9,060/118/236 | 9,448 | 9,570 | 0.997 | 0 | 0/0/0 | 0.00 | 0 |
| rates t1 c16 | sqlite-production | — | — | — | — | — | — | — | — | 12,788 | 0/12,788/0 | 2,991.78 | 0 |
| rates t1 c17 | sqlite-device | — | — | — | — | — | — | — | — | 11,579 | 11,579/0/0 | 112,416.17 | 0 |
| rates t1 c18 | native-independent | 12,000 | 11,200 | 1.07 | — | 210/11,305/0/0 | — | 11,515 | 0.960 | 0 | 0/0/0 | 0.00 | 0 |
| rates t1 c19 | native-grouped | 12,000 | 10,482 | 1.14 | 1.00 | 216/10,575/167/334 | 10,627 | 11,292 | 0.941 | 0 | 0/0/0 | 0.00 | 0 |
| rates t1 c20 | native-global | 12,000 | 9,958 | 1.21 | 1.13 | 200/10,051/153/306 | 11,362 | 10,710 | 0.892 | 0 | 0/0/0 | 0.00 | 0 |
| rates t1 c21 | sqlite-production | — | — | — | — | — | — | — | — | 16,650 | 0/16,650/0 | 3,451.80 | 0 |
| rates t1 c22 | sqlite-device | — | — | — | — | — | — | — | — | 12,755 | 12,755/0/0 | 163,154.31 | 0 |
| rates t1 c23 | native-independent | 15,600 | 11,542 | 1.35 | — | 278/11,681/0/0 | — | 11,959 | 0.767 | 0 | 0/0/0 | 0.00 | 0 |
| rates t1 c24 | native-grouped | 15,600 | 10,476 | 1.49 | 1.00 | 290/10,600/224/448 | 10,665 | 11,562 | 0.741 | 0 | 0/0/0 | 0.00 | 0 |
| rates t1 c25 | native-global | 15,600 | 9,312 | 1.68 | 1.40 | 270/9,436/205/410 | 13,179 | 10,321 | 0.662 | 0 | 0/0/0 | 0.00 | 0 |
| rates t1 c26 | sqlite-production | — | — | — | — | — | — | — | — | 20,503 | 0/20,503/0 | 3,521.45 | 0 |
| rates t1 c27 | sqlite-device | — | — | — | — | — | — | — | — | 13,273 | 13,273/0/0 | 192,478.80 | 0 |
| rates t1 c28 | native-independent | 19,198 | 11,479 | 1.67 | — | 348/11,653/0/0 | — | 12,001 | 0.625 | 0 | 0/0/0 | 0.00 | 0 |
| rates t1 c29 | native-grouped | 19,092 | 10,055 | 1.90 | 1.00 | 360/10,209/279/558 | 10,253 | 11,406 | 0.597 | 0 | 0/0/0 | 0.00 | 0 |
| rates t1 c30 | native-global | 19,200 | 9,655 | 1.99 | 1.53 | 336/9,810/256/512 | 14,971 | 10,914 | 0.568 | 0 | 0/0/0 | 0.00 | 0 |
| rates t1 c31 | sqlite-production | — | — | — | — | — | — | — | — | 25,544 | 0/25,544/0 | 4,449.49 | 0 |
| rates t1 c32 | sqlite-device | — | — | — | — | — | — | — | — | 13,728 | 13,728/0/0 | 209,770.13 | 0 |
| rates t1 c33 | native-independent | 22,674 | 11,386 | 1.99 | — | 418/11,595/0/0 | — | 12,013 | 0.530 | 0 | 0/0/0 | 0.00 | 0 |
| rates t1 c34 | native-grouped | 20,462 | 10,245 | 2.00 | 1.00 | 388/10,411/303/606 | 10,447 | 11,708 | 0.572 | 0 | 0/0/0 | 0.00 | 0 |
| rates t1 c35 | native-global | 24,000 | 9,476 | 2.53 | 1.69 | 424/9,673/323/646 | 16,230 | 11,066 | 0.461 | 0 | 0/0/0 | 0.00 | 0 |
| rates t1 c36 | sqlite-production | — | — | — | — | — | — | — | — | 31,997 | 0/31,997/0 | 4,679.07 | 0 |
| rates t1 c37 | sqlite-device | — | — | — | — | — | — | — | — | 13,963 | 13,963/0/0 | 215,869.40 | 0 |
| rates t1 c38 | native-independent | 23,458 | 11,731 | 2.00 | — | 434/11,948/0/0 | — | 12,382 | 0.528 | 0 | 0/0/0 | 0.00 | 0 |
| rates t1 c39 | native-grouped | 19,806 | 9,892 | 2.00 | 1.00 | 374/10,052/291/582 | 10,093 | 11,299 | 0.570 | 0 | 0/0/0 | 0.00 | 0 |
| rates t1 c40 | native-global | 29,446 | 8,267 | 3.56 | 1.85 | 526/8,513/404/808 | 15,543 | 10,251 | 0.348 | 0 | 0/0/0 | 0.00 | 0 |
| refine t1 c1 | native-independent | 13,200 | 11,243 | 1.17 | — | 232/11,359/0/0 | — | 11,591 | 0.878 | 0 | 0/0/0 | 0.00 | 0 |
| refine t1 c2 | native-grouped | 13,200 | 10,171 | 1.30 | 1.01 | 242/10,273/186/372 | 10,346 | 11,073 | 0.839 | 0 | 0/0/0 | 0.00 | 0 |
| refine t1 c3 | native-global | 13,200 | 9,222 | 1.43 | 1.27 | 224/9,326/172/344 | 11,831 | 10,066 | 0.763 | 0 | 0/0/0 | 0.00 | 0 |
| refine t1 c4 | native-independent | 14,400 | 10,879 | 1.32 | — | 258/11,008/0/0 | — | 11,266 | 0.782 | 0 | 0/0/0 | 0.00 | 0 |
| refine t1 c5 | native-grouped | 14,400 | 10,044 | 1.43 | 1.01 | 264/10,157/203/406 | 10,230 | 11,030 | 0.766 | 0 | 0/0/0 | 0.00 | 0 |
| refine t1 c6 | native-global | 14,400 | 9,059 | 1.59 | 1.36 | 244/9,173/190/380 | 12,419 | 9,987 | 0.694 | 0 | 0/0/0 | 0.00 | 0 |
| refine t1 c7 | native-independent | 16,800 | 11,134 | 1.51 | — | 302/11,285/0/0 | — | 11,587 | 0.690 | 0 | 0/0/0 | 0.00 | 0 |
| refine t1 c8 | native-grouped | 16,800 | 9,781 | 1.72 | 1.00 | 314/9,915/241/482 | 9,976 | 10,952 | 0.652 | 0 | 0/0/0 | 0.00 | 0 |
| refine t1 c9 | native-global | 16,800 | 8,940 | 1.88 | 1.49 | 290/9,075/222/444 | 13,423 | 10,031 | 0.597 | 0 | 0/0/0 | 0.00 | 0 |
| refine t1 c10 | native-independent | 20,887 | 10,580 | 1.97 | — | 380/10,770/0/0 | — | 11,150 | 0.534 | 0 | 0/0/0 | 0.00 | 0 |
| refine t1 c11 | native-grouped | 18,924 | 9,476 | 2.00 | 1.00 | 356/9,629/280/560 | 9,658 | 10,825 | 0.572 | 0 | 0/0/0 | 0.00 | 0 |
| refine t1 c12 | native-global | 21,542 | 8,575 | 2.51 | 1.68 | 378/8,751/286/572 | 14,575 | 9,987 | 0.464 | 0 | 0/0/0 | 0.00 | 0 |
| shards t1 c1 | native-independent | 1,300 | 672 | 1.93 | — | 20/682/0/0 | — | 702 | 0.540 | 0 | 0/0/0 | 0.00 | 0 |
| shards t1 c2 | native-global | 1,216 | 617 | 1.97 | 1.00 | 16/625/15/30 | 625 | 686 | 0.564 | 0 | 0/0/0 | 0.00 | 0 |
| shards t1 c3 | native-independent | 1,300 | 897 | 1.45 | — | 16/905/0/0 | — | 921 | 0.708 | 0 | 0/0/0 | 0.00 | 0 |
| shards t1 c4 | native-global | 1,300 | 809 | 1.61 | 1.01 | 14/816/12/24 | 823 | 866 | 0.666 | 0 | 0/0/0 | 0.00 | 0 |
| shards t1 c5 | native-independent | 1,300 | 960 | 1.35 | — | 14/967/0/0 | — | 981 | 0.755 | 0 | 0/0/0 | 0.00 | 0 |
| shards t1 c6 | native-global | 1,300 | 792 | 1.64 | 1.38 | 12/800/9/18 | 1,100 | 839 | 0.645 | 0 | 0/0/0 | 0.00 | 0 |
| shards t1 c7 | native-grouped-2 | 1,300 | 882 | 1.47 | 1.00 | 16/889/11/22 | 894 | 938 | 0.722 | 0 | 0/0/0 | 0.00 | 0 |
| shards t1 c8 | native-independent | 1,300 | 1,160 | 1.12 | — | 8/1,164/0/0 | — | 1,172 | 0.902 | 0 | 0/0/0 | 0.00 | 0 |
| shards t1 c9 | native-global | 1,300 | 903 | 1.44 | 1.39 | 8/910/7/14 | 1,260 | 939 | 0.722 | 0 | 0/0/0 | 0.00 | 0 |
| shards t1 c10 | native-grouped-2 | 1,300 | 1,088 | 1.19 | 1.00 | 8/1,096/9/18 | 1,095 | 1,131 | 0.870 | 0 | 0/0/0 | 0.00 | 0 |
| shards t1 c11 | native-grouped-4 | 1,300 | 936 | 1.39 | 1.25 | 8/944/8/16 | 1,175 | 976 | 0.751 | 0 | 0/0/0 | 0.00 | 0 |
| shards t1 c12 | native-independent | 1,300 | 1,254 | 1.04 | — | 0/1,254/0/0 | — | 1,254 | 0.965 | 0 | 0/0/0 | 0.00 | 0 |
| shards t1 c13 | native-global | 1,300 | 924 | 1.41 | 1.40 | 0/931/7/14 | 1,290 | 952 | 0.732 | 0 | 0/0/0 | 0.00 | 0 |
| shards t1 c14 | native-grouped-2 | 1,300 | 1,236 | 1.05 | 1.00 | 0/1,244/8/16 | 1,239 | 1,268 | 0.975 | 0 | 0/0/0 | 0.00 | 0 |
| shards t1 c15 | native-grouped-4 | 1,300 | 1,047 | 1.24 | 1.17 | 0/1,055/8/16 | 1,225 | 1,079 | 0.830 | 0 | 0/0/0 | 0.00 | 0 |
| shards t1 c16 | native-grouped-8 | 1,300 | 979 | 1.33 | 1.30 | 0/985/6/12 | 1,272 | 1,003 | 0.772 | 0 | 0/0/0 | 0.00 | 0 |
| shards t1 c17 | native-independent | 1,300 | 1,282 | 1.01 | — | 0/1,282/0/0 | — | 1,282 | 0.986 | 0 | 0/0/0 | 0.00 | 0 |
| shards t1 c18 | native-global | 1,300 | 953 | 1.36 | 1.36 | 0/960/7/14 | 1,300 | 981 | 0.755 | 0 | 0/0/0 | 0.00 | 0 |
| shards t1 c19 | native-grouped-2 | 1,300 | 1,294 | 1.00 | 1.00 | 0/1,294/0/0 | 1,296 | 1,294 | 0.995 | 0 | 0/0/0 | 0.00 | 0 |
| shards t1 c20 | native-grouped-4 | 1,300 | 1,199 | 1.08 | 1.07 | 0/1,207/8/16 | 1,279 | 1,231 | 0.947 | 0 | 0/0/0 | 0.00 | 0 |
| shards t1 c21 | native-grouped-8 | 1,300 | 1,062 | 1.22 | 1.21 | 0/1,070/8/16 | 1,286 | 1,094 | 0.842 | 0 | 0/0/0 | 0.00 | 0 |
| smoke t1 c1 | sqlite-production | — | — | — | — | — | — | — | — | 164 | 0/164/0 | 14.16 | 0 |
| smoke t1 c2 | sqlite-device | — | — | — | — | — | — | — | — | 164 | 164/0/0 | 795.87 | 0 |
| smoke t1 c3 | native-independent | 160 | 160 | 1.00 | — | 0/160/0/0 | — | 160 | 1.000 | 0 | 0/0/0 | 0.00 | 0 |
| smoke t1 c4 | native-grouped | 160 | 145 | 1.10 | 1.00 | 0/145/0/0 | 145 | 145 | 0.906 | 0 | 0/0/0 | 0.00 | 0 |
| smoke t1 c5 | native-global | 160 | 160 | 1.00 | 1.00 | 0/161/1/2 | 160 | 164 | 1.025 | 0 | 0/0/0 | 0.00 | 0 |
| soak t1 c1 | sqlite-production | — | — | — | — | — | — | — | — | 166,607 | 0/166,607/0 | 42,040.68 | 0 |
| soak t1 c2 | sqlite-device | — | — | — | — | — | — | — | — | 126,749 | 126,749/0/0 | 1,645,528.46 | 0 |
| soak t1 c3 | native-independent | 155,607 | 116,537 | 1.34 | — | 3,036/118,055/0/0 | — | 121,091 | 0.778 | 0 | 0/0/0 | 0.00 | 0 |
| soak t1 c4 | native-grouped | 155,295 | 100,017 | 1.55 | 1.00 | 3,138/101,342/2,412/4,824 | 101,990 | 111,716 | 0.719 | 0 | 0/0/0 | 0.00 | 0 |
| soak t1 c5 | native-global | 155,793 | 95,431 | 1.63 | 1.38 | 2,916/96,762/2,220/4,440 | 132,858 | 106,338 | 0.683 | 0 | 0/0/0 | 0.00 | 0 |

</details>

<details>
<summary>Native append and write amplification</summary>

The numerator measures data-file write bytes and WAL record append bytes over the window and drain. Shared envelope sizes are included in physical record appends. Separate segment initialization and manifest writes fall outside this byte estimate. The denominator is the harness logical payload of completed writes. Document counters report persisted value bytes by record role on the available builds. A zero secondary-index counter in the basic fixture reflects its collection definitions. WAL byte categories describe the physical page format. WAL checksum bytes are already included in the frame metadata column.

| Case | Mode | Harness payload MiB | Data file MiB | WAL append MiB | Write amplification | Leaf/internal/overflow image MiB | Frame metadata MiB | Checksum MiB | Shared envelopes MiB | Data reads/writes/resizes | WAL append calls | WAL append ms | Document record MiB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| checkpoint t1 c1 | native-checkpoint-stress | 89.3 | 669.9 | 801.2 | 16.48 | 591.2/202.1/0.0 | 7.9 | 0.8 | — | 58,511/99,263/0 | 3,524 | 14,487.03 | event_outbox=82.0 / idempotency=0.6 / primary=99.8 / revision=0.2 / secondary_index=0.0 |
| checkpoint t1 c2 | native-checkpoint-stress | 85.5 | 644.7 | 763.0 | 16.46 | 562.0/193.5/0.0 | 7.5 | 0.8 | — | 54,077/94,573/0 | 3,379 | 12,071.06 | event_outbox=78.4 / idempotency=0.6 / primary=95.6 / revision=0.2 / secondary_index=0.0 |
| checkpoint t1 c3 | native-overflow | 488.5 | 747.9 | 948.4 | 3.47 | 171.6/158.3/609.4 | 9.1 | 0.9 | — | 123,646/56,919/0 | 5,904 | 18,251.93 | event_outbox=11.1 / idempotency=0.7 / primary=489.9 / revision=0.2 / secondary_index=0.0 |
| checkpoint t1 c4 | native-global | 0.0 | 0.0 | 0.0 | — | 0.0/0.0/0.0 | 0.0 | 0.0 | 0.0 | 8,246/0/0 | 0 | 0.00 | event_outbox=0.0 / idempotency=0.0 / primary=0.0 / revision=0.0 / secondary_index=0.0 |
| component-profile t1 c1 | native-independent | 122.1 | 851.8 | 1,150.8 | 16.40 | 846.6/292.9/0.0 | 11.3 | 1.1 | — | 85,084/134,973/0 | 9,380 | 6,540.42 | event_outbox=113.3 / idempotency=0.8 / primary=136.5 / revision=0.3 / secondary_index=0.0 |
| component-profile t1 c2 | native-independent | 122.1 | 952.0 | 1,150.8 | 17.22 | 846.6/292.9/0.0 | 11.3 | 1.1 | — | 137,575/163,827/0 | 9,332 | 7,138.43 | event_outbox=113.3 / idempotency=0.8 / primary=136.5 / revision=0.3 / secondary_index=0.0 |
| component-profile t1 c3 | native-global | 198.5 | 1,330.7 | 1,810.4 | 15.83 | 1,333.2/459.0/0.0 | 17.8 | 1.8 | 0.4 | 127,887/202,115/0 | 9,322 | 1,869.04 | event_outbox=183.0 / idempotency=1.3 / primary=221.8 / revision=0.5 / secondary_index=0.0 |
| component-profile t1 c4 | native-global | 198.5 | 1,491.1 | 1,810.4 | 16.63 | 1,333.2/459.0/0.0 | 17.8 | 1.8 | 0.4 | 213,603/247,919/0 | 10,201 | 985.09 | event_outbox=183.0 / idempotency=1.3 / primary=221.8 / revision=0.5 / secondary_index=0.0 |
| dwell t1 c1 | native-grouped | 2.0 | 0.0 | 12.9 | 6.34 | 10.2/2.6/0.0 | 0.1 | 0.0 | 0.0 | 2,348/0/0 | 160 | 25.76 | event_outbox=1.8 / idempotency=0.0 / primary=2.3 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c2 | native-global | 2.0 | 0.0 | 12.9 | 6.34 | 10.2/2.6/0.0 | 0.1 | 0.0 | 0.0 | 2,348/0/0 | 160 | 26.12 | event_outbox=1.8 / idempotency=0.0 / primary=2.3 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c3 | native-grouped | 2.0 | 0.0 | 12.9 | 6.34 | 10.2/2.6/0.0 | 0.1 | 0.0 | 0.0 | 2,348/0/0 | 160 | 31.21 | event_outbox=1.8 / idempotency=0.0 / primary=2.3 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c4 | native-global | 2.0 | 0.0 | 12.9 | 6.34 | 10.2/2.6/0.0 | 0.1 | 0.0 | 0.0 | 2,348/0/0 | 160 | 16.11 | event_outbox=1.8 / idempotency=0.0 / primary=2.3 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c5 | native-grouped | 2.0 | 0.0 | 12.9 | 6.34 | 10.2/2.6/0.0 | 0.1 | 0.0 | 0.0 | 2,348/0/0 | 160 | 325.25 | event_outbox=1.8 / idempotency=0.0 / primary=2.3 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c6 | native-global | 2.0 | 0.0 | 12.9 | 6.34 | 10.2/2.6/0.0 | 0.1 | 0.0 | 0.0 | 2,348/0/0 | 160 | 274.15 | event_outbox=1.8 / idempotency=0.0 / primary=2.3 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c7 | native-grouped | 2.0 | 0.0 | 12.9 | 6.34 | 10.2/2.6/0.0 | 0.1 | 0.0 | 0.0 | 2,348/0/0 | 160 | 184.30 | event_outbox=1.8 / idempotency=0.0 / primary=2.3 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c8 | native-global | 2.0 | 0.0 | 12.9 | 6.34 | 10.2/2.6/0.0 | 0.1 | 0.0 | 0.0 | 2,348/0/0 | 160 | 34.91 | event_outbox=1.8 / idempotency=0.0 / primary=2.3 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c9 | native-grouped | 2.0 | 0.0 | 12.9 | 6.34 | 10.2/2.6/0.0 | 0.1 | 0.0 | 0.0 | 2,348/0/0 | 160 | 32.57 | event_outbox=1.8 / idempotency=0.0 / primary=2.3 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c10 | native-global | 2.0 | 0.0 | 12.9 | 6.34 | 10.2/2.6/0.0 | 0.1 | 0.0 | 0.0 | 2,348/0/0 | 160 | 30.71 | event_outbox=1.8 / idempotency=0.0 / primary=2.3 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c11 | native-grouped | 2.0 | 0.0 | 12.9 | 6.34 | 10.2/2.6/0.0 | 0.1 | 0.0 | 0.0 | 2,348/0/0 | 160 | 16.94 | event_outbox=1.8 / idempotency=0.0 / primary=2.3 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c12 | native-global | 2.0 | 0.0 | 12.9 | 6.34 | 10.2/2.6/0.0 | 0.1 | 0.0 | 0.0 | 2,348/0/0 | 159 | 20.19 | event_outbox=1.8 / idempotency=0.0 / primary=2.3 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c13 | native-grouped | 2.0 | 0.0 | 12.9 | 6.34 | 10.2/2.6/0.0 | 0.1 | 0.0 | 0.0 | 2,348/0/0 | 160 | 138.73 | event_outbox=1.8 / idempotency=0.0 / primary=2.3 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c14 | native-global | 2.0 | 0.0 | 12.9 | 6.34 | 10.2/2.6/0.0 | 0.1 | 0.0 | 0.0 | 2,348/0/0 | 160 | 86.74 | event_outbox=1.8 / idempotency=0.0 / primary=2.3 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c15 | native-grouped | 2.0 | 0.0 | 12.9 | 6.34 | 10.2/2.6/0.0 | 0.1 | 0.0 | 0.0 | 2,348/0/0 | 160 | 71.38 | event_outbox=1.8 / idempotency=0.0 / primary=2.3 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c16 | native-global | 2.0 | 0.0 | 12.9 | 6.34 | 10.2/2.6/0.0 | 0.1 | 0.0 | 0.0 | 2,348/0/0 | 160 | 91.30 | event_outbox=1.8 / idempotency=0.0 / primary=2.3 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c17 | native-grouped | 16.5 | 69.6 | 111.4 | 10.95 | 87.5/22.8/0.0 | 1.1 | 0.1 | 0.0 | 10,743/8,323/0 | 1,081 | 2,151.66 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c18 | native-global | 16.5 | 68.4 | 111.4 | 10.87 | 87.5/22.8/0.0 | 1.1 | 0.1 | 0.0 | 10,743/7,916/0 | 922 | 70.81 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c19 | native-grouped | 16.5 | 69.8 | 111.4 | 10.96 | 87.5/22.8/0.0 | 1.1 | 0.1 | 0.0 | 10,744/8,330/0 | 1,094 | 2,454.90 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c20 | native-global | 16.5 | 71.7 | 111.4 | 11.07 | 87.5/22.8/0.0 | 1.1 | 0.1 | 0.0 | 10,743/8,662/0 | 315 | 263.74 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c21 | native-grouped | 16.5 | 70.6 | 111.4 | 11.00 | 87.5/22.8/0.0 | 1.1 | 0.1 | 0.0 | 10,744/8,536/0 | 997 | 2,753.37 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c22 | native-global | 16.5 | 70.4 | 111.4 | 10.99 | 87.5/22.8/0.0 | 1.1 | 0.1 | 0.0 | 10,743/8,366/0 | 475 | 246.43 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c23 | native-grouped | 16.5 | 69.7 | 111.4 | 10.95 | 87.5/22.8/0.0 | 1.1 | 0.1 | 0.0 | 10,743/8,301/0 | 1,035 | 2,419.85 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c24 | native-global | 16.5 | 72.0 | 111.4 | 11.09 | 87.5/22.8/0.0 | 1.1 | 0.1 | 0.0 | 10,744/8,854/0 | 349 | 283.20 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c25 | native-grouped | 16.5 | 70.4 | 111.4 | 11.00 | 87.5/22.8/0.0 | 1.1 | 0.1 | 0.0 | 10,743/8,639/0 | 893 | 3,386.03 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c26 | native-global | 16.5 | 69.0 | 111.4 | 10.91 | 87.5/22.8/0.0 | 1.1 | 0.1 | 0.0 | 10,744/8,027/0 | 800 | 123.32 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c27 | native-grouped | 16.5 | 69.9 | 111.4 | 10.96 | 87.5/22.8/0.0 | 1.1 | 0.1 | 0.0 | 10,743/8,343/0 | 1,082 | 2,282.16 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c28 | native-global | 16.5 | 68.6 | 111.4 | 10.89 | 87.5/22.8/0.0 | 1.1 | 0.1 | 0.0 | 10,743/7,940/0 | 880 | 99.29 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c29 | native-grouped | 16.5 | 69.5 | 111.4 | 10.94 | 87.5/22.8/0.0 | 1.1 | 0.1 | 0.0 | 10,744/8,264/0 | 1,034 | 2,039.71 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c30 | native-global | 16.5 | 68.5 | 111.4 | 10.88 | 87.5/22.8/0.0 | 1.1 | 0.1 | 0.0 | 10,743/7,925/0 | 844 | 82.19 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c31 | native-grouped | 16.5 | 69.3 | 111.4 | 10.93 | 87.5/22.8/0.0 | 1.1 | 0.1 | 0.0 | 10,743/8,243/0 | 1,065 | 1,626.68 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| dwell t1 c32 | native-global | 16.5 | 68.6 | 111.4 | 10.88 | 87.5/22.8/0.0 | 1.1 | 0.1 | 0.0 | 10,743/7,942/0 | 828 | 96.61 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| fixed-per-shard t1 c1 | native-independent | 2.5 | 10.1 | 17.3 | 10.75 | 13.4/3.7/0.0 | 0.2 | 0.0 | — | 1,488/1,062/0 | 200 | 48.39 | event_outbox=2.2 / idempotency=0.0 / primary=2.8 / revision=0.0 / secondary_index=0.0 |
| fixed-per-shard t1 c2 | native-global | 2.5 | 10.7 | 17.3 | 11.00 | 13.4/3.7/0.0 | 0.2 | 0.0 | 0.0 | 1,488/1,133/0 | 200 | 53.14 | event_outbox=2.2 / idempotency=0.0 / primary=2.8 / revision=0.0 / secondary_index=0.0 |
| fixed-per-shard t1 c3 | native-independent | 5.1 | 20.7 | 35.4 | 11.01 | 27.6/7.4/0.0 | 0.4 | 0.0 | — | 3,047/2,212/0 | 398 | 88.39 | event_outbox=4.5 / idempotency=0.0 / primary=5.7 / revision=0.0 / secondary_index=0.0 |
| fixed-per-shard t1 c4 | native-global | 5.1 | 19.8 | 35.4 | 10.83 | 27.6/7.4/0.0 | 0.4 | 0.0 | 0.0 | 3,048/2,082/0 | 399 | 100.87 | event_outbox=4.5 / idempotency=0.0 / primary=5.7 / revision=0.0 / secondary_index=0.0 |
| fixed-per-shard t1 c5 | native-independent | 10.2 | 40.8 | 69.9 | 10.87 | 54.1/15.0/0.0 | 0.7 | 0.1 | — | 5,999/4,344/0 | 784 | 391.41 | event_outbox=8.9 / idempotency=0.1 / primary=11.4 / revision=0.0 / secondary_index=0.0 |
| fixed-per-shard t1 c6 | native-global | 10.2 | 41.8 | 69.9 | 10.97 | 54.1/15.0/0.0 | 0.7 | 0.1 | 0.0 | 5,998/4,436/0 | 761 | 110.06 | event_outbox=8.9 / idempotency=0.1 / primary=11.4 / revision=0.0 / secondary_index=0.0 |
| fixed-per-shard t1 c7 | native-independent | 20.4 | 86.2 | 139.4 | 11.08 | 108.1/29.9/0.0 | 1.4 | 0.1 | — | 12,011/9,773/0 | 1,277 | 5,049.53 | event_outbox=17.8 / idempotency=0.1 / primary=22.8 / revision=0.0 / secondary_index=0.0 |
| fixed-per-shard t1 c8 | native-global | 20.4 | 84.1 | 139.5 | 10.98 | 108.1/29.9/0.0 | 1.4 | 0.1 | 0.0 | 12,001/9,251/0 | 756 | 124.76 | event_outbox=17.8 / idempotency=0.1 / primary=22.8 / revision=0.0 / secondary_index=0.0 |
| fixed-per-shard t1 c9 | native-independent | 40.7 | 173.2 | 284.6 | 11.24 | 219.9/61.9/0.0 | 2.8 | 0.3 | — | 24,329/20,123/0 | 1,867 | 20,649.13 | event_outbox=35.8 / idempotency=0.3 / primary=45.5 / revision=0.1 / secondary_index=0.0 |
| fixed-per-shard t1 c10 | native-global | 40.7 | 169.0 | 284.6 | 11.14 | 219.9/61.9/0.0 | 2.8 | 0.3 | 0.1 | 24,329/18,565/0 | 817 | 77.51 | event_outbox=35.8 / idempotency=0.3 / primary=45.5 / revision=0.1 / secondary_index=0.0 |
| fixed-per-shard t1 c11 | native-independent | 65.3 | 278.4 | 451.5 | 11.18 | 350.6/96.4/0.0 | 4.5 | 0.5 | — | 45,280/33,978/0 | 2,605 | 66,692.32 | event_outbox=57.5 / idempotency=0.4 / primary=73.0 / revision=0.2 / secondary_index=0.0 |
| fixed-per-shard t1 c12 | native-global | 72.0 | 356.3 | 501.7 | 11.92 | 387.5/109.1/0.0 | 5.0 | 0.5 | 0.1 | 48,667/38,538/0 | 575 | 178.00 | event_outbox=63.4 / idempotency=0.5 / primary=80.6 / revision=0.2 / secondary_index=0.0 |
| fixed-total t1 c1 | native-independent | 16.5 | 98.6 | 139.1 | 14.43 | 103.0/34.7/0.0 | 1.4 | 0.1 | — | 8,970/13,068/0 | 702 | 69.17 | event_outbox=14.9 / idempotency=0.1 / primary=18.4 / revision=0.0 / secondary_index=0.0 |
| fixed-total t1 c2 | native-global | 16.2 | 92.7 | 135.8 | 14.07 | 101.2/33.3/0.0 | 1.3 | 0.1 | 0.0 | 8,798/12,413/0 | 608 | 81.26 | event_outbox=14.7 / idempotency=0.1 / primary=18.1 / revision=0.0 / secondary_index=0.0 |
| fixed-total t1 c3 | native-independent | 16.5 | 81.1 | 121.4 | 12.24 | 91.1/29.1/0.0 | 1.2 | 0.1 | — | 5,678/10,488/0 | 858 | 1,452.52 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| fixed-total t1 c4 | native-global | 16.5 | 80.0 | 121.4 | 12.18 | 91.1/29.1/0.0 | 1.2 | 0.1 | 0.0 | 5,651/10,626/0 | 760 | 161.01 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| fixed-total t1 c5 | native-independent | 16.5 | 77.4 | 116.7 | 11.74 | 88.5/27.0/0.0 | 1.2 | 0.1 | — | 7,420/9,319/0 | 954 | 2,670.32 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| fixed-total t1 c6 | native-global | 16.5 | 75.8 | 116.8 | 11.64 | 88.5/27.0/0.0 | 1.2 | 0.1 | 0.0 | 7,373/9,233/0 | 853 | 116.30 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| fixed-total t1 c7 | native-independent | 16.5 | 67.8 | 111.4 | 10.83 | 87.5/22.8/0.0 | 1.1 | 0.1 | — | 10,743/7,969/0 | 1,157 | 3,983.57 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| fixed-total t1 c8 | native-global | 16.5 | 68.5 | 111.4 | 10.88 | 87.5/22.8/0.0 | 1.1 | 0.1 | 0.0 | 10,743/7,924/0 | 902 | 98.35 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| fixed-total t1 c9 | native-independent | 16.5 | 45.7 | 109.7 | 9.40 | 87.4/21.2/0.0 | 1.1 | 0.1 | — | 13,880/6,706/0 | 1,300 | 5,188.64 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| fixed-total t1 c10 | native-global | 16.5 | 45.9 | 109.7 | 9.41 | 87.4/21.2/0.0 | 1.1 | 0.1 | 0.0 | 13,880/6,706/0 | 926 | 64.18 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| fixed-total t1 c11 | native-independent | 16.5 | 16.6 | 107.6 | 7.51 | 85.6/20.9/0.0 | 1.1 | 0.1 | — | 16,569/2,419/0 | 1,300 | 5,802.86 | event_outbox=14.6 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| fixed-total t1 c12 | native-global | 16.5 | 16.6 | 107.6 | 7.51 | 85.6/20.9/0.0 | 1.1 | 0.1 | 0.0 | 16,569/2,418/0 | 882 | 60.54 | event_outbox=14.6 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| headline t1 c3 | native-independent | 198.4 | 1,418.8 | 1,964.8 | 17.05 | 1,440.8/504.7/0.0 | 19.3 | 2.0 | — | 153,588/216,652/0 | 10,124 | 39,061.89 | event_outbox=186.1 / idempotency=1.3 / primary=221.7 / revision=0.5 / secondary_index=0.0 |
| headline t1 c4 | native-grouped | 190.7 | 1,334.4 | 1,876.8 | 16.84 | 1,380.5/477.6/0.0 | 18.5 | 1.9 | 0.2 | 147,992/201,003/0 | 8,275 | 9,373.25 | event_outbox=178.8 / idempotency=1.3 / primary=213.1 / revision=0.4 / secondary_index=0.0 |
| headline t1 c5 | native-global | 198.5 | 1,457.6 | 1,967.4 | 17.26 | 1,438.1/509.7/0.0 | 19.4 | 2.0 | 0.3 | 152,393/232,220/0 | 8,240 | 1,611.62 | event_outbox=186.2 / idempotency=1.3 / primary=221.8 / revision=0.5 / secondary_index=0.0 |
| headline t2 c5 | native-global | 198.5 | 1,485.6 | 1,966.0 | 17.39 | 1,441.4/504.9/0.0 | 19.3 | 2.0 | 0.3 | 152,510/239,806/0 | 9,395 | 1,444.56 | event_outbox=186.2 / idempotency=1.3 / primary=221.8 / revision=0.5 / secondary_index=0.0 |
| headline t2 c4 | native-grouped | 198.5 | 1,432.8 | 1,965.9 | 17.12 | 1,441.4/504.9/0.0 | 19.3 | 2.0 | 0.3 | 153,560/219,942/0 | 10,212 | 10,723.97 | event_outbox=186.2 / idempotency=1.3 / primary=221.8 / revision=0.5 / secondary_index=0.0 |
| headline t2 c3 | native-independent | 198.4 | 1,450.8 | 1,968.3 | 17.23 | 1,439.4/509.6/0.0 | 19.4 | 2.0 | — | 152,031/225,865/0 | 11,386 | 38,655.53 | event_outbox=186.1 / idempotency=1.3 / primary=221.7 / revision=0.5 / secondary_index=0.0 |
| long-soak t1 c1 | native-global | 3,969.7 | 36,128.0 | 42,245.5 | 19.74 | 30,668.6/11,154.2/0.0 | 414.9 | 42.0 | 7.8 | 5,238,393/6,911,192/0 | 179,925 | 24,942.53 | event_outbox=3,785.8 / idempotency=26.6 / primary=4,436.2 / revision=9.2 / secondary_index=0.0 |
| qualification t1 c3 | native-independent | 987.7 | 7,839.8 | 10,435.8 | 18.50 | 7,589.5/2,743.7/0.0 | 102.5 | 10.4 | — | 868,068/1,289,936/0 | 55,960 | 195,718.91 | event_outbox=939.5 / idempotency=6.6 / primary=1,103.8 / revision=2.3 / secondary_index=0.0 |
| qualification t1 c4 | native-grouped | 987.2 | 7,670.3 | 10,431.3 | 18.34 | 7,585.9/2,741.6/0.0 | 102.5 | 10.4 | 1.3 | 871,522/1,239,611/0 | 49,421 | 50,066.22 | event_outbox=939.0 / idempotency=6.6 / primary=1,103.3 / revision=2.3 / secondary_index=0.0 |
| qualification t1 c5 | native-global | 991.8 | 8,038.1 | 10,459.2 | 18.65 | 7,600.9/2,753.8/0.0 | 102.8 | 10.4 | 1.8 | 863,495/1,388,723/0 | 48,519 | 7,030.97 | event_outbox=943.4 / idempotency=6.6 / primary=1,108.4 / revision=2.3 / secondary_index=0.0 |
| rates t1 c3 | native-independent | 24.4 | 112.2 | 174.9 | 11.75 | 131.3/41.9/0.0 | 1.7 | 0.2 | — | 9,639/13,857/0 | 1,920 | 386.96 | event_outbox=21.4 / idempotency=0.2 / primary=27.3 / revision=0.1 / secondary_index=0.0 |
| rates t1 c4 | native-grouped | 24.4 | 110.7 | 174.9 | 11.69 | 131.3/41.9/0.0 | 1.7 | 0.2 | 0.1 | 9,657/13,696/0 | 1,920 | 411.73 | event_outbox=21.4 / idempotency=0.2 / primary=27.3 / revision=0.1 / secondary_index=0.0 |
| rates t1 c5 | native-global | 24.4 | 110.7 | 174.9 | 11.69 | 131.3/41.9/0.0 | 1.7 | 0.2 | 0.1 | 9,598/14,117/0 | 1,920 | 501.77 | event_outbox=21.4 / idempotency=0.2 / primary=27.3 / revision=0.1 / secondary_index=0.0 |
| rates t1 c8 | native-independent | 61.1 | 359.9 | 506.4 | 14.19 | 376.5/124.9/0.0 | 5.0 | 0.5 | — | 31,787/50,425/0 | 4,794 | 1,249.03 | event_outbox=55.1 / idempotency=0.4 / primary=68.2 / revision=0.1 / secondary_index=0.0 |
| rates t1 c9 | native-grouped | 61.1 | 359.9 | 506.5 | 14.19 | 376.5/124.9/0.0 | 5.0 | 0.5 | 0.1 | 31,619/50,322/0 | 4,789 | 1,311.98 | event_outbox=55.1 / idempotency=0.4 / primary=68.2 / revision=0.1 / secondary_index=0.0 |
| rates t1 c10 | native-global | 61.1 | 359.8 | 506.5 | 14.19 | 376.5/124.9/0.0 | 5.0 | 0.5 | 0.1 | 31,666/50,687/0 | 4,781 | 1,012.46 | event_outbox=55.1 / idempotency=0.4 / primary=68.2 / revision=0.1 / secondary_index=0.0 |
| rates t1 c13 | native-independent | 122.1 | 855.5 | 1,147.5 | 16.40 | 846.6/289.6/0.0 | 11.3 | 1.1 | — | 84,998/136,151/0 | 9,395 | 6,343.78 | event_outbox=113.3 / idempotency=0.8 / primary=136.5 / revision=0.3 / secondary_index=0.0 |
| rates t1 c14 | native-grouped | 122.1 | 852.8 | 1,151.0 | 16.41 | 846.6/292.9/0.0 | 11.3 | 1.1 | 0.2 | 84,869/133,861/0 | 9,239 | 5,333.96 | event_outbox=113.3 / idempotency=0.8 / primary=136.5 / revision=0.3 / secondary_index=0.0 |
| rates t1 c15 | native-global | 122.1 | 855.2 | 1,151.0 | 16.42 | 846.6/292.9/0.0 | 11.3 | 1.1 | 0.3 | 84,805/135,590/0 | 8,988 | 1,783.84 | event_outbox=113.3 / idempotency=0.8 / primary=136.5 / revision=0.3 / secondary_index=0.0 |
| rates t1 c18 | native-independent | 152.7 | 1,106.0 | 1,477.1 | 16.92 | 1,084.6/377.9/0.0 | 14.5 | 1.5 | — | 112,197/178,821/0 | 11,200 | 18,123.46 | event_outbox=142.5 / idempotency=1.0 / primary=170.6 / revision=0.4 / secondary_index=0.0 |
| rates t1 c19 | native-grouped | 152.7 | 1,103.2 | 1,477.4 | 16.90 | 1,084.6/377.9/0.0 | 14.5 | 1.5 | 0.3 | 111,953/175,163/0 | 10,482 | 10,944.55 | event_outbox=142.5 / idempotency=1.0 / primary=170.6 / revision=0.4 / secondary_index=0.0 |
| rates t1 c20 | native-global | 152.7 | 1,106.9 | 1,477.4 | 16.93 | 1,084.6/377.9/0.0 | 14.5 | 1.5 | 0.3 | 112,128/179,846/0 | 9,958 | 1,618.87 | event_outbox=142.5 / idempotency=1.0 / primary=170.6 / revision=0.4 / secondary_index=0.0 |
| rates t1 c23 | native-independent | 198.5 | 1,465.0 | 1,960.5 | 17.26 | 1,441.4/499.8/0.0 | 19.3 | 2.0 | — | 152,605/229,193/0 | 11,542 | 39,121.47 | event_outbox=186.2 / idempotency=1.3 / primary=221.8 / revision=0.5 / secondary_index=0.0 |
| rates t1 c24 | native-grouped | 198.5 | 1,440.6 | 1,965.9 | 17.16 | 1,441.4/504.9/0.0 | 19.3 | 2.0 | 0.3 | 153,439/221,830/0 | 10,476 | 11,598.49 | event_outbox=186.2 / idempotency=1.3 / primary=221.8 / revision=0.5 / secondary_index=0.0 |
| rates t1 c25 | native-global | 198.5 | 1,486.1 | 1,966.0 | 17.39 | 1,441.4/504.9/0.0 | 19.3 | 2.0 | 0.3 | 152,503/238,978/0 | 9,312 | 1,648.36 | event_outbox=186.2 / idempotency=1.3 / primary=221.8 / revision=0.5 / secondary_index=0.0 |
| rates t1 c28 | native-independent | 244.3 | 1,760.7 | 2,456.6 | 17.27 | 1,797.8/634.6/0.0 | 24.2 | 2.4 | — | 195,255/273,063/0 | 11,479 | 46,654.94 | event_outbox=229.9 / idempotency=1.6 / primary=273.0 / revision=0.6 / secondary_index=0.0 |
| rates t1 c29 | native-grouped | 242.9 | 1,715.3 | 2,442.5 | 17.12 | 1,787.4/630.8/0.0 | 24.0 | 2.4 | 0.3 | 195,577/264,359/0 | 10,055 | 9,494.39 | event_outbox=228.6 / idempotency=1.6 / primary=271.5 / revision=0.6 / secondary_index=0.0 |
| rates t1 c30 | native-global | 244.3 | 1,851.8 | 2,457.2 | 17.64 | 1,798.0/634.6/0.0 | 24.2 | 2.4 | 0.4 | 193,421/297,904/0 | 9,655 | 1,537.33 | event_outbox=229.9 / idempotency=1.6 / primary=273.0 / revision=0.6 / secondary_index=0.0 |
| rates t1 c33 | native-independent | 288.5 | 2,061.1 | 2,933.7 | 17.31 | 2,142.1/762.8/0.0 | 28.8 | 2.9 | — | 237,967/315,716/0 | 11,386 | 49,340.92 | event_outbox=272.1 / idempotency=1.9 / primary=322.4 / revision=0.7 / secondary_index=0.0 |
| rates t1 c34 | native-grouped | 260.3 | 1,843.8 | 2,637.9 | 17.21 | 1,923.3/688.5/0.0 | 25.9 | 2.6 | 0.3 | 214,215/278,768/0 | 10,245 | 8,623.20 | event_outbox=245.2 / idempotency=1.7 / primary=290.9 / revision=0.6 / secondary_index=0.0 |
| rates t1 c35 | native-global | 305.4 | 2,288.8 | 3,107.0 | 17.67 | 2,273.7/802.4/0.0 | 30.5 | 3.1 | 0.4 | 249,593/362,677/0 | 9,476 | 1,137.88 | event_outbox=288.2 / idempotency=2.0 / primary=341.2 / revision=0.7 / secondary_index=0.0 |
| rates t1 c38 | native-independent | 298.5 | 2,133.4 | 3,047.0 | 17.36 | 2,219.5/797.5/0.0 | 30.0 | 3.0 | — | 250,983/322,954/0 | 11,731 | 48,655.38 | event_outbox=281.6 / idempotency=2.0 / primary=333.5 / revision=0.7 / secondary_index=0.0 |
| rates t1 c39 | native-grouped | 252.0 | 1,784.9 | 2,548.2 | 17.20 | 1,858.1/664.8/0.0 | 25.1 | 2.5 | 0.3 | 211,115/262,553/0 | 9,892 | 6,520.56 | event_outbox=237.3 / idempotency=1.7 / primary=281.6 / revision=0.6 / secondary_index=0.0 |
| rates t1 c40 | native-global | 374.6 | 2,727.4 | 3,857.9 | 17.58 | 2,817.2/1,002.4/0.0 | 37.9 | 3.8 | 0.4 | 315,620/429,740/0 | 8,267 | 911.33 | event_outbox=354.3 / idempotency=2.5 / primary=418.7 / revision=0.9 / secondary_index=0.0 |
| refine t1 c1 | native-independent | 167.9 | 1,229.1 | 1,640.1 | 17.08 | 1,203.6/420.3/0.0 | 16.1 | 1.6 | — | 125,346/195,479/0 | 11,243 | 28,187.18 | event_outbox=157.0 / idempotency=1.1 / primary=187.7 / revision=0.4 / secondary_index=0.0 |
| refine t1 c2 | native-grouped | 167.9 | 1,217.3 | 1,640.3 | 17.02 | 1,203.6/420.3/0.0 | 16.1 | 1.6 | 0.3 | 125,368/188,848/0 | 10,171 | 11,218.14 | event_outbox=157.0 / idempotency=1.1 / primary=187.7 / revision=0.4 / secondary_index=0.0 |
| refine t1 c3 | native-global | 167.9 | 1,234.4 | 1,640.4 | 17.12 | 1,203.6/420.3/0.0 | 16.1 | 1.6 | 0.3 | 125,303/198,687/0 | 9,222 | 1,952.40 | event_outbox=157.0 / idempotency=1.1 / primary=187.7 / revision=0.4 / secondary_index=0.0 |
| refine t1 c4 | native-independent | 183.2 | 1,340.5 | 1,802.5 | 17.15 | 1,322.4/462.3/0.0 | 17.7 | 1.8 | — | 139,199/208,561/0 | 10,879 | 36,249.14 | event_outbox=171.6 / idempotency=1.2 / primary=204.8 / revision=0.4 / secondary_index=0.0 |
| refine t1 c5 | native-grouped | 183.2 | 1,322.3 | 1,797.7 | 17.03 | 1,322.4/457.3/0.0 | 17.7 | 1.8 | 0.3 | 139,484/203,288/0 | 10,044 | 10,267.13 | event_outbox=171.6 / idempotency=1.2 / primary=204.8 / revision=0.4 / secondary_index=0.0 |
| refine t1 c6 | native-global | 183.2 | 1,357.6 | 1,802.8 | 17.25 | 1,322.4/462.3/0.0 | 17.7 | 1.8 | 0.3 | 138,955/218,719/0 | 9,059 | 1,844.53 | event_outbox=171.6 / idempotency=1.2 / primary=204.8 / revision=0.4 / secondary_index=0.0 |
| refine t1 c7 | native-independent | 213.8 | 1,555.4 | 2,129.2 | 17.24 | 1,560.2/548.1/0.0 | 20.9 | 2.1 | — | 167,303/239,853/0 | 11,134 | 41,068.06 | event_outbox=200.8 / idempotency=1.4 / primary=238.9 / revision=0.5 / secondary_index=0.0 |
| refine t1 c8 | native-grouped | 213.8 | 1,521.7 | 2,129.5 | 17.08 | 1,560.2/548.1/0.0 | 20.9 | 2.1 | 0.3 | 167,987/231,482/0 | 9,781 | 9,158.68 | event_outbox=200.8 / idempotency=1.4 / primary=238.9 / revision=0.5 / secondary_index=0.0 |
| refine t1 c9 | native-global | 213.8 | 1,602.8 | 2,129.6 | 17.46 | 1,560.2/548.1/0.0 | 20.9 | 2.1 | 0.4 | 166,153/256,972/0 | 8,940 | 1,760.17 | event_outbox=200.8 / idempotency=1.4 / primary=238.9 / revision=0.5 / secondary_index=0.0 |
| refine t1 c10 | native-independent | 265.8 | 1,876.4 | 2,686.8 | 17.17 | 1,965.0/695.3/0.0 | 26.4 | 2.7 | — | 216,748/293,384/0 | 10,580 | 47,578.81 | event_outbox=250.4 / idempotency=1.8 / primary=297.0 / revision=0.6 / secondary_index=0.0 |
| refine t1 c11 | native-grouped | 240.8 | 1,693.1 | 2,425.1 | 17.10 | 1,770.7/630.3/0.0 | 23.8 | 2.4 | 0.3 | 195,617/253,522/0 | 9,476 | 8,114.95 | event_outbox=226.5 / idempotency=1.6 / primary=269.1 / revision=0.6 / secondary_index=0.0 |
| refine t1 c12 | native-global | 274.1 | 2,046.1 | 2,771.6 | 17.58 | 2,030.2/713.8/0.0 | 27.3 | 2.8 | 0.4 | 221,168/323,349/0 | 8,575 | 1,413.33 | event_outbox=258.3 / idempotency=1.8 / primary=306.3 / revision=0.6 / secondary_index=0.0 |
| shards t1 c1 | native-independent | 16.5 | 96.0 | 139.8 | 14.25 | 103.5/34.9/0.0 | 1.4 | 0.1 | — | 9,316/12,783/0 | 672 | 79.33 | event_outbox=15.0 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| shards t1 c2 | native-global | 15.5 | 87.6 | 127.9 | 13.93 | 95.3/31.4/0.0 | 1.3 | 0.1 | 0.0 | 8,299/11,798/0 | 617 | 85.79 | event_outbox=14.0 / idempotency=0.1 / primary=17.3 / revision=0.0 / secondary_index=0.0 |
| shards t1 c3 | native-independent | 16.5 | 80.9 | 121.4 | 12.23 | 91.1/29.1/0.0 | 1.2 | 0.1 | — | 5,714/10,473/0 | 897 | 1,625.86 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| shards t1 c4 | native-global | 16.5 | 80.0 | 121.4 | 12.18 | 91.1/29.1/0.0 | 1.2 | 0.1 | 0.0 | 5,797/10,680/0 | 809 | 160.18 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| shards t1 c5 | native-independent | 16.5 | 77.2 | 116.7 | 11.73 | 88.5/27.0/0.0 | 1.2 | 0.1 | — | 7,403/9,351/0 | 960 | 3,014.97 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| shards t1 c6 | native-global | 16.5 | 75.8 | 116.8 | 11.64 | 88.5/27.0/0.0 | 1.2 | 0.1 | 0.0 | 7,377/9,226/0 | 792 | 120.34 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| shards t1 c7 | native-grouped-2 | 16.5 | 77.5 | 116.7 | 11.75 | 88.5/27.0/0.0 | 1.2 | 0.1 | 0.0 | 7,437/9,191/0 | 882 | 822.75 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| shards t1 c8 | native-independent | 16.5 | 67.6 | 111.4 | 10.82 | 87.5/22.8/0.0 | 1.1 | 0.1 | — | 10,743/7,896/0 | 1,160 | 4,109.66 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| shards t1 c9 | native-global | 16.5 | 68.6 | 111.4 | 10.89 | 87.5/22.8/0.0 | 1.1 | 0.1 | 0.0 | 10,743/7,930/0 | 903 | 97.11 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| shards t1 c10 | native-grouped-2 | 16.5 | 69.9 | 111.4 | 10.96 | 87.5/22.8/0.0 | 1.1 | 0.1 | 0.0 | 10,743/8,365/0 | 1,088 | 2,333.75 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| shards t1 c11 | native-grouped-4 | 16.5 | 68.2 | 111.4 | 10.86 | 87.5/22.8/0.0 | 1.1 | 0.1 | 0.0 | 10,743/8,014/0 | 936 | 716.70 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| shards t1 c12 | native-independent | 16.5 | 45.8 | 109.7 | 9.40 | 87.4/21.2/0.0 | 1.1 | 0.1 | — | 13,880/6,736/0 | 1,254 | 5,387.63 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| shards t1 c13 | native-global | 16.5 | 45.8 | 109.7 | 9.40 | 87.4/21.2/0.0 | 1.1 | 0.1 | 0.0 | 13,880/6,696/0 | 924 | 61.79 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| shards t1 c14 | native-grouped-2 | 16.5 | 46.5 | 109.7 | 9.44 | 87.4/21.2/0.0 | 1.1 | 0.1 | 0.0 | 13,880/6,869/0 | 1,236 | 3,852.34 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| shards t1 c15 | native-grouped-4 | 16.5 | 46.6 | 109.7 | 9.45 | 87.4/21.2/0.0 | 1.1 | 0.1 | 0.0 | 13,880/6,868/0 | 1,047 | 2,012.03 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| shards t1 c16 | native-grouped-8 | 16.5 | 45.8 | 109.7 | 9.40 | 87.4/21.2/0.0 | 1.1 | 0.1 | 0.0 | 13,880/6,714/0 | 979 | 650.86 | event_outbox=14.5 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| shards t1 c17 | native-independent | 16.5 | 16.6 | 107.6 | 7.51 | 85.6/20.9/0.0 | 1.1 | 0.1 | — | 16,569/2,417/0 | 1,282 | 7,127.18 | event_outbox=14.6 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| shards t1 c18 | native-global | 16.5 | 16.6 | 107.6 | 7.51 | 85.6/20.9/0.0 | 1.1 | 0.1 | 0.0 | 16,569/2,418/0 | 953 | 67.98 | event_outbox=14.6 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| shards t1 c19 | native-grouped-2 | 16.5 | 16.6 | 107.6 | 7.51 | 85.6/20.9/0.0 | 1.1 | 0.1 | 0.0 | 16,569/2,419/0 | 1,294 | 4,774.74 | event_outbox=14.6 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| shards t1 c20 | native-grouped-4 | 16.5 | 16.6 | 107.6 | 7.51 | 85.6/20.9/0.0 | 1.1 | 0.1 | 0.0 | 16,569/2,421/0 | 1,199 | 4,491.01 | event_outbox=14.6 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| shards t1 c21 | native-grouped-8 | 16.5 | 16.6 | 107.6 | 7.51 | 85.6/20.9/0.0 | 1.1 | 0.1 | 0.0 | 16,569/2,415/0 | 1,062 | 2,213.33 | event_outbox=14.6 / idempotency=0.1 / primary=18.5 / revision=0.0 / secondary_index=0.0 |
| smoke t1 c3 | native-independent | 2.0 | 1.9 | 13.1 | 7.36 | 10.4/2.6/0.0 | 0.1 | 0.0 | — | 2,041/266/0 | 160 | 30.60 | — |
| smoke t1 c4 | native-grouped | 2.0 | 1.9 | 13.1 | 7.36 | 10.4/2.6/0.0 | 0.1 | 0.0 | 0.0 | 2,041/271/0 | 145 | 475.04 | — |
| smoke t1 c5 | native-global | 2.0 | 1.9 | 13.1 | 7.36 | 10.4/2.6/0.0 | 0.1 | 0.0 | 0.0 | 2,042/266/0 | 160 | 31.60 | — |
| soak t1 c3 | native-independent | 1,979.8 | 15,989.4 | 21,089.7 | 18.73 | 15,319.2/5,563.3/0.0 | 207.2 | 21.0 | — | 1,765,017/2,662,906/0 | 116,537 | 388,496.15 | event_outbox=1,888.2 / idempotency=13.2 / primary=2,212.5 / revision=4.6 / secondary_index=0.0 |
| soak t1 c4 | native-grouped | 1,975.9 | 15,539.9 | 21,049.7 | 18.52 | 15,288.3/5,551.9/0.0 | 206.8 | 20.9 | 2.7 | 1,772,914/2,532,533/0 | 100,017 | 99,832.63 | event_outbox=1,884.4 / idempotency=13.2 / primary=2,208.1 / revision=4.6 / secondary_index=0.0 |
| soak t1 c5 | native-global | 1,982.2 | 16,270.8 | 21,118.8 | 18.86 | 15,337.7/5,570.2/0.0 | 207.4 | 21.0 | 3.5 | 1,759,246/2,821,658/0 | 95,431 | 14,498.10 | event_outbox=1,890.4 / idempotency=13.2 / primary=2,215.2 / revision=4.6 / secondary_index=0.0 |

</details>

<details>
<summary>Shared grouping and dwell</summary>

A domain can coalesce independent per-shard submissions into one physical WAL sync. Group widths count successful barriers. Measured dwell bucket upper bounds in µs are 0, 25, 50, 100, 250, 500, 1,000 and 2,000, then overflow. Dwell and queue metrics record attempts, including rejected groups. Time summed across domains and submissions can exceed wall time.

| Case | Mode | Req/s | Configured dwell µs | Barriers | Observed width:barriers | Mean dwell µs | Dwell buckets | Queue ms | Framing ms | Sync ms | Rejected | Failed |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| checkpoint t1 c4 | native-global | 1300 | 100 | 0 | — | — | 0/0/0/0/0/0/0/0/0 | 0.00 | 0.00 | 0.00 | 0 | 0 |
| component-profile t1 c3 | native-global | 1300 | 100 | 9,322 | 1:5141/2:3316/3:648/4:155/5:45/6:13/7:4 | 14.8 | 0/8390/17/75/803/18/13/6/0 | 59,034.04 | 1,306.59 | 51,729.05 | 0 | 0 |
| component-profile t1 c4 | native-global | 1300 | 100 | 10,201 | 1:6348/2:3250/3:424/4:124/5:46/6:7/7:2 | 14.2 | 0/9108/8/42/1035/5/1/0/2 | 55,701.84 | 712.76 | 54,068.86 | 0 | 0 |
| dwell t1 c1 | native-grouped | 160 | 0 | 160 | 1:160 | 1.6 | 0/160/0/0/0/0/0/0/0 | 3.24 | 10.24 | 788.04 | 0 | 0 |
| dwell t1 c2 | native-global | 160 | 0 | 160 | 1:160 | 2.4 | 0/159/0/0/1/0/0/0/0 | 5.60 | 10.27 | 790.16 | 0 | 0 |
| dwell t1 c3 | native-grouped | 160 | 25 | 160 | 1:160 | 17.7 | 0/135/24/0/1/0/0/0/0 | 5.46 | 9.59 | 779.24 | 0 | 0 |
| dwell t1 c4 | native-global | 160 | 25 | 160 | 1:160 | 22.2 | 0/89/71/0/0/0/0/0/0 | 5.41 | 7.16 | 835.24 | 0 | 0 |
| dwell t1 c5 | native-grouped | 160 | 50 | 160 | 1:160 | 59.8 | 0/28/7/120/3/1/0/1/0 | 73.64 | 5.62 | 1,362.01 | 0 | 0 |
| dwell t1 c6 | native-global | 160 | 50 | 160 | 1:160 | 77.9 | 0/21/11/118/5/1/2/2/0 | 119.39 | 6.73 | 1,133.64 | 0 | 0 |
| dwell t1 c7 | native-grouped | 160 | 100 | 160 | 1:160 | 111.6 | 0/2/0/18/140/0/0/0/0 | 21.65 | 12.16 | 1,018.41 | 0 | 0 |
| dwell t1 c8 | native-global | 160 | 100 | 160 | 1:160 | 131.8 | 0/0/0/18/140/0/1/0/1 | 24.13 | 16.77 | 816.43 | 0 | 0 |
| dwell t1 c9 | native-grouped | 160 | 250 | 160 | 1:160 | 302.8 | 0/0/0/0/2/158/0/0/0 | 51.45 | 11.77 | 790.41 | 0 | 0 |
| dwell t1 c10 | native-global | 160 | 250 | 160 | 1:160 | 305.5 | 0/0/0/0/2/158/0/0/0 | 51.79 | 12.31 | 782.26 | 0 | 0 |
| dwell t1 c11 | native-grouped | 160 | 500 | 160 | 1:160 | 595.3 | 0/13/0/0/0/7/135/5/0 | 125.66 | 6.12 | 1,567.55 | 0 | 0 |
| dwell t1 c12 | native-global | 160 | 500 | 159 | 1:158/2:1 | 556.7 | 0/22/1/0/0/10/122/3/1 | 187.94 | 6.36 | 1,349.59 | 0 | 0 |
| dwell t1 c13 | native-grouped | 160 | 1000 | 160 | 1:160 | 1,268.3 | 0/0/0/0/0/0/0/159/1 | 205.34 | 8.81 | 957.20 | 0 | 0 |
| dwell t1 c14 | native-global | 160 | 1000 | 160 | 1:160 | 1,284.9 | 0/0/0/0/0/1/0/156/3 | 209.23 | 10.54 | 924.59 | 0 | 0 |
| dwell t1 c15 | native-grouped | 160 | 2000 | 160 | 1:160 | 2,511.0 | 0/0/0/0/0/0/0/1/159 | 405.04 | 10.94 | 905.93 | 0 | 0 |
| dwell t1 c16 | native-global | 160 | 2000 | 160 | 1:160 | 2,514.8 | 0/0/0/0/0/0/0/2/158 | 407.46 | 13.82 | 986.33 | 0 | 0 |
| dwell t1 c17 | native-grouped | 1300 | 0 | 1,081 | 1:1081 | 0.5 | 0/1081/0/0/0/0/0/0/0 | 6,339.10 | 69.63 | 13,506.28 | 0 | 0 |
| dwell t1 c18 | native-global | 1300 | 0 | 922 | 1:622/2:270/3:25/4:4/5:1 | 0.6 | 0/921/1/0/0/0/0/0/0 | 4,517.56 | 51.71 | 4,715.15 | 0 | 0 |
| dwell t1 c19 | native-grouped | 1300 | 25 | 1,094 | 1:1090/2:4 | 13.5 | 0/732/356/3/1/1/1/0/0 | 6,195.56 | 59.18 | 13,015.05 | 0 | 0 |
| dwell t1 c20 | native-global | 1300 | 25 | 315 | 1:37/2:83/3:94/4:52/5:40/6:9 | 2.1 | 0/312/3/0/0/0/0/0/0 | 12,298.65 | 60.61 | 4,406.53 | 0 | 0 |
| dwell t1 c21 | native-grouped | 1300 | 50 | 997 | 1:997 | 21.3 | 0/641/23/331/2/0/0/0/0 | 9,007.05 | 54.88 | 14,695.78 | 0 | 0 |
| dwell t1 c22 | native-global | 1300 | 50 | 475 | 1:143/2:139/3:118/4:55/5:16/6:4 | 5.0 | 0/439/6/30/0/0/0/0/0 | 9,285.02 | 54.93 | 4,401.75 | 0 | 0 |
| dwell t1 c23 | native-grouped | 1300 | 100 | 1,035 | 1:1030/2:5 | 51.3 | 0/601/3/6/424/1/0/0/0 | 7,397.11 | 62.16 | 13,870.73 | 0 | 0 |
| dwell t1 c24 | native-global | 1300 | 100 | 349 | 1:68/2:80/3:95/4:72/5:32/6:2 | 5.8 | 0/337/0/2/10/0/0/0/0 | 11,706.96 | 78.91 | 4,256.77 | 0 | 0 |
| dwell t1 c25 | native-grouped | 1300 | 250 | 893 | 1:881/2:12 | 92.7 | 0/622/0/3/4/264/0/0/0 | 11,522.16 | 35.39 | 13,872.46 | 0 | 0 |
| dwell t1 c26 | native-global | 1300 | 250 | 800 | 1:477/2:253/3:57/4:9/5:4 | 41.0 | 0/699/1/0/2/97/0/0/1 | 5,158.48 | 60.15 | 4,614.78 | 0 | 0 |
| dwell t1 c27 | native-grouped | 1300 | 500 | 1,082 | 1:1071/2:11 | 303.2 | 0/541/2/2/4/13/519/1/0 | 6,130.07 | 69.22 | 12,769.42 | 0 | 0 |
| dwell t1 c28 | native-global | 1300 | 500 | 880 | 1:545/2:304/3:26/5:4/6:1 | 71.5 | 0/771/1/0/0/5/102/1/0 | 4,461.70 | 62.30 | 4,567.21 | 0 | 0 |
| dwell t1 c29 | native-grouped | 1300 | 1000 | 1,034 | 1:990/2:44 | 585.0 | 0/515/1/3/9/14/17/475/0 | 6,643.46 | 59.45 | 13,299.17 | 0 | 0 |
| dwell t1 c30 | native-global | 1300 | 1000 | 844 | 1:470/2:341/3:28/4:4/5:1 | 199.7 | 0/681/0/1/5/13/13/131/0 | 4,292.61 | 51.81 | 4,474.51 | 0 | 0 |
| dwell t1 c31 | native-grouped | 1300 | 2000 | 1,065 | 1:1009/2:56 | 1,303.8 | 0/457/1/6/5/7/19/26/544 | 6,010.29 | 69.55 | 12,107.54 | 0 | 0 |
| dwell t1 c32 | native-global | 1300 | 2000 | 828 | 1:447/2:334/3:46/5:1 | 427.1 | 0/645/1/4/6/3/11/21/137 | 4,138.94 | 69.97 | 4,270.37 | 0 | 0 |
| fixed-per-shard t1 c2 | native-global | 200 | 100 | 200 | 1:200 | 1.2 | 0/200/0/0/0/0/0/0/0 | 4.34 | 27.10 | 990.95 | 0 | 0 |
| fixed-per-shard t1 c4 | native-global | 400 | 100 | 399 | 1:399 | 113.3 | 0/18/2/19/356/4/0/0/0 | 112.92 | 44.01 | 1,944.13 | 0 | 0 |
| fixed-per-shard t1 c6 | native-global | 800 | 100 | 761 | 1:739/2:21/3:1 | 102.5 | 0/192/1/12/544/8/2/1/1 | 781.10 | 54.69 | 3,943.31 | 0 | 0 |
| fixed-per-shard t1 c8 | native-global | 1600 | 100 | 756 | 1:291/2:309/3:126/4:20/5:8/6:2 | 9.6 | 0/700/1/1/54/0/0/0/0 | 6,812.91 | 69.22 | 4,503.44 | 0 | 0 |
| fixed-per-shard t1 c10 | native-global | 3200 | 100 | 817 | 1:48/2:169/3:271/4:172/5:89/6:32/7:15/8:12/9:4/10:3/12:1/15:1 | 1.9 | 0/808/0/1/8/0/0/0/0 | 14,206.71 | 90.27 | 4,415.53 | 0 | 0 |
| fixed-per-shard t1 c12 | native-global | 6400 | 100 | 575 | 1:18/2:6/3:12/4:13/5:31/6:68/7:94/8:100/9:85/10:56/11:24/12:22/13:15/14:12/15:9/16:5/17:1/18:2/20:1/21:1 | 28.6 | 0/596/4/27/132/4/1/0/0 | 40,589.88 | 182.52 | 3,986.85 | 189 | 0 |
| fixed-total t1 c2 | native-global | 1300 | 100 | 608 | 1:608 | 0.5 | 0/608/0/0/0/0/0/0/0 | 9.90 | 80.67 | 3,229.74 | 0 | 0 |
| fixed-total t1 c4 | native-global | 1300 | 100 | 760 | 1:755/2:5 | 24.9 | 0/610/2/8/138/2/0/0/0 | 2,435.30 | 91.32 | 4,132.16 | 0 | 0 |
| fixed-total t1 c6 | native-global | 1300 | 100 | 853 | 1:591/2:249/3:13 | 21.4 | 0/708/1/6/136/2/0/0/0 | 3,910.52 | 71.47 | 4,479.91 | 0 | 0 |
| fixed-total t1 c8 | native-global | 1300 | 100 | 902 | 1:589/2:279/3:28/4:4/5:1/6:1 | 17.0 | 0/783/0/6/112/0/1/0/0 | 4,365.41 | 71.33 | 4,606.65 | 0 | 0 |
| fixed-total t1 c10 | native-global | 1300 | 100 | 926 | 1:590/2:308/3:22/4:2/5:4 | 8.8 | 0/863/0/2/61/0/0/0/0 | 4,983.79 | 40.98 | 4,718.57 | 0 | 0 |
| fixed-total t1 c12 | native-global | 1300 | 100 | 882 | 1:529/2:305/3:37/4:7/5:3/7:1 | 8.5 | 0/823/1/0/58/0/0/0/0 | 5,204.65 | 34.62 | 4,752.12 | 0 | 0 |
| headline t1 c4 | native-grouped | 1300 | 100 | 8,275 | 1:8268/2:7 | 16.0 | 0/7240/5/27/995/6/2/0/0 | 88,442.47 | 917.38 | 96,745.51 | 0 | 0 |
| headline t1 c5 | native-global | 1300 | 100 | 8,240 | 1:5015/2:2658/3:566/4:1 | 16.7 | 0/7199/24/70/927/14/5/0/1 | 60,433.10 | 980.01 | 51,082.22 | 0 | 0 |
| headline t2 c5 | native-global | 1300 | 100 | 9,395 | 1:6121/2:2882/3:392 | 18.7 | 0/8072/20/109/1167/15/8/4/0 | 51,216.24 | 1,128.78 | 51,371.09 | 0 | 0 |
| headline t2 c4 | native-grouped | 1300 | 100 | 10,212 | 1:10164/2:48 | 28.2 | 0/7978/26/79/2100/16/10/2/1 | 68,963.05 | 1,393.48 | 91,574.28 | 0 | 0 |
| long-soak t1 c1 | native-global | 1300 | 1000 | 179,925 | 1:92914/2:69574/3:12401/4:3177/5:1317/6:443/7:99 | 150.7 | 0/153590/177/213/601/1704/3355/20234/51 | 1,273,071.79 | 21,608.82 | 1,017,910.48 | 0 | 0 |
| qualification t1 c4 | native-grouped | 1300 | 100 | 49,421 | 1:49195/2:226 | 27.3 | 0/39275/131/434/9459/58/45/9/10 | 354,007.12 | 6,598.86 | 462,465.97 | 0 | 0 |
| qualification t1 c5 | native-global | 1300 | 100 | 48,519 | 1:32770/2:14053/3:1696 | 20.2 | 0/41205/150/915/6021/135/80/11/2 | 241,689.51 | 6,297.72 | 254,367.54 | 0 | 0 |
| rates t1 c4 | native-grouped | 160 | 100 | 1,920 | 1:1920 | 121.1 | 0/49/5/110/1730/22/2/1/1 | 281.01 | 197.56 | 9,452.24 | 0 | 0 |
| rates t1 c5 | native-global | 160 | 100 | 1,920 | 1:1920 | 121.4 | 0/35/9/169/1674/26/2/4/1 | 296.53 | 194.04 | 9,224.25 | 0 | 0 |
| rates t1 c9 | native-grouped | 400 | 100 | 4,789 | 1:4787/2:2 | 122.3 | 0/122/30/233/4345/29/23/3/4 | 959.10 | 528.60 | 23,301.56 | 0 | 0 |
| rates t1 c10 | native-global | 400 | 100 | 4,781 | 1:4770/2:11 | 121.4 | 0/196/19/154/4337/56/14/3/2 | 1,440.63 | 509.60 | 23,193.14 | 0 | 0 |
| rates t1 c14 | native-grouped | 800 | 100 | 9,239 | 1:9231/2:8 | 109.5 | 0/1680/56/770/6458/128/130/15/2 | 8,500.58 | 981.83 | 49,892.15 | 0 | 0 |
| rates t1 c15 | native-global | 800 | 100 | 8,988 | 1:8643/2:308/3:37 | 92.1 | 0/3041/53/574/5060/118/128/14/0 | 11,688.93 | 1,012.92 | 45,834.23 | 0 | 0 |
| rates t1 c19 | native-grouped | 1000 | 100 | 10,482 | 1:10445/2:37 | 67.1 | 0/4906/31/253/5213/45/32/2/0 | 29,069.17 | 1,061.92 | 72,543.92 | 0 | 0 |
| rates t1 c20 | native-global | 1000 | 100 | 9,958 | 1:8746/2:1120/3:92 | 39.1 | 0/7156/58/226/2405/61/46/5/1 | 29,098.62 | 989.08 | 51,081.29 | 0 | 0 |
| rates t1 c24 | native-grouped | 1300 | 100 | 10,476 | 1:10432/2:44 | 31.2 | 0/8034/26/104/2271/21/15/3/2 | 65,515.01 | 1,543.33 | 90,054.59 | 0 | 0 |
| rates t1 c25 | native-global | 1300 | 100 | 9,312 | 1:5987/2:2918/3:407 | 22.4 | 0/7970/29/85/1163/33/27/5/0 | 51,026.18 | 1,255.41 | 50,493.16 | 0 | 0 |
| rates t1 c29 | native-grouped | 1600 | 100 | 10,055 | 1:10037/2:18 | 14.1 | 0/8947/17/32/1048/9/2/0/0 | 84,840.70 | 1,620.63 | 95,629.62 | 0 | 0 |
| rates t1 c30 | native-global | 1600 | 100 | 9,655 | 1:5240/2:3682/3:733 | 12.4 | 0/8800/16/64/754/9/11/1/0 | 60,599.08 | 1,310.57 | 51,114.29 | 0 | 0 |
| rates t1 c34 | native-grouped | 2000 | 100 | 10,245 | 1:10237/2:8 | 12.4 | 0/9274/8/17/937/5/3/1/0 | 90,168.16 | 1,468.95 | 97,157.37 | 0 | 0 |
| rates t1 c35 | native-global | 2000 | 100 | 9,476 | 1:4332/2:3746/3:1398 | 6.8 | 0/9038/10/8/416/2/1/0/1 | 75,552.55 | 1,223.21 | 51,518.31 | 0 | 0 |
| rates t1 c39 | native-grouped | 2500 | 100 | 9,892 | 1:9878/2:14 | 11.5 | 0/8978/1/14/896/2/1/0/0 | 92,822.11 | 1,043.26 | 101,138.24 | 0 | 0 |
| rates t1 c40 | native-global | 2500 | 100 | 8,267 | 1:3800/2:1922/3:2544/4:1 | 1.8 | 0/8189/6/0/72/0/0/0/0 | 87,188.33 | 1,406.66 | 50,269.55 | 0 | 0 |
| refine t1 c2 | native-grouped | 1100 | 100 | 10,171 | 1:10117/2:54 | 46.9 | 0/6474/34/284/3307/42/18/10/2 | 46,907.61 | 1,426.76 | 83,515.39 | 0 | 0 |
| refine t1 c3 | native-global | 1100 | 100 | 9,222 | 1:6908/2:2131/3:183 | 26.0 | 0/7546/14/236/1373/30/15/4/4 | 40,475.97 | 1,221.74 | 50,324.77 | 0 | 0 |
| refine t1 c5 | native-grouped | 1200 | 100 | 10,044 | 1:9990/2:54 | 35.8 | 0/7272/31/128/2564/22/21/5/1 | 59,798.03 | 1,373.80 | 89,555.96 | 0 | 0 |
| refine t1 c6 | native-global | 1200 | 100 | 9,059 | 1:6119/2:2642/3:298 | 20.6 | 0/7729/8/140/1141/17/19/4/1 | 46,440.75 | 1,214.04 | 50,763.44 | 0 | 0 |
| refine t1 c8 | native-grouped | 1400 | 100 | 9,781 | 1:9743/2:38 | 19.5 | 0/8255/17/76/1421/7/4/0/1 | 77,386.95 | 1,490.83 | 95,031.47 | 0 | 0 |
| refine t1 c9 | native-global | 1400 | 100 | 8,940 | 1:5134/2:3274/3:532 | 14.7 | 0/8064/11/55/789/7/11/3/0 | 56,864.20 | 1,353.13 | 50,751.55 | 0 | 0 |
| refine t1 c11 | native-grouped | 1800 | 100 | 9,476 | 1:9472/2:4 | 14.2 | 0/8563/5/10/897/0/1/0/0 | 87,295.68 | 1,495.35 | 97,555.87 | 0 | 0 |
| refine t1 c12 | native-global | 1800 | 100 | 8,575 | 1:3910/2:3519/3:1146 | 7.5 | 0/8189/6/8/367/2/2/1/0 | 71,928.49 | 1,470.54 | 50,788.47 | 0 | 0 |
| shards t1 c2 | native-global | 1300 | 100 | 617 | 1:617 | 0.5 | 2/615/0/0/0/0/0/0/0 | 10.93 | 93.24 | 3,243.01 | 0 | 0 |
| shards t1 c4 | native-global | 1300 | 100 | 809 | 1:802/2:7 | 18.9 | 0/688/2/15/102/1/1/0/0 | 2,488.19 | 102.66 | 4,205.58 | 0 | 0 |
| shards t1 c6 | native-global | 1300 | 100 | 792 | 1:509/2:264/3:19 | 18.6 | 0/675/0/17/98/2/0/0/0 | 4,034.04 | 85.95 | 4,477.65 | 0 | 0 |
| shards t1 c7 | native-grouped-2 | 1300 | 100 | 882 | 1:878/2:4 | 34.1 | 0/636/3/13/229/1/0/0/0 | 4,947.86 | 101.23 | 7,766.22 | 0 | 0 |
| shards t1 c9 | native-global | 1300 | 100 | 903 | 1:586/2:289/3:23/4:2/5:3 | 14.4 | 0/799/4/6/93/1/0/0/0 | 4,497.35 | 65.93 | 4,623.62 | 0 | 0 |
| shards t1 c10 | native-grouped-2 | 1300 | 100 | 1,088 | 1:1085/2:3 | 59.9 | 0/552/2/8/525/1/0/0/0 | 5,980.19 | 66.97 | 13,156.84 | 0 | 0 |
| shards t1 c11 | native-grouped-4 | 1300 | 100 | 936 | 1:730/2:177/3:29 | 34.7 | 0/670/0/4/262/0/0/0/0 | 6,515.31 | 70.46 | 8,146.55 | 0 | 0 |
| shards t1 c13 | native-global | 1300 | 100 | 924 | 1:593/2:304/3:20/4:6/5:1 | 8.1 | 0/864/0/1/59/0/0/0/0 | 4,795.75 | 41.62 | 4,730.02 | 0 | 0 |
| shards t1 c14 | native-grouped-2 | 1300 | 100 | 1,236 | 1:1233/2:3 | 84.0 | 0/374/0/4/858/0/0/0/0 | 4,486.09 | 42.16 | 16,855.06 | 0 | 0 |
| shards t1 c15 | native-grouped-4 | 1300 | 100 | 1,047 | 1:883/2:150/3:14 | 46.5 | 0/647/0/1/399/0/0/0/0 | 9,175.08 | 39.03 | 14,150.46 | 0 | 0 |
| shards t1 c16 | native-grouped-8 | 1300 | 100 | 979 | 1:738/2:200/3:33/4:5/5:3 | 36.6 | 0/687/0/0/292/0/0/0/0 | 6,315.55 | 38.23 | 8,135.12 | 0 | 0 |
| shards t1 c18 | native-global | 1300 | 100 | 953 | 1:641/2:290/3:15/4:2/5:4/6:1 | 7.1 | 0/901/0/0/52/0/0/0/0 | 4,994.31 | 35.73 | 4,731.95 | 0 | 0 |
| shards t1 c19 | native-grouped-2 | 1300 | 100 | 1,294 | 1:1292/2:2 | 110.8 | 0/145/0/7/1136/3/1/2/0 | 1,351.52 | 34.17 | 16,415.36 | 0 | 0 |
| shards t1 c20 | native-grouped-4 | 1300 | 100 | 1,199 | 1:1125/2:68/3:6 | 72.2 | 0/484/0/8/707/0/0/0/0 | 7,654.25 | 36.95 | 18,773.90 | 0 | 0 |
| shards t1 c21 | native-grouped-8 | 1300 | 100 | 1,062 | 1:868/2:167/3:25/4:1/5:1 | 48.5 | 0/645/0/3/413/1/0/0/0 | 8,147.09 | 37.82 | 13,057.84 | 0 | 0 |
| smoke t1 c4 | native-grouped | 400 | 0 | 145 | 1:145 | 0.9 | 0/145/0/0/0/0/0/0/0 | 846.90 | 10.23 | 2,180.82 | 0 | 0 |
| smoke t1 c5 | native-global | 400 | 0 | 160 | 1:160 | 0.9 | 0/160/0/0/0/0/0/0/0 | 7.06 | 11.34 | 791.88 | 0 | 0 |
| soak t1 c4 | native-grouped | 1300 | 100 | 100,017 | 1:99613/2:404 | 26.4 | 0/79268/195/718/19642/111/64/17/2 | 717,227.18 | 11,426.37 | 929,153.99 | 0 | 0 |
| soak t1 c5 | native-global | 1300 | 100 | 95,431 | 1:63132/2:28629/3:3670 | 19.8 | 0/81388/199/1262/12242/170/135/29/6 | 505,077.72 | 11,135.86 | 512,018.51 | 0 | 0 |

</details>

At eight shards and 1,300 requests/s, the largest observed group average was 4.13 transactions per barrier with native-global at 25 µs configured dwell. R/W p99 was 3.54/285.21 ms. The five-second result missed at least one latency target.

## Checkpoint stress and reader controls

Schedule 0 uses immediate checkpoint thresholds. Schedule 1 uses staggered soft thresholds, bounded idle writeback and foreground deferral. Overflow writes use a smaller batch, and the read-only shared-WAL control changes the offered mix. The separate case labels identify each request shape.

| Case | Mode | Schedule | Read % | Batch | W rows/s | Refusals R/W | Errors R/W | p99 R/W ms | Completed checkpoints | Mean checkpoint ms | Data write MiB |
|---|---|---|---|---|---|---|---|---|---|---|---|
| checkpoint t1 c1 | native-checkpoint-stress | 0 | 80 | 32 | 7,341.9 | 0/783 | 0/0 | 8.91/704.64 | 875 | 58.82 | 669.9 |
| checkpoint t1 c2 | native-checkpoint-stress | 1 | 80 | 32 | 7,037.9 | 0/1,079 | 0/0 | 6.03/771.75 | 837 | 63.89 | 644.7 |
| checkpoint t1 c3 | native-overflow | 1 | 80 | 4 | 1,038.4 | 0/0 | 0/0 | 8.91/184.55 | 67 | 126.28 | 747.9 |
| checkpoint t1 c4 | native-global | 1 | 100 | 32 | 0.0 | 0/0 | 0/0 | 2.88/— | 0 | — | 0.0 |

<details>
<summary>Checkpoint work and segment retention</summary>

The sync totals describe individual data, metadata and WAL reset stages. Idle writeback emits unsynchronized data writes and leaves WAL retention intact. For grouped and global durability, local WAL bytes can be covered by a shard checkpoint while physical segments remain retained until peer frontiers advance. The shared retained column is the maximum sampled aggregate over the process phase observations.

| Case | Mode | Schedule | Completed | Failed | Forced | WAL pressure refusals | Idle pages | Pressure pages | Final dirty pages | Pinned IDs | Freelist pages | Checkpoint mean ms | Cumulative deferral ms | Allocator lock ms | Sync ms data/meta/reset | Covered local WAL MiB | Local WAL at drain/after checkpoint MiB | Sampled peak shared retained MiB | Rotated/reclaimed segments |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| checkpoint t1 c1 | native-checkpoint-stress | 0 | 875 | 0 | 0 | 0 | 0 | 0 | 168,861 | 0 | 875 | 58.82 | 0.03 | 0.96 | 21,169.34/10,052.25/12,637.91 | 799.6 | 1.6/0.0 | — | —/— |
| checkpoint t1 c2 | native-checkpoint-stress | 1 | 837 | 0 | 0 | 0 | 0 | 0 | 162,327 | 0 | 837 | 63.89 | 153.58 | 1.06 | 22,911.27/9,813.12/13,060.80 | 760.3 | 2.7/0.0 | — | —/— |
| checkpoint t1 c3 | native-overflow | 1 | 67 | 0 | 0 | 0 | 150,112 | 0 | 41,151 | 0 | 67 | 126.28 | 0.00 | 0.03 | 5,161.12/608.14/1,152.47 | 929.0 | 19.4/0.0 | — | —/— |
| checkpoint t1 c4 | native-global | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 0.0/0.0 | 11.3 | 0/0 |
| component-profile t1 c1 | native-independent | 1 | 81 | 0 | 0 | 0 | 175,424 | 0 | 42,390 | 0 | 81 | 89.31 | 14.91 | 0.07 | 4,735.72/707.32/1,141.38 | 1,120.6 | 30.2/0.0 | — | —/— |
| component-profile t1 c2 | native-independent | 1 | 81 | 0 | 0 | 0 | 231,296 | 582 | 11,584 | 0 | 81 | 77.08 | 14.06 | 0.05 | 4,203.65/694.99/1,101.93 | 1,120.2 | 30.6/0.0 | — | —/— |
| component-profile t1 c3 | native-global | 1 | 125 | 0 | 0 | 0 | 274,176 | 0 | 66,098 | 0 | 125 | 111.83 | 0.01 | 0.08 | 8,929.08/1,165.78/2,655.97 | 1,749.5 | 60.5/0.0 | 126.5 | 114/107 |
| component-profile t1 c4 | native-global | 1 | 125 | 0 | 0 | 0 | 362,624 | 193 | 18,517 | 0 | 125 | 93.59 | 0.00 | 0.05 | 7,804.55/1,207.92/2,455.81 | 1,749.7 | 60.3/0.0 | 125.8 | 114/107 |
| dwell t1 c1 | native-grouped | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 12.9/0.0 | 35.7 | 0/0 |
| dwell t1 c2 | native-global | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 12.9/0.0 | 19.6 | 1/0 |
| dwell t1 c3 | native-grouped | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 12.9/0.0 | 35.7 | 0/0 |
| dwell t1 c4 | native-global | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 12.9/0.0 | 19.6 | 1/0 |
| dwell t1 c5 | native-grouped | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 12.9/0.0 | 35.7 | 0/0 |
| dwell t1 c6 | native-global | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 12.9/0.0 | 19.6 | 1/0 |
| dwell t1 c7 | native-grouped | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 12.9/0.0 | 35.7 | 0/0 |
| dwell t1 c8 | native-global | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 12.9/0.0 | 19.6 | 1/0 |
| dwell t1 c9 | native-grouped | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 12.9/0.0 | 35.7 | 0/0 |
| dwell t1 c10 | native-global | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 12.9/0.0 | 19.6 | 1/0 |
| dwell t1 c11 | native-grouped | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 12.9/0.0 | 35.7 | 0/0 |
| dwell t1 c12 | native-global | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 12.9/0.0 | 19.6 | 1/0 |
| dwell t1 c13 | native-grouped | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 12.9/0.0 | 35.7 | 0/0 |
| dwell t1 c14 | native-global | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 12.9/0.0 | 19.6 | 1/0 |
| dwell t1 c15 | native-grouped | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 12.9/0.0 | 35.7 | 0/0 |
| dwell t1 c16 | native-global | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 12.9/0.0 | 19.6 | 1/0 |
| dwell t1 c17 | native-grouped | 1 | 4 | 0 | 0 | 0 | 15,712 | 0 | 2,095 | 0 | 4 | 303.42 | 0.00 | 0.00 | 985.93/48.58/59.37 | 54.0 | 57.4/0.0 | 128.5 | 8/2 |
| dwell t1 c18 | native-global | 1 | 4 | 0 | 0 | 0 | 15,456 | 0 | 2,043 | 0 | 4 | 168.57 | 0.00 | 0.00 | 585.40/42.14/30.02 | 53.3 | 58.1/0.0 | 118.1 | 7/0 |
| dwell t1 c19 | native-grouped | 1 | 4 | 0 | 0 | 0 | 15,776 | 0 | 2,076 | 0 | 4 | 311.61 | 0.00 | 0.00 | 1,044.88/41.72/44.42 | 54.1 | 57.3/0.0 | 127.9 | 8/2 |
| dwell t1 c20 | native-global | 1 | 4 | 0 | 0 | 0 | 16,256 | 0 | 2,095 | 0 | 4 | 283.68 | 0.00 | 0.00 | 998.36/51.79/24.62 | 53.4 | 58.0/0.0 | 118.1 | 7/0 |
| dwell t1 c21 | native-grouped | 1 | 4 | 0 | 0 | 0 | 16,000 | 0 | 2,059 | 0 | 4 | 334.45 | 0.00 | 0.00 | 1,022.52/43.17/77.19 | 54.0 | 57.4/0.0 | 129.2 | 8/2 |
| dwell t1 c22 | native-global | 1 | 4 | 0 | 0 | 0 | 15,936 | 0 | 2,067 | 0 | 4 | 136.57 | 0.00 | 0.00 | 454.14/36.82/32.19 | 53.3 | 58.1/0.0 | 118.1 | 7/0 |
| dwell t1 c23 | native-grouped | 1 | 4 | 0 | 0 | 0 | 15,712 | 0 | 2,125 | 0 | 4 | 308.36 | 0.00 | 0.00 | 943.10/40.36/40.98 | 53.9 | 57.5/0.0 | 128.8 | 8/2 |
| dwell t1 c24 | native-global | 1 | 4 | 0 | 0 | 0 | 16,352 | 0 | 2,076 | 0 | 4 | 153.67 | 0.00 | 0.00 | 542.32/35.28/21.49 | 53.3 | 58.1/0.0 | 118.1 | 7/0 |
| dwell t1 c25 | native-grouped | 1 | 4 | 0 | 0 | 0 | 15,904 | 0 | 2,119 | 0 | 4 | 285.59 | 0.00 | 0.00 | 960.88/42.55/62.69 | 54.1 | 57.3/0.0 | 128.3 | 8/2 |
| dwell t1 c26 | native-global | 1 | 4 | 0 | 0 | 0 | 15,584 | 0 | 2,059 | 0 | 4 | 126.03 | 0.00 | 0.00 | 373.07/43.61/35.20 | 53.3 | 58.1/0.0 | 118.1 | 7/0 |
| dwell t1 c27 | native-grouped | 1 | 4 | 0 | 0 | 0 | 15,808 | 0 | 2,065 | 0 | 4 | 288.01 | 0.00 | 0.00 | 919.33/47.53/56.26 | 54.0 | 57.4/0.0 | 128.3 | 8/2 |
| dwell t1 c28 | native-global | 1 | 4 | 0 | 0 | 0 | 15,488 | 0 | 2,068 | 0 | 4 | 149.24 | 0.00 | 0.00 | 467.48/43.12/49.03 | 53.3 | 58.1/0.0 | 118.1 | 7/0 |
| dwell t1 c29 | native-grouped | 1 | 4 | 0 | 0 | 0 | 15,648 | 0 | 2,121 | 0 | 4 | 290.28 | 0.00 | 0.01 | 913.94/47.13/33.45 | 53.9 | 57.5/0.0 | 128.9 | 8/2 |
| dwell t1 c30 | native-global | 1 | 4 | 0 | 0 | 0 | 15,488 | 0 | 2,036 | 0 | 4 | 134.70 | 0.00 | 0.00 | 425.32/23.31/64.48 | 53.3 | 58.1/0.0 | 118.1 | 7/0 |
| dwell t1 c31 | native-grouped | 1 | 4 | 0 | 0 | 0 | 15,680 | 0 | 2,056 | 0 | 4 | 270.56 | 0.00 | 0.00 | 934.94/39.41/53.90 | 53.9 | 57.5/0.0 | 132.9 | 8/2 |
| dwell t1 c32 | native-global | 1 | 4 | 0 | 0 | 0 | 15,456 | 0 | 2,094 | 0 | 4 | 157.35 | 0.00 | 0.00 | 528.35/48.33/30.01 | 53.3 | 58.1/0.0 | 118.1 | 7/0 |
| fixed-per-shard t1 c1 | native-independent | 1 | 1 | 0 | 0 | 0 | 2,080 | 0 | 500 | 0 | 1 | 56.21 | 0.00 | 0.00 | 40.72/4.98/8.20 | 13.5 | 3.7/0.0 | — | —/— |
| fixed-per-shard t1 c2 | native-global | 1 | 1 | 0 | 0 | 0 | 2,240 | 0 | 501 | 0 | 1 | 43.15 | 0.00 | 0.00 | 22.07/4.38/15.52 | 15.2 | 2.1/0.0 | 4.2 | 1/1 |
| fixed-per-shard t1 c3 | native-independent | 1 | 2 | 0 | 0 | 0 | 4,256 | 0 | 1,027 | 0 | 2 | 77.57 | 0.00 | 0.00 | 117.78/14.73/15.34 | 28.7 | 6.7/0.0 | — | —/— |
| fixed-per-shard t1 c4 | native-global | 1 | 2 | 0 | 0 | 0 | 4,032 | 0 | 1,018 | 0 | 2 | 63.37 | 0.00 | 0.00 | 93.22/8.87/20.22 | 28.0 | 7.4/0.0 | 25.2 | 2/1 |
| fixed-per-shard t1 c5 | native-independent | 1 | 4 | 0 | 0 | 0 | 8,384 | 0 | 2,040 | 0 | 4 | 146.33 | 0.00 | 0.01 | 440.62/35.47/71.37 | 55.5 | 14.3/0.0 | — | —/— |
| fixed-per-shard t1 c6 | native-global | 1 | 4 | 0 | 0 | 0 | 8,640 | 0 | 2,050 | 0 | 4 | 128.89 | 0.00 | 0.00 | 398.16/40.87/63.44 | 58.1 | 11.7/0.0 | 17.4 | 5/4 |
| fixed-per-shard t1 c7 | native-independent | 1 | 8 | 0 | 0 | 0 | 17,824 | 0 | 4,209 | 0 | 8 | 382.63 | 14.83 | 0.01 | 2,450.34/106.78/340.21 | 111.7 | 27.8/0.0 | — | —/— |
| fixed-per-shard t1 c8 | native-global | 1 | 8 | 0 | 0 | 0 | 17,376 | 0 | 4,120 | 0 | 8 | 239.47 | 0.00 | 0.00 | 1,633.14/90.14/139.23 | 112.7 | 26.8/0.0 | 35.0 | 9/7 |
| fixed-per-shard t1 c9 | native-independent | 1 | 16 | 0 | 0 | 0 | 35,520 | 0 | 8,782 | 0 | 16 | 449.50 | 0.00 | 0.00 | 5,694.52/242.52/633.22 | 225.5 | 59.1/0.0 | — | —/— |
| fixed-per-shard t1 c10 | native-global | 1 | 16 | 0 | 0 | 0 | 34,944 | 0 | 8,264 | 0 | 16 | 282.78 | 27.01 | 0.00 | 3,909.23/215.66/350.88 | 227.0 | 57.6/0.0 | 77.1 | 18/14 |
| fixed-per-shard t1 c11 | native-independent | 1 | 18 | 0 | 0 | 0 | 60,672 | 0 | 10,541 | 0 | 18 | 435.31 | 17.85 | 0.00 | 4,939.55/645.31/1,271.25 | 238.5 | 212.9/0.0 | — | —/— |
| fixed-per-shard t1 c12 | native-global | 1 | 61 | 0 | 30 | 740 | 65,600 | 0 | 25,422 | 0 | 61 | 212.20 | 0.00 | 0.09 | 9,255.88/1,128.50/1,769.63 | 498.7 | 2.8/0.0 | 504.9 | 33/32 |
| fixed-total t1 c1 | native-independent | 1 | 10 | 0 | 0 | 0 | 17,248 | 186 | 7,771 | 0 | 10 | 49.98 | 6.30 | 0.01 | 337.38/53.98/69.57 | 137.0 | 2.2/0.0 | — | —/— |
| fixed-total t1 c2 | native-global | 1 | 8 | 0 | 0 | 0 | 16,512 | 587 | 6,598 | 0 | 8 | 62.90 | 0.00 | 0.01 | 283.49/39.33/150.63 | 122.6 | 13.2/0.0 | 28.3 | 8/7 |
| fixed-total t1 c3 | native-independent | 1 | 8 | 0 | 0 | 0 | 16,608 | 0 | 4,128 | 0 | 8 | 108.16 | 0.00 | 0.01 | 631.24/65.77/87.07 | 114.9 | 6.5/0.0 | — | —/— |
| fixed-total t1 c4 | native-global | 1 | 7 | 0 | 0 | 0 | 16,608 | 0 | 3,846 | 0 | 7 | 110.01 | 0.00 | 0.01 | 507.00/44.83/149.13 | 97.1 | 24.3/0.0 | 31.7 | 7/6 |
| fixed-total t1 c5 | native-independent | 1 | 7 | 0 | 0 | 0 | 16,032 | 0 | 3,758 | 0 | 7 | 245.48 | 0.00 | 0.00 | 1,457.27/62.87/104.05 | 96.3 | 20.4/0.0 | — | —/— |
| fixed-total t1 c6 | native-global | 1 | 6 | 0 | 0 | 0 | 16,288 | 0 | 3,109 | 0 | 6 | 184.96 | 0.00 | 0.00 | 934.85/48.04/80.95 | 86.3 | 30.5/0.0 | 64.5 | 8/4 |
| fixed-total t1 c7 | native-independent | 1 | 4 | 0 | 0 | 0 | 15,232 | 0 | 2,114 | 0 | 4 | 277.49 | 0.00 | 0.00 | 949.85/55.56/56.65 | 53.4 | 58.0/0.0 | — | —/— |
| fixed-total t1 c8 | native-global | 1 | 4 | 0 | 0 | 0 | 15,488 | 0 | 2,046 | 0 | 4 | 155.84 | 0.00 | 0.00 | 490.66/39.13/57.65 | 53.3 | 58.1/0.0 | 118.1 | 7/0 |
| fixed-total t1 c9 | native-independent | 1 | 0 | 0 | 0 | 0 | 11,680 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 109.7/0.0 | — | —/— |
| fixed-total t1 c10 | native-global | 1 | 0 | 0 | 0 | 0 | 11,744 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 109.7/0.0 | 123.8 | 7/0 |
| fixed-total t1 c11 | native-independent | 1 | 0 | 0 | 0 | 0 | 4,256 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 107.6/0.0 | — | —/— |
| fixed-total t1 c12 | native-global | 1 | 0 | 0 | 0 | 0 | 4,256 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 107.6/0.0 | 120.8 | 7/0 |
| headline t1 c3 | native-independent | 1 | 140 | 0 | 0 | 0 | 237,760 | 5,770 | 119,263 | 0 | 140 | 164.89 | 39.80 | 0.08 | 8,376.85/1,639.00/5,511.41 | 1,946.3 | 18.5/0.0 | — | —/— |
| headline t1 c4 | native-grouped | 1 | 139 | 0 | 0 | 0 | 206,784 | 9,031 | 125,378 | 0 | 139 | 151.10 | 81.74 | 0.05 | 9,169.80/1,585.86/6,083.27 | 1,864.0 | 12.6/0.0 | 74.1 | 118/117 |
| headline t1 c5 | native-global | 1 | 134 | 0 | 0 | 0 | 279,840 | 914 | 91,985 | 0 | 134 | 101.38 | 71.91 | 0.05 | 7,094.55/1,442.40/3,678.40 | 1,941.1 | 26.0/0.0 | 73.2 | 125/122 |
| headline t2 c5 | native-global | 1 | 135 | 0 | 0 | 0 | 299,488 | 0 | 80,429 | 0 | 135 | 94.64 | 32.13 | 0.09 | 7,515.83/1,244.24/3,019.35 | 1,952.5 | 13.1/0.0 | 73.2 | 124/123 |
| headline t2 c4 | native-grouped | 1 | 146 | 0 | 0 | 0 | 245,952 | 2,556 | 117,842 | 0 | 146 | 118.37 | 28.13 | 0.07 | 8,481.87/1,469.11/4,385.75 | 1,955.2 | 10.4/0.0 | 71.0 | 124/122 |
| headline t2 c3 | native-independent | 1 | 141 | 0 | 0 | 0 | 265,216 | 32 | 105,740 | 0 | 141 | 118.71 | 166.19 | 0.08 | 9,188.44/1,370.57/2,643.33 | 1,958.8 | 9.5/0.0 | — | —/— |
| long-soak t1 c1 | native-global | 1 | 3,012 | 0 | 0 | 0 | 8,648,800 | 72,564 | 518,370 | 0 | 3,012 | 86.35 | 224.51 | 1.51 | 156,878.43/30,000.79/67,464.17 | 42,171.8 | 65.9/0.0 | 157.7 | 2,665/2,657 |
| qualification t1 c3 | native-independent | 1 | 749 | 0 | 0 | 0 | 1,416,928 | 4,027 | 583,789 | 0 | 749 | 110.08 | 351.48 | 0.35 | 38,062.87/7,557.56/15,601.13 | 10,398.9 | 36.9/0.0 | — | —/— |
| qualification t1 c4 | native-grouped | 1 | 776 | 0 | 0 | 0 | 1,262,048 | 18,410 | 680,805 | 0 | 776 | 113.68 | 336.85 | 0.26 | 39,081.01/8,146.26/23,979.80 | 10,401.2 | 28.8/0.0 | 81.9 | 656/653 |
| qualification t1 c5 | native-global | 1 | 721 | 0 | 0 | 0 | 1,617,280 | 3,440 | 434,864 | 0 | 721 | 84.78 | 65.54 | 0.30 | 33,622.44/6,730.95/15,328.79 | 10,428.7 | 28.7/0.0 | 79.9 | 659/656 |
| rates t1 c3 | native-independent | 1 | 11 | 0 | 0 | 0 | 23,040 | 0 | 5,643 | 0 | 11 | 42.48 | 0.00 | 0.02 | 306.20/51.90/83.43 | 151.4 | 23.4/0.0 | — | —/— |
| rates t1 c4 | native-grouped | 1 | 11 | 0 | 0 | 0 | 22,656 | 0 | 5,644 | 0 | 11 | 43.81 | 0.00 | 0.01 | 275.64/57.49/124.23 | 145.9 | 29.0/0.0 | 63.2 | 10/9 |
| rates t1 c5 | native-global | 1 | 9 | 0 | 0 | 0 | 23,680 | 0 | 4,638 | 0 | 9 | 49.63 | 0.00 | 0.01 | 303.36/45.40/71.57 | 129.0 | 45.9/0.0 | 74.6 | 11/7 |
| rates t1 c8 | native-independent | 1 | 35 | 0 | 0 | 0 | 73,952 | 0 | 18,079 | 0 | 35 | 63.14 | 0.00 | 0.03 | 1,536.21/236.47/327.42 | 484.6 | 21.8/0.0 | — | —/— |
| rates t1 c9 | native-grouped | 1 | 36 | 0 | 0 | 0 | 73,376 | 0 | 18,642 | 0 | 36 | 63.20 | 0.00 | 0.03 | 1,427.48/202.85/542.57 | 480.6 | 25.8/0.0 | 70.2 | 32/29 |
| rates t1 c10 | native-global | 1 | 33 | 0 | 0 | 0 | 74,944 | 0 | 17,060 | 0 | 33 | 58.80 | 0.00 | 0.03 | 1,184.57/179.64/483.62 | 477.6 | 28.8/0.0 | 65.7 | 32/29 |
| rates t1 c13 | native-independent | 1 | 81 | 0 | 0 | 0 | 176,192 | 0 | 42,582 | 0 | 81 | 89.47 | 12.89 | 0.06 | 4,709.46/695.22/1,187.93 | 1,120.1 | 27.4/0.0 | — | —/— |
| rates t1 c14 | native-grouped | 1 | 85 | 0 | 0 | 0 | 173,568 | 0 | 44,499 | 0 | 85 | 90.84 | 0.00 | 0.06 | 4,621.73/715.12/1,881.07 | 1,134.2 | 16.6/0.0 | 71.3 | 72/71 |
| rates t1 c15 | native-global | 1 | 78 | 0 | 0 | 0 | 177,824 | 0 | 40,869 | 0 | 78 | 83.62 | 0.00 | 0.05 | 4,124.84/563.78/1,371.39 | 1,127.5 | 23.3/0.0 | 72.0 | 72/70 |
| rates t1 c18 | native-independent | 1 | 105 | 0 | 0 | 0 | 226,528 | 0 | 56,302 | 0 | 105 | 88.48 | 13.23 | 0.05 | 5,575.21/871.11/1,536.58 | 1,454.3 | 22.8/0.0 | — | —/— |
| rates t1 c19 | native-grouped | 1 | 108 | 0 | 0 | 0 | 221,408 | 0 | 60,690 | 0 | 108 | 101.74 | 66.62 | 0.05 | 5,838.83/1,015.33/3,020.33 | 1,443.4 | 33.7/0.0 | 72.2 | 93/89 |
| rates t1 c20 | native-global | 1 | 100 | 0 | 0 | 0 | 228,768 | 0 | 54,305 | 0 | 100 | 83.43 | 37.92 | 0.21 | 5,096.57/790.03/1,901.78 | 1,446.6 | 30.5/0.0 | 76.7 | 93/90 |
| rates t1 c23 | native-independent | 1 | 139 | 0 | 0 | 0 | 277,280 | 0 | 97,342 | 0 | 139 | 115.38 | 109.46 | 0.07 | 8,833.52/1,331.93/2,400.17 | 1,929.3 | 31.1/0.0 | — | —/— |
| rates t1 c24 | native-grouped | 1 | 145 | 0 | 0 | 0 | 254,848 | 196 | 113,314 | 0 | 145 | 116.74 | 43.91 | 0.06 | 8,305.94/1,382.40/4,367.33 | 1,943.9 | 21.7/0.0 | 74.1 | 124/121 |
| rates t1 c25 | native-global | 1 | 135 | 0 | 0 | 0 | 299,584 | 0 | 80,464 | 0 | 135 | 88.27 | 0.00 | 0.05 | 6,904.32/1,220.00/2,885.38 | 1,952.8 | 12.8/0.0 | 73.6 | 124/123 |
| rates t1 c28 | native-independent | 1 | 174 | 0 | 0 | 0 | 283,968 | 7,618 | 158,630 | 0 | 174 | 131.10 | 195.90 | 0.07 | 11,328.53/1,771.23/3,686.99 | 2,421.2 | 35.4/0.0 | — | —/— |
| rates t1 c29 | native-grouped | 1 | 180 | 0 | 0 | 0 | 248,448 | 20,124 | 169,997 | 0 | 180 | 124.80 | 139.98 | 0.09 | 11,149.65/1,752.13/5,488.89 | 2,415.8 | 26.4/0.0 | 69.0 | 154/151 |
| rates t1 c30 | native-global | 1 | 168 | 0 | 0 | 0 | 359,936 | 0 | 113,626 | 0 | 168 | 89.35 | 30.35 | 0.08 | 8,639.62/1,478.39/3,504.75 | 2,434.0 | 22.8/0.0 | 73.9 | 155/153 |
| rates t1 c33 | native-independent | 1 | 209 | 0 | 0 | 0 | 282,496 | 43,174 | 201,339 | 0 | 209 | 131.28 | 52.08 | 0.06 | 13,044.15/2,160.45/4,451.31 | 2,915.2 | 18.5/0.0 | — | —/— |
| rates t1 c34 | native-grouped | 1 | 194 | 0 | 0 | 0 | 253,920 | 31,550 | 185,954 | 0 | 194 | 120.69 | 19.04 | 0.06 | 11,321.50/1,971.03/6,044.67 | 2,612.7 | 24.9/0.0 | 72.2 | 166/164 |
| rates t1 c35 | native-global | 1 | 212 | 0 | 0 | 0 | 407,008 | 1,043 | 177,254 | 0 | 212 | 89.78 | 36.25 | 0.08 | 10,640.74/1,887.56/4,507.96 | 3,071.1 | 35.5/0.0 | 72.0 | 197/194 |
| rates t1 c38 | native-independent | 1 | 217 | 0 | 0 | 0 | 287,616 | 48,043 | 209,851 | 0 | 217 | 126.12 | 97.01 | 0.07 | 13,032.35/2,196.72/4,539.43 | 3,023.1 | 23.9/0.0 | — | —/— |
| rates t1 c39 | native-grouped | 1 | 187 | 0 | 0 | 0 | 245,376 | 31,717 | 179,286 | 0 | 187 | 118.63 | 44.26 | 0.07 | 10,676.23/1,982.61/5,669.13 | 2,519.6 | 28.3/0.0 | 72.1 | 160/158 |
| rates t1 c40 | native-global | 1 | 263 | 0 | 0 | 0 | 387,584 | 55,193 | 254,647 | 0 | 263 | 93.25 | 87.31 | 0.07 | 13,156.49/2,539.77/6,033.90 | 3,820.9 | 36.5/0.0 | 78.5 | 246/242 |
| refine t1 c1 | native-independent | 1 | 116 | 0 | 0 | 0 | 246,688 | 0 | 67,622 | 0 | 116 | 107.60 | 67.49 | 0.14 | 7,403.72/1,147.31/1,910.10 | 1,607.9 | 32.2/0.0 | — | —/— |
| refine t1 c2 | native-grouped | 1 | 121 | 0 | 0 | 0 | 232,000 | 0 | 79,274 | 0 | 121 | 125.44 | 44.52 | 0.14 | 8,168.02/1,204.39/3,664.96 | 1,618.9 | 21.2/0.0 | 70.4 | 102/102 |
| refine t1 c3 | native-global | 1 | 112 | 0 | 0 | 0 | 252,832 | 0 | 62,834 | 0 | 112 | 100.86 | 0.01 | 0.09 | 6,851.03/1,014.08/2,392.85 | 1,620.8 | 19.2/0.0 | 67.5 | 104/102 |
| refine t1 c4 | native-independent | 1 | 129 | 0 | 0 | 0 | 252,480 | 0 | 90,301 | 0 | 129 | 124.01 | 76.29 | 0.09 | 8,372.31/1,320.13/2,913.12 | 1,790.6 | 11.9/0.0 | — | —/— |
| refine t1 c5 | native-grouped | 1 | 132 | 0 | 0 | 0 | 240,224 | 0 | 97,892 | 0 | 132 | 126.17 | 66.34 | 0.09 | 8,597.58/1,322.54/4,086.29 | 1,766.9 | 30.5/0.0 | 79.3 | 113/111 |
| refine t1 c6 | native-global | 1 | 122 | 0 | 0 | 0 | 275,744 | 0 | 71,447 | 0 | 122 | 105.49 | 17.76 | 0.08 | 7,680.17/1,159.73/2,902.59 | 1,765.3 | 37.2/0.0 | 72.9 | 114/111 |
| refine t1 c7 | native-independent | 1 | 151 | 0 | 0 | 0 | 270,720 | 1,419 | 125,578 | 0 | 151 | 134.81 | 97.43 | 0.09 | 10,392.43/1,576.59/3,416.43 | 2,097.1 | 32.1/0.0 | — | —/— |
| refine t1 c8 | native-grouped | 1 | 157 | 0 | 0 | 0 | 241,600 | 7,134 | 140,346 | 0 | 157 | 130.57 | 18.15 | 0.09 | 10,340.01/1,628.21/5,035.69 | 2,104.4 | 24.8/0.0 | 74.4 | 134/131 |
| refine t1 c9 | native-global | 1 | 145 | 0 | 0 | 0 | 316,160 | 0 | 93,716 | 0 | 145 | 102.68 | 34.62 | 0.10 | 8,520.07/1,446.13/3,463.85 | 2,098.7 | 30.5/0.0 | 70.6 | 135/131 |
| refine t1 c10 | native-independent | 1 | 190 | 0 | 0 | 0 | 257,856 | 39,490 | 182,442 | 0 | 190 | 144.68 | 134.43 | 0.10 | 13,307.72/2,182.04/4,508.70 | 2,648.7 | 38.1/0.0 | — | —/— |
| refine t1 c11 | native-grouped | 1 | 178 | 0 | 0 | 0 | 233,376 | 29,457 | 170,056 | 0 | 178 | 135.20 | 116.00 | 0.09 | 11,895.29/1,878.46/6,137.89 | 2,398.8 | 26.0/0.0 | 77.8 | 153/151 |
| refine t1 c12 | native-global | 1 | 189 | 0 | 0 | 0 | 366,432 | 1,521 | 155,289 | 0 | 189 | 103.80 | 32.30 | 0.11 | 10,983.76/1,930.66/4,471.40 | 2,740.6 | 30.6/0.0 | 71.8 | 176/173 |
| shards t1 c1 | native-independent | 1 | 10 | 0 | 0 | 0 | 16,032 | 659 | 7,853 | 0 | 10 | 50.24 | 7.84 | 0.01 | 351.62/47.27/59.21 | 136.5 | 3.2/0.0 | — | —/— |
| shards t1 c2 | native-global | 1 | 8 | 0 | 0 | 0 | 15,360 | 736 | 6,307 | 0 | 8 | 57.39 | 0.00 | 0.01 | 281.12/38.87/105.76 | 122.6 | 5.3/0.0 | 29.6 | 8/7 |
| shards t1 c3 | native-independent | 1 | 8 | 0 | 0 | 0 | 16,480 | 0 | 4,199 | 0 | 8 | 96.41 | 0.00 | 0.01 | 559.30/55.96/77.22 | 115.0 | 6.4/0.0 | — | —/— |
| shards t1 c4 | native-global | 1 | 7 | 0 | 0 | 0 | 16,704 | 0 | 3,747 | 0 | 7 | 115.38 | 0.00 | 0.01 | 580.70/45.63/128.74 | 97.0 | 24.4/0.0 | 31.6 | 7/6 |
| shards t1 c5 | native-independent | 1 | 7 | 0 | 0 | 0 | 16,096 | 0 | 3,653 | 0 | 7 | 255.57 | 0.00 | 0.01 | 1,422.25/73.52/153.71 | 96.2 | 20.5/0.0 | — | —/— |
| shards t1 c6 | native-global | 1 | 6 | 0 | 0 | 0 | 16,256 | 0 | 3,125 | 0 | 6 | 204.91 | 0.00 | 0.01 | 1,025.27/56.23/73.32 | 86.4 | 30.3/0.0 | 64.5 | 8/4 |
| shards t1 c7 | native-grouped-2 | 1 | 8 | 0 | 0 | 0 | 15,552 | 0 | 4,269 | 0 | 8 | 203.58 | 9.66 | 0.14 | 1,295.86/80.49/161.46 | 107.8 | 8.9/0.0 | 75.9 | 7/6 |
| shards t1 c8 | native-independent | 1 | 4 | 0 | 0 | 0 | 15,200 | 0 | 2,085 | 0 | 4 | 343.56 | 10.78 | 0.00 | 1,149.96/38.80/55.07 | 53.4 | 58.0/0.0 | — | —/— |
| shards t1 c9 | native-global | 1 | 4 | 0 | 0 | 0 | 15,488 | 0 | 2,067 | 0 | 4 | 184.94 | 14.34 | 0.00 | 659.67/35.66/25.77 | 53.4 | 58.0/0.0 | 118.1 | 7/0 |
| shards t1 c10 | native-grouped-2 | 1 | 4 | 0 | 0 | 0 | 15,808 | 0 | 2,078 | 0 | 4 | 368.86 | 0.00 | 0.00 | 1,201.84/68.75/73.09 | 53.9 | 57.5/0.0 | 127.7 | 8/2 |
| shards t1 c11 | native-grouped-4 | 1 | 4 | 0 | 0 | 0 | 15,392 | 0 | 2,062 | 0 | 4 | 287.95 | 0.00 | 0.00 | 1,045.75/37.74/14.92 | 51.1 | 60.3/0.0 | 134.1 | 8/0 |
| shards t1 c12 | native-independent | 1 | 0 | 0 | 0 | 0 | 11,712 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 109.7/0.0 | — | —/— |
| shards t1 c13 | native-global | 1 | 0 | 0 | 0 | 0 | 11,712 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 109.7/0.0 | 123.8 | 7/0 |
| shards t1 c14 | native-grouped-2 | 1 | 0 | 0 | 0 | 0 | 11,904 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 109.7/0.0 | 155.9 | 8/0 |
| shards t1 c15 | native-grouped-4 | 1 | 0 | 0 | 0 | 0 | 11,936 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 109.7/0.0 | 155.8 | 8/0 |
| shards t1 c16 | native-grouped-8 | 1 | 0 | 0 | 0 | 0 | 11,712 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 109.7/0.0 | 123.8 | 6/0 |
| shards t1 c17 | native-independent | 1 | 0 | 0 | 0 | 0 | 4,256 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 107.6/0.0 | — | —/— |
| shards t1 c18 | native-global | 1 | 0 | 0 | 0 | 0 | 4,256 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 107.6/0.0 | 120.8 | 7/0 |
| shards t1 c19 | native-grouped-2 | 1 | 0 | 0 | 0 | 0 | 4,256 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 107.6/0.0 | 200.7 | 0/0 |
| shards t1 c20 | native-grouped-4 | 1 | 0 | 0 | 0 | 0 | 4,256 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 107.6/0.0 | 200.7 | 8/0 |
| shards t1 c21 | native-grouped-8 | 1 | 0 | 0 | 0 | 0 | 4,256 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 107.6/0.0 | 136.8 | 8/0 |
| smoke t1 c3 | native-independent | 1 | 0 | 0 | 0 | 0 | 480 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 13.1/0.0 | — | —/— |
| smoke t1 c4 | native-grouped | 1 | 0 | 0 | 0 | 0 | 480 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 13.1/0.0 | 24.5 | 0/0 |
| smoke t1 c5 | native-global | 1 | 0 | 0 | 0 | 0 | 480 | 0 | 0 | 0 | 0 | — | 0.00 | 0.00 | 0.00/0.00/0.00 | 0.0 | 13.1/0.0 | 24.5 | 1/0 |
| soak t1 c3 | native-independent | 1 | 1,518 | 0 | 0 | 0 | 2,955,424 | 5,850 | 1,127,467 | 0 | 1,518 | 102.62 | 355.58 | 0.90 | 74,567.62/14,410.33/30,073.90 | 21,060.8 | 28.9/0.0 | — | —/— |
| soak t1 c4 | native-grouped | 1 | 1,569 | 0 | 0 | 0 | 2,577,344 | 32,495 | 1,363,665 | 0 | 1,569 | 110.34 | 367.76 | 0.56 | 75,307.95/16,243.24/49,009.94 | 21,031.1 | 15.9/0.0 | 82.6 | 1,325/1,324 |
| soak t1 c5 | native-global | 1 | 1,458 | 0 | 0 | 0 | 3,263,488 | 3,171 | 894,279 | 0 | 1,458 | 87.20 | 125.90 | 0.59 | 70,550.60/13,429.00/31,880.51 | 21,082.1 | 33.2/0.0 | 80.1 | 1,331/1,327 |

</details>

<details>
<summary>Runtime memory</summary>

RSS is reported by the operating system. Malloc zone live bytes and zone-allocated bytes measure different allocator states and can be smaller or larger than sampled resident pages. Native budget peaks are reservation bounds. Cache pages, retired page IDs, staged WAL bytes and checkpoint buffers can overlap. Process RSS samples use the parent clock. Stage samples use the child clock and report their own phase tags. The stage sheet has no OS page-cache measurement. Compare allocator growth, outstanding work and WAL retention over longer captures before attributing residual RSS to a component.

| Case | Mode | RSS samples | Sampled peak RSS MiB | Process peak RSS MiB | Measuring samples | Allocator live MiB startup/window/drain/checkpoint | Allocator live first/last quarter MiB | Peak sampled allocator capacity MiB | Native peak reservation MiB | Peak sampled pages internal/leaf/overflow/dirty/retired/staged | Peak staged WAL MiB | Peak checkpoint scratch MiB | Peak local WAL MiB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| checkpoint t1 c1 | native-checkpoint-stress | 8 | 82.7 | 84.4 | 6 | 0.0/0.4/56.8/55.3 | 52.3/58.5 | 124.0 | 96.5 | 1,231/12,280/0/389/0/280 | 1.1 | 0.1 | 3.9 |
| checkpoint t1 c2 | native-checkpoint-stress | 7 | 82.1 | 82.9 | 6 | 0.0/0.4/56.8/55.2 | 52.0/59.8 | 108.0 | 98.0 | 1,218/12,281/0/399/0/348 | 1.4 | 0.3 | 3.0 |
| checkpoint t1 c3 | native-overflow | 8 | 90.9 | 92.4 | 6 | 0.0/0.4/59.0/52.0 | 60.9/60.5 | 112.0 | 105.3 | 384/2,542/10,383/2,161/0/131 | 0.5 | 0.1 | 43.0 |
| checkpoint t1 c4 | native-global | 7 | 43.1 | 43.5 | 6 | 0.0/0.4/34.1/34.2 | 19.5/34.1 | 72.0 | 86.9 | 204/8,054/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| component-profile t1 c1 | native-independent | 13 | 92.1 | 93.2 | 12 | 0.0/0.4/64.9/57.1 | 59.3/64.3 | 116.0 | 91.9 | 1,538/12,284/0/2,043/0/131 | 0.5 | 0.0 | 39.8 |
| component-profile t1 c2 | native-independent | 14 | 39.6 | 40.2 | 12 | 0.0/0.4/20.4/18.4 | 17.3/21.0 | 64.0 | 30.2 | 1,020/3,072/0/582/0/135 | 0.5 | 0.0 | 39.5 |
| component-profile t1 c3 | native-global | 12 | 167.5 | 171.9 | 12 | 0.0/0.6/129.1/113.7 | 115.2/128.5 | 200.0 | 186.3 | 2,630/24,565/0/4,074/0/133 | 0.5 | 0.1 | 83.2 |
| component-profile t1 c4 | native-global | 15 | 70.3 | 73.9 | 12 | 0.0/0.6/41.4/37.6 | 34.0/41.9 | 92.0 | 60.5 | 2,032/6,143/0/1,035/0/105 | 0.4 | 0.1 | 83.1 |
| dwell t1 c1 | native-grouped | 5 | 123.7 | 124.8 | 1 | 0.0/0.6/21.4/15.4 | 21.6/21.6 | 148.0 | 178.8 | 442/2,968/0/2,596/0/0 | 0.0 | 0.0 | 12.9 |
| dwell t1 c2 | native-global | 4 | 123.4 | 124.2 | 1 | 0.0/0.5/21.0/15.0 | 21.2/21.2 | 152.0 | 172.5 | 442/2,968/0/2,596/0/0 | 0.0 | 0.0 | 12.9 |
| dwell t1 c3 | native-grouped | 2 | 30.7 | 32.1 | 1 | 0.0/0.6/21.4/15.4 | 21.6/21.6 | 64.0 | 178.8 | 442/2,968/0/2,596/0/0 | 0.0 | 0.0 | 12.9 |
| dwell t1 c4 | native-global | 2 | 30.7 | 31.5 | 1 | 0.0/0.5/21.0/15.0 | 21.2/21.2 | 60.0 | 172.5 | 442/2,968/0/2,596/0/0 | 0.0 | 0.0 | 12.9 |
| dwell t1 c5 | native-grouped | 2 | 28.6 | 32.3 | 1 | 0.0/0.6/21.4/15.4 | 21.6/21.6 | 60.0 | 179.3 | 442/2,968/0/2,596/0/0 | 0.0 | 0.0 | 12.9 |
| dwell t1 c6 | native-global | 2 | 30.0 | 31.8 | 1 | 0.0/0.5/21.0/15.0 | 21.2/21.2 | 64.0 | 173.1 | 442/2,968/0/2,596/0/0 | 0.0 | 0.0 | 12.9 |
| dwell t1 c7 | native-grouped | 2 | 30.3 | 32.3 | 1 | 0.0/0.6/21.4/15.4 | 21.6/21.6 | 52.0 | 179.0 | 442/2,968/0/2,596/0/0 | 0.0 | 0.0 | 12.9 |
| dwell t1 c8 | native-global | 2 | 30.9 | 31.7 | 1 | 0.0/0.5/21.0/15.0 | 21.2/21.2 | 56.0 | 172.5 | 442/2,968/0/2,596/0/0 | 0.0 | 0.0 | 12.9 |
| dwell t1 c9 | native-grouped | 2 | 30.9 | 32.4 | 1 | 0.0/0.6/21.4/15.3 | 21.6/21.6 | 60.0 | 178.8 | 442/2,968/0/2,596/0/0 | 0.0 | 0.0 | 12.9 |
| dwell t1 c10 | native-global | 2 | 30.8 | 31.6 | 1 | 0.0/0.5/21.0/14.9 | 21.2/21.2 | 60.0 | 172.5 | 442/2,968/0/2,596/0/0 | 0.0 | 0.0 | 12.9 |
| dwell t1 c11 | native-grouped | 2 | 30.7 | 32.4 | 1 | 0.0/0.6/21.4/15.4 | 21.6/21.6 | 60.0 | 178.8 | 442/2,968/0/2,596/0/0 | 0.0 | 0.0 | 12.9 |
| dwell t1 c12 | native-global | 2 | 27.8 | 31.7 | 1 | 0.0/0.5/21.1/15.1 | 21.3/21.3 | 60.0 | 173.7 | 442/2,968/0/2,596/0/0 | 0.0 | 0.0 | 12.9 |
| dwell t1 c13 | native-grouped | 2 | 30.9 | 32.4 | 1 | 0.0/0.6/21.4/15.4 | 21.6/21.6 | 60.0 | 178.8 | 442/2,968/0/2,596/0/0 | 0.0 | 0.0 | 12.9 |
| dwell t1 c14 | native-global | 2 | 30.6 | 31.9 | 1 | 0.0/0.5/21.0/15.0 | 21.2/21.2 | 60.0 | 172.7 | 442/2,968/0/2,596/0/0 | 0.0 | 0.0 | 12.9 |
| dwell t1 c15 | native-grouped | 2 | 30.8 | 32.6 | 1 | 0.0/0.6/21.4/15.4 | 21.6/21.6 | 60.0 | 179.3 | 442/2,968/0/2,596/0/0 | 0.0 | 0.0 | 12.9 |
| dwell t1 c16 | native-global | 2 | 30.6 | 31.7 | 1 | 0.0/0.5/21.0/15.0 | 21.2/21.2 | 60.0 | 172.5 | 442/2,968/0/2,596/0/0 | 0.0 | 0.0 | 12.9 |
| dwell t1 c17 | native-grouped | 2 | 88.0 | 95.1 | 1 | 0.0/0.6/79.4/77.6 | 77.9/77.9 | 116.0 | 187.8 | 676/18,061/0/2,780/0/213 | 0.8 | 0.0 | 79.0 |
| dwell t1 c18 | native-global | 2 | 89.5 | 91.4 | 1 | 0.0/0.5/77.8/76.7 | 77.5/77.5 | 116.0 | 180.4 | 663/18,035/0/3,078/0/187 | 0.7 | 0.0 | 82.2 |
| dwell t1 c19 | native-grouped | 2 | 87.9 | 94.9 | 1 | 0.0/0.6/79.4/77.7 | 77.5/77.5 | 116.0 | 189.1 | 674/18,079/0/2,743/0/232 | 0.9 | 0.0 | 78.3 |
| dwell t1 c20 | native-global | 2 | 90.7 | 94.7 | 1 | 0.0/0.5/78.5/77.4 | 77.3/77.3 | 116.0 | 186.3 | 678/18,102/0/3,015/0/166 | 0.7 | 0.0 | 106.5 |
| dwell t1 c21 | native-grouped | 2 | 87.7 | 95.6 | 1 | 0.0/0.6/79.3/77.4 | 77.8/77.8 | 120.0 | 188.3 | 671/18,040/0/2,747/0/119 | 0.5 | 0.0 | 79.7 |
| dwell t1 c22 | native-global | 2 | 94.1 | 98.4 | 1 | 0.0/0.5/78.2/77.1 | 77.3/77.3 | 124.0 | 182.4 | 670/18,040/0/3,258/0/47 | 0.2 | 0.0 | 83.1 |
| dwell t1 c23 | native-grouped | 2 | 86.4 | 95.9 | 1 | 0.0/0.6/79.5/77.6 | 78.4/78.4 | 116.0 | 189.7 | 671/18,052/0/2,784/0/214 | 0.8 | 0.0 | 79.1 |
| dwell t1 c24 | native-global | 2 | 92.7 | 95.0 | 1 | 0.0/0.5/78.3/77.2 | 77.5/77.5 | 116.0 | 185.5 | 659/18,015/0/3,280/0/70 | 0.3 | 0.0 | 83.1 |
| dwell t1 c25 | native-grouped | 2 | 90.2 | 96.4 | 1 | 0.0/0.6/79.5/77.6 | 77.9/77.9 | 116.0 | 193.6 | 673/18,057/0/2,751/0/219 | 0.9 | 0.0 | 78.7 |
| dwell t1 c26 | native-global | 2 | 86.1 | 93.5 | 1 | 0.0/0.5/78.1/76.9 | 77.9/77.9 | 116.0 | 181.3 | 666/18,044/0/2,516/0/0 | 0.0 | 0.0 | 71.2 |
| dwell t1 c27 | native-grouped | 2 | 89.1 | 95.4 | 1 | 0.0/0.6/79.4/77.5 | 77.9/77.9 | 112.0 | 188.7 | 673/18,049/0/2,740/0/214 | 0.8 | 0.0 | 78.8 |
| dwell t1 c28 | native-global | 2 | 89.4 | 91.6 | 1 | 0.0/0.5/78.0/76.9 | 77.2/77.2 | 116.0 | 181.4 | 670/18,040/0/3,292/0/70 | 0.3 | 0.0 | 83.1 |
| dwell t1 c29 | native-grouped | 2 | 88.2 | 94.6 | 1 | 0.0/0.6/79.6/77.7 | 78.3/78.3 | 120.0 | 188.6 | 673/18,042/0/2,820/0/121 | 0.5 | 0.1 | 79.5 |
| dwell t1 c30 | native-global | 2 | 89.8 | 92.1 | 1 | 0.0/0.5/78.0/76.8 | 77.0/77.0 | 112.0 | 181.2 | 663/18,035/0/3,290/0/47 | 0.2 | 0.0 | 83.1 |
| dwell t1 c31 | native-grouped | 2 | 90.5 | 94.6 | 1 | 0.0/0.6/79.6/77.7 | 78.8/78.8 | 116.0 | 187.1 | 668/18,047/0/3,005/0/185 | 0.7 | 0.0 | 80.7 |
| dwell t1 c32 | native-global | 2 | 88.8 | 91.3 | 1 | 0.0/0.5/77.8/76.6 | 77.0/77.0 | 116.0 | 179.4 | 666/18,026/0/3,302/0/70 | 0.3 | 0.0 | 83.1 |
| fixed-per-shard t1 c1 | native-independent | 2 | 20.5 | 20.7 | 1 | 0.0/0.3/12.2/11.3 | 12.4/12.4 | 56.0 | 22.1 | 86/2,628/0/486/0/23 | 0.1 | 0.0 | 3.7 |
| fixed-per-shard t1 c2 | native-global | 2 | 20.5 | 20.9 | 1 | 0.0/0.3/12.3/11.4 | 12.2/12.2 | 56.0 | 24.3 | 84/2,628/0/363/0/23 | 0.1 | 0.0 | 2.1 |
| fixed-per-shard t1 c3 | native-independent | 2 | 32.7 | 33.1 | 1 | 0.0/0.3/23.9/22.3 | 23.8/23.8 | 60.0 | 44.7 | 171/5,276/0/816/0/23 | 0.1 | 0.0 | 6.7 |
| fixed-per-shard t1 c4 | native-global | 2 | 33.8 | 34.7 | 1 | 0.0/0.3/24.7/22.5 | 24.6/24.6 | 64.0 | 46.6 | 171/5,276/0/1,016/0/23 | 0.1 | 0.0 | 7.4 |
| fixed-per-shard t1 c5 | native-independent | 2 | 58.4 | 59.1 | 1 | 0.0/0.4/48.1/44.1 | 47.7/47.7 | 88.0 | 89.4 | 341/10,510/0/1,918/0/24 | 0.1 | 0.0 | 14.3 |
| fixed-per-shard t1 c6 | native-global | 2 | 57.9 | 59.5 | 1 | 0.0/0.4/48.2/44.6 | 47.5/47.5 | 88.0 | 92.3 | 344/10,515/0/1,671/0/24 | 0.1 | 0.0 | 11.7 |
| fixed-per-shard t1 c7 | native-independent | 2 | 103.2 | 109.3 | 1 | 0.0/0.5/94.6/88.4 | 90.9/90.9 | 140.0 | 180.0 | 703/21,104/0/3,446/0/191 | 0.8 | 0.0 | 48.8 |
| fixed-per-shard t1 c8 | native-global | 2 | 110.3 | 112.3 | 1 | 0.0/0.5/96.3/89.1 | 96.6/96.6 | 136.0 | 182.8 | 698/21,018/0/3,576/0/73 | 0.3 | 0.0 | 26.8 |
| fixed-per-shard t1 c9 | native-independent | 2 | 208.2 | 217.1 | 1 | 0.0/0.8/192.0/178.3 | 186.7/186.7 | 236.0 | 369.8 | 1,422/42,600/0/7,208/0/358 | 1.4 | 0.0 | 73.3 |
| fixed-per-shard t1 c10 | native-global | 2 | 213.5 | 221.0 | 1 | 0.0/0.9/194.0/179.1 | 194.7/194.7 | 248.0 | 366.6 | 1,398/42,400/0/7,296/0/248 | 1.0 | 0.0 | 57.6 |
| fixed-per-shard t1 c11 | native-independent | 2 | 325.6 | 378.2 | 1 | 0.0/1.5/323.3/314.9 | 292.0/292.0 | 396.0 | 740.1 | 2,785/74,828/0/17,167/0/1,349 | 5.3 | 0.1 | 346.0 |
| fixed-per-shard t1 c12 | native-global | 2 | 458.9 | 468.0 | 1 | 0.0/1.5/344.0/342.9 | 366.7/366.7 | 484.0 | 741.6 | 2,876/81,317/0/7,990/0/1,448 | 5.7 | 0.0 | 98.1 |
| fixed-total t1 c1 | native-independent | 2 | 33.4 | 33.5 | 1 | 0.0/0.3/15.5/13.9 | 18.7/18.7 | 64.0 | 33.6 | 274/3,070/0/920/0/65 | 0.3 | 0.0 | 12.1 |
| fixed-total t1 c2 | native-global | 2 | 37.5 | 37.7 | 1 | 0.0/0.3/19.4/15.6 | 20.2/20.2 | 64.0 | 37.4 | 250/3,070/0/982/0/65 | 0.3 | 0.0 | 13.2 |
| fixed-total t1 c3 | native-independent | 2 | 46.0 | 46.1 | 1 | 0.0/0.3/29.3/26.5 | 29.4/29.4 | 76.0 | 53.2 | 300/6,141/0/758/0/49 | 0.2 | 0.0 | 18.7 |
| fixed-total t1 c4 | native-global | 2 | 52.4 | 52.6 | 1 | 0.0/0.3/31.3/27.6 | 32.1/32.1 | 76.0 | 58.4 | 286/6,142/0/1,009/0/51 | 0.2 | 0.0 | 24.3 |
| fixed-total t1 c5 | native-independent | 2 | 72.9 | 73.5 | 1 | 0.0/0.4/57.5/51.6 | 58.4/58.4 | 96.0 | 95.9 | 444/12,281/0/1,584/0/221 | 0.7 | 0.0 | 28.9 |
| fixed-total t1 c6 | native-global | 2 | 74.1 | 74.6 | 1 | 0.0/0.4/57.9/52.2 | 60.5/60.5 | 100.0 | 97.9 | 404/12,280/0/1,958/0/72 | 0.1 | 0.0 | 43.0 |
| fixed-total t1 c7 | native-independent | 2 | 90.5 | 93.1 | 1 | 0.0/0.5/78.6/76.1 | 77.3/77.3 | 116.0 | 176.6 | 661/18,027/0/3,059/0/148 | 0.6 | 0.0 | 67.0 |
| fixed-total t1 c8 | native-global | 2 | 89.4 | 92.0 | 1 | 0.0/0.5/78.0/76.8 | 77.2/77.2 | 112.0 | 180.9 | 663/18,029/0/3,268/0/74 | 0.3 | 0.0 | 83.2 |
| fixed-total t1 c9 | native-independent | 2 | 102.6 | 105.3 | 1 | 0.0/0.8/91.1/89.8 | 90.1/90.1 | 132.0 | 344.2 | 1,092/20,778/0/7,967/0/63 | 0.2 | 0.1 | 109.7 |
| fixed-total t1 c10 | native-global | 2 | 102.8 | 106.3 | 1 | 0.0/0.8/91.3/90.3 | 90.4/90.4 | 132.0 | 347.4 | 1,092/20,778/0/7,904/0/45 | 0.2 | 0.0 | 109.7 |
| fixed-total t1 c11 | native-independent | 2 | 146.3 | 151.2 | 1 | 0.0/1.4/132.8/103.2 | 131.9/131.9 | 168.0 | 683.9 | 1,996/22,823/0/15,719/0/64 | 0.3 | 0.0 | 107.6 |
| fixed-total t1 c12 | native-global | 2 | 145.3 | 152.0 | 1 | 0.0/1.4/133.4/103.8 | 132.1/132.1 | 168.0 | 687.0 | 1,996/22,823/0/15,719/0/43 | 0.2 | 0.0 | 107.6 |
| headline t1 c1 | sqlite-production | 12 | 14.6 | 15.5 | 12 | 0.0/0.2/5.6/— | 5.4/5.5 | 44.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| headline t1 c2 | sqlite-device | 12 | 17.6 | 18.4 | 12 | 0.0/0.2/5.6/— | 5.8/5.8 | 48.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| headline t1 c3 | native-independent | 13 | 103.4 | 103.9 | 12 | 0.0/0.4/67.5/60.2 | 61.2/71.3 | 124.0 | 100.4 | 2,350/12,283/0/3,328/0/342 | 1.3 | 0.1 | 45.3 |
| headline t1 c4 | native-grouped | 13 | 103.9 | 105.1 | 12 | 0.0/0.4/68.3/61.3 | 61.9/72.9 | 124.0 | 105.3 | 2,269/12,284/0/2,927/0/308 | 1.2 | 0.1 | 45.0 |
| headline t1 c5 | native-global | 12 | 138.6 | 148.2 | 12 | 0.0/0.4/70.5/61.5 | 60.9/68.9 | 184.0 | 103.4 | 2,333/12,284/0/2,964/0/203 | 0.8 | 0.1 | 49.6 |
| headline t2 c5 | native-global | 12 | 174.8 | 185.7 | 12 | 0.0/0.4/66.9/61.3 | 60.8/66.2 | 216.0 | 102.7 | 2,339/12,284/0/2,171/0/154 | 0.6 | 0.1 | 49.8 |
| headline t2 c4 | native-grouped | 12 | 130.4 | 141.6 | 12 | 0.0/0.4/66.6/61.5 | 61.7/72.0 | 168.0 | 104.8 | 2,347/12,283/0/2,832/0/243 | 1.0 | 0.1 | 47.1 |
| headline t2 c3 | native-independent | 12 | 99.0 | 100.5 | 12 | 0.0/0.4/66.3/60.2 | 60.5/66.8 | 124.0 | 99.4 | 2,340/12,283/0/2,492/0/210 | 0.8 | 0.1 | 50.3 |
| headline t2 c2 | sqlite-device | 12 | 17.1 | 17.9 | 12 | 0.0/0.2/5.6/— | 5.9/5.9 | 48.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| headline t2 c1 | sqlite-production | 12 | 16.0 | 16.5 | 12 | 0.0/0.2/5.5/— | 5.5/5.5 | 48.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| long-soak t1 c1 | native-global | 238 | 265.5 | 269.4 | 239 | 0.0/0.5/64.2/60.3 | 44.2/61.3 | 1,656.0 | 185.7 | 2,020/6,144/0/1,514/0/352 | 1.4 | 0.5 | 83.2 |
| qualification t1 c1 | sqlite-production | 60 | 16.4 | 18.3 | 59 | 0.0/0.2/6.0/— | 5.5/5.7 | 48.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| qualification t1 c2 | sqlite-device | 60 | 17.4 | 17.4 | 59 | 0.0/0.2/6.1/— | 5.9/6.0 | 48.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| qualification t1 c3 | native-independent | 60 | 149.9 | 156.0 | 59 | 0.0/0.4/79.7/69.4 | 65.8/79.5 | 428.0 | 125.2 | 4,092/12,283/0/3,319/0/315 | 1.2 | 0.3 | 46.5 |
| qualification t1 c4 | native-grouped | 60 | 376.2 | 388.1 | 59 | 0.0/0.4/79.4/71.7 | 67.6/81.3 | 600.0 | 129.7 | 4,092/12,284/0/3,371/0/351 | 1.4 | 0.1 | 45.7 |
| qualification t1 c5 | native-global | 60 | 97.2 | 101.4 | 59 | 0.0/0.4/77.2/71.1 | 65.7/79.1 | 144.0 | 126.6 | 4,086/12,284/0/3,570/0/276 | 1.1 | 0.1 | 49.3 |
| rates t1 c1 | sqlite-production | 12 | 14.2 | 14.2 | 12 | 0.0/0.2/5.4/— | 5.4/5.5 | 44.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| rates t1 c2 | sqlite-device | 12 | 14.0 | 14.0 | 12 | 0.0/0.2/5.4/— | 5.4/5.5 | 44.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| rates t1 c3 | native-independent | 12 | 72.0 | 73.7 | 12 | 0.0/0.4/58.9/52.4 | 22.7/59.0 | 104.0 | 86.0 | 471/12,284/0/2,006/0/23 | 0.1 | 0.0 | 44.1 |
| rates t1 c4 | native-grouped | 12 | 72.1 | 74.2 | 12 | 0.0/0.4/60.6/52.8 | 22.9/59.9 | 100.0 | 90.4 | 471/12,284/0/2,016/0/25 | 0.1 | 0.0 | 40.1 |
| rates t1 c5 | native-global | 12 | 71.7 | 73.8 | 12 | 0.0/0.4/60.0/52.6 | 22.6/59.7 | 104.0 | 88.4 | 471/12,283/0/2,007/0/24 | 0.1 | 0.0 | 45.9 |
| rates t1 c6 | sqlite-production | 12 | 14.0 | 14.3 | 12 | 0.0/0.2/5.5/— | 5.5/5.6 | 44.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| rates t1 c7 | sqlite-device | 12 | 14.0 | 14.2 | 12 | 0.0/0.2/5.4/— | 5.5/5.6 | 48.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| rates t1 c8 | native-independent | 12 | 87.4 | 89.5 | 12 | 0.0/0.4/60.3/54.2 | 48.1/60.9 | 120.0 | 88.8 | 914/12,284/0/1,997/0/35 | 0.1 | 0.0 | 40.4 |
| rates t1 c9 | native-grouped | 12 | 87.3 | 90.3 | 12 | 0.0/0.4/61.2/55.0 | 48.3/61.0 | 120.0 | 93.4 | 917/12,284/0/2,011/0/35 | 0.1 | 0.0 | 36.8 |
| rates t1 c10 | native-global | 12 | 87.4 | 87.4 | 12 | 0.0/0.4/61.0/54.7 | 47.7/61.0 | 116.0 | 91.4 | 917/12,284/0/2,031/0/33 | 0.1 | 0.1 | 40.6 |
| rates t1 c11 | sqlite-production | 12 | 14.6 | 14.7 | 12 | 0.0/0.2/5.5/— | 5.5/5.5 | 44.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| rates t1 c12 | sqlite-device | 12 | 15.0 | 15.1 | 12 | 0.0/0.2/5.5/— | 5.6/5.7 | 44.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| rates t1 c13 | native-independent | 12 | 93.4 | 96.2 | 12 | 0.0/0.4/64.5/56.8 | 59.2/63.0 | 116.0 | 93.4 | 1,537/12,283/0/1,997/0/63 | 0.2 | 0.0 | 43.5 |
| rates t1 c14 | native-grouped | 12 | 92.5 | 95.6 | 12 | 0.0/0.4/65.3/57.9 | 60.0/64.2 | 116.0 | 98.1 | 1,538/12,284/0/1,973/0/97 | 0.4 | 0.1 | 38.2 |
| rates t1 c15 | native-global | 12 | 92.5 | 94.4 | 12 | 0.0/0.4/64.9/57.8 | 59.9/65.1 | 120.0 | 96.4 | 1,538/12,283/0/2,018/0/71 | 0.3 | 0.0 | 41.4 |
| rates t1 c16 | sqlite-production | 12 | 15.2 | 15.2 | 12 | 0.0/0.2/5.5/— | 5.5/5.6 | 48.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| rates t1 c17 | sqlite-device | 12 | 16.4 | 17.1 | 12 | 0.0/0.2/5.5/— | 5.6/5.7 | 44.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| rates t1 c18 | native-independent | 12 | 91.8 | 92.0 | 12 | 0.0/0.4/65.7/58.1 | 58.1/65.4 | 120.0 | 96.9 | 1,848/12,283/0/2,053/0/172 | 0.7 | 0.1 | 43.4 |
| rates t1 c19 | native-grouped | 12 | 96.3 | 100.6 | 12 | 0.0/0.4/67.2/59.4 | 59.7/66.6 | 124.0 | 103.7 | 1,851/12,284/0/2,300/0/172 | 0.7 | 0.1 | 39.3 |
| rates t1 c20 | native-global | 12 | 93.9 | 96.1 | 12 | 0.0/0.4/67.1/59.2 | 57.5/67.0 | 116.0 | 99.6 | 1,848/12,284/0/2,195/0/132 | 0.5 | 0.1 | 40.9 |
| rates t1 c21 | sqlite-production | 12 | 15.0 | 15.0 | 12 | 0.0/0.2/5.5/— | 5.5/5.5 | 48.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| rates t1 c22 | sqlite-device | 12 | 16.8 | 16.8 | 12 | 0.0/0.2/5.6/— | 5.7/5.7 | 48.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| rates t1 c23 | native-independent | 12 | 149.3 | 156.1 | 12 | 0.0/0.4/67.4/60.1 | 61.4/68.1 | 180.0 | 99.5 | 2,327/12,283/0/2,673/0/241 | 1.0 | 0.0 | 46.9 |
| rates t1 c24 | native-grouped | 12 | 95.1 | 98.5 | 12 | 0.0/0.4/69.4/61.3 | 61.7/71.2 | 116.0 | 104.5 | 2,333/12,284/0/2,715/0/237 | 0.9 | 0.1 | 46.0 |
| rates t1 c25 | native-global | 12 | 95.0 | 95.1 | 12 | 0.0/0.4/66.7/61.2 | 61.0/67.9 | 116.0 | 100.6 | 2,326/12,284/0/2,212/0/176 | 0.7 | 0.1 | 49.5 |
| rates t1 c26 | sqlite-production | 12 | 15.2 | 15.7 | 12 | 0.0/0.2/5.4/— | 5.5/5.5 | 48.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| rates t1 c27 | sqlite-device | 12 | 17.4 | 17.4 | 12 | 0.0/0.2/5.6/— | 5.9/5.8 | 48.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| rates t1 c28 | native-independent | 12 | 101.6 | 104.0 | 12 | 0.0/0.4/73.6/62.0 | 63.4/74.8 | 128.0 | 101.9 | 2,800/12,283/0/3,122/0/308 | 1.2 | 0.1 | 43.4 |
| rates t1 c29 | native-grouped | 12 | 102.9 | 103.2 | 12 | 0.0/0.4/72.9/63.5 | 66.2/76.6 | 132.0 | 106.3 | 2,778/12,283/0/3,164/0/313 | 1.2 | 0.1 | 40.1 |
| rates t1 c30 | native-global | 12 | 100.1 | 126.5 | 12 | 0.0/0.4/70.7/63.3 | 61.3/70.4 | 156.0 | 105.2 | 2,799/12,284/0/2,351/0/281 | 1.1 | 0.0 | 46.2 |
| rates t1 c31 | sqlite-production | 12 | 16.5 | 16.5 | 12 | 0.0/0.2/5.7/— | 5.4/5.5 | 48.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| rates t1 c32 | sqlite-device | 12 | 17.5 | 17.7 | 12 | 0.0/0.2/5.6/— | 6.1/6.1 | 48.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| rates t1 c33 | native-independent | 13 | 415.9 | 416.4 | 12 | 0.0/0.4/71.5/63.7 | 64.4/77.2 | 536.0 | 102.9 | 3,242/12,283/0/3,163/0/344 | 1.4 | 0.1 | 37.8 |
| rates t1 c34 | native-grouped | 13 | 99.5 | 100.1 | 12 | 0.0/0.4/74.5/63.9 | 66.9/77.2 | 124.0 | 107.6 | 2,979/12,283/0/3,088/0/351 | 1.3 | 0.1 | 42.1 |
| rates t1 c35 | native-global | 12 | 97.5 | 100.6 | 12 | 0.0/0.4/77.1/65.8 | 65.7/72.6 | 128.0 | 106.6 | 3,437/12,283/0/2,903/0/211 | 0.8 | 0.3 | 48.4 |
| rates t1 c36 | sqlite-production | 12 | 15.5 | 15.5 | 12 | 0.0/0.2/5.5/— | 5.4/5.5 | 40.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| rates t1 c37 | sqlite-device | 12 | 18.0 | 18.0 | 12 | 0.0/0.2/5.6/— | 6.2/6.1 | 48.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| rates t1 c38 | native-independent | 13 | 301.6 | 301.9 | 12 | 0.0/0.4/74.6/64.1 | 65.8/75.2 | 328.0 | 104.3 | 3,358/12,283/0/3,472/0/360 | 1.4 | 0.1 | 45.7 |
| rates t1 c39 | native-grouped | 13 | 144.7 | 145.2 | 12 | 0.0/0.4/74.4/63.8 | 61.8/75.3 | 168.0 | 107.8 | 2,900/12,282/0/3,112/0/346 | 1.4 | 0.1 | 40.1 |
| rates t1 c40 | native-global | 12 | 111.4 | 112.0 | 12 | 0.0/0.4/80.5/68.4 | 65.8/78.3 | 144.0 | 108.6 | 4,082/12,283/0/3,532/0/311 | 1.2 | 0.1 | 44.1 |
| refine t1 c1 | native-independent | 12 | 94.3 | 96.5 | 12 | 0.0/0.4/68.0/58.8 | 59.6/66.6 | 116.0 | 97.7 | 2,015/12,283/0/2,367/0/204 | 0.4 | 0.1 | 40.1 |
| refine t1 c2 | native-grouped | 12 | 97.5 | 99.4 | 12 | 0.0/0.4/68.2/60.0 | 60.5/68.7 | 120.0 | 103.6 | 2,012/12,283/0/2,319/0/168 | 0.7 | 0.3 | 41.7 |
| refine t1 c3 | native-global | 12 | 97.6 | 99.8 | 12 | 0.0/0.4/67.4/59.8 | 59.3/67.3 | 124.0 | 100.4 | 2,012/12,283/0/2,082/0/158 | 0.6 | 0.1 | 42.9 |
| refine t1 c4 | native-independent | 12 | 91.9 | 92.3 | 12 | 0.0/0.4/65.8/59.5 | 59.9/65.3 | 120.0 | 99.0 | 2,181/12,283/0/2,604/0/210 | 0.8 | 0.1 | 49.0 |
| refine t1 c5 | native-grouped | 12 | 99.9 | 101.3 | 12 | 0.0/0.4/70.3/60.9 | 60.7/69.3 | 124.0 | 104.5 | 2,176/12,284/0/2,597/0/207 | 0.8 | 0.1 | 47.7 |
| refine t1 c6 | native-global | 12 | 141.5 | 154.9 | 12 | 0.0/0.4/68.7/60.4 | 60.7/68.1 | 184.0 | 100.3 | 2,162/12,284/0/2,169/0/104 | 0.4 | 0.0 | 44.7 |
| refine t1 c7 | native-independent | 12 | 98.0 | 98.3 | 12 | 0.0/0.4/70.2/60.8 | 61.6/70.4 | 120.0 | 100.8 | 2,506/12,284/0/2,781/0/208 | 0.8 | 0.1 | 45.3 |
| refine t1 c8 | native-grouped | 12 | 98.5 | 99.1 | 12 | 0.0/0.4/70.7/62.2 | 59.2/73.8 | 120.0 | 106.4 | 2,506/12,283/0/3,215/0/277 | 1.1 | 0.0 | 37.2 |
| refine t1 c9 | native-global | 12 | 94.7 | 95.6 | 12 | 0.0/0.4/70.6/62.1 | 59.8/70.2 | 124.0 | 102.0 | 2,490/12,283/0/2,386/0/212 | 0.8 | 0.1 | 40.9 |
| refine t1 c10 | native-independent | 12 | 128.5 | 129.9 | 12 | 0.0/0.4/76.1/62.8 | 62.1/71.8 | 160.0 | 103.3 | 3,018/12,284/0/3,384/0/347 | 1.4 | 0.1 | 38.4 |
| refine t1 c11 | native-grouped | 13 | 202.2 | 202.9 | 12 | 0.0/0.4/73.9/63.1 | 62.4/74.1 | 228.0 | 106.9 | 2,770/12,284/0/3,357/0/369 | 1.5 | 0.1 | 39.3 |
| refine t1 c12 | native-global | 12 | 253.7 | 279.3 | 12 | 0.0/0.4/74.6/64.5 | 64.5/74.0 | 364.0 | 105.7 | 3,094/12,284/0/3,060/0/313 | 1.2 | 0.0 | 44.1 |
| shards t1 c1 | native-independent | 2 | 32.3 | 35.5 | 1 | 0.0/0.3/15.8/13.8 | 18.1/18.1 | 64.0 | 23.9 | 254/3,070/0/946/0/70 | 0.3 | 0.0 | 12.6 |
| shards t1 c2 | native-global | 2 | 31.8 | 36.3 | 1 | 0.0/0.3/16.4/14.1 | 18.3/18.3 | 64.0 | 25.9 | 241/3,070/0/949/0/70 | 0.3 | 0.0 | 14.9 |
| shards t1 c3 | native-independent | 2 | 50.6 | 52.8 | 1 | 0.0/0.3/29.1/26.4 | 28.8/28.8 | 80.0 | 47.0 | 287/6,141/0/710/0/47 | 0.2 | 0.0 | 18.4 |
| shards t1 c4 | native-global | 2 | 48.4 | 54.8 | 1 | 0.0/0.3/30.6/26.9 | 31.0/31.0 | 84.0 | 49.5 | 290/6,142/0/1,022/0/48 | 0.2 | 0.0 | 24.4 |
| shards t1 c5 | native-independent | 2 | 70.6 | 71.7 | 1 | 0.0/0.4/57.4/51.5 | 55.7/55.7 | 100.0 | 93.2 | 417/12,281/0/1,552/0/96 | 0.4 | 0.0 | 27.1 |
| shards t1 c6 | native-global | 2 | 72.3 | 72.9 | 1 | 0.0/0.4/57.7/52.1 | 59.8/59.8 | 96.0 | 95.3 | 400/12,280/0/1,950/0/72 | 0.3 | 0.0 | 42.9 |
| shards t1 c7 | native-grouped-2 | 2 | 71.2 | 73.3 | 1 | 0.0/0.4/57.7/52.3 | 58.6/58.6 | 96.0 | 97.8 | 417/12,281/0/1,468/0/48 | 0.2 | 0.1 | 32.0 |
| shards t1 c8 | native-independent | 4 | 137.0 | 160.5 | 1 | 0.0/0.5/78.8/76.2 | 76.4/76.4 | 184.0 | 178.0 | 662/18,038/0/3,064/0/71 | 0.3 | 0.0 | 80.4 |
| shards t1 c9 | native-global | 2 | 87.0 | 91.7 | 1 | 0.0/0.5/77.7/76.6 | 76.9/76.9 | 116.0 | 179.8 | 668/18,029/0/3,061/0/143 | 0.5 | 0.0 | 94.0 |
| shards t1 c10 | native-grouped-2 | 2 | 92.2 | 98.4 | 1 | 0.0/0.6/79.4/77.6 | 76.4/76.4 | 120.0 | 189.2 | 670/18,061/0/2,766/0/123 | 0.5 | 0.0 | 104.8 |
| shards t1 c11 | native-grouped-4 | 4 | 125.5 | 161.4 | 1 | 0.0/0.6/79.5/77.2 | 78.7/78.7 | 184.0 | 182.1 | 670/18,039/0/3,061/0/92 | 0.4 | 0.0 | 81.5 |
| shards t1 c12 | native-independent | 7 | 261.9 | 268.5 | 1 | 0.0/0.8/91.1/89.8 | 91.7/91.7 | 292.0 | 345.5 | 1,094/20,778/0/8,019/0/108 | 0.4 | 0.0 | 109.7 |
| shards t1 c13 | native-global | 7 | 243.9 | 268.4 | 1 | 0.0/0.9/91.4/90.2 | 91.5/91.5 | 292.0 | 346.8 | 1,094/20,778/0/7,965/0/65 | 0.3 | 0.0 | 109.7 |
| shards t1 c14 | native-grouped-2 | 7 | 270.0 | 283.6 | 1 | 0.0/1.0/92.9/91.9 | 93.9/93.9 | 300.0 | 366.6 | 1,097/20,786/0/7,920/0/153 | 0.6 | 0.0 | 109.7 |
| shards t1 c15 | native-grouped-4 | 7 | 259.3 | 272.1 | 1 | 0.0/0.9/92.4/91.4 | 93.2/93.2 | 292.0 | 358.6 | 1,096/20,782/0/7,920/0/86 | 0.3 | 0.0 | 109.7 |
| shards t1 c16 | native-grouped-8 | 7 | 255.8 | 270.2 | 1 | 0.0/0.9/92.2/90.8 | 92.6/92.6 | 292.0 | 350.1 | 1,096/20,780/0/8,028/0/65 | 0.3 | 0.0 | 109.7 |
| shards t1 c17 | native-independent | 12 | 524.1 | 528.3 | 1 | 0.0/1.5/132.8/103.2 | 135.2/135.2 | 548.0 | 687.5 | 1,998/22,826/0/15,768/0/126 | 0.5 | 0.0 | 107.6 |
| shards t1 c18 | native-global | 2 | 149.5 | 154.7 | 1 | 0.0/1.5/133.3/103.7 | 134.9/134.9 | 180.0 | 686.6 | 1,996/22,823/0/15,719/0/45 | 0.2 | 0.0 | 107.6 |
| shards t1 c19 | native-grouped-2 | 13 | 434.1 | 449.2 | 1 | 0.0/1.7/135.3/105.9 | 137.1/137.1 | 520.0 | 718.4 | 1,998/22,824/0/15,743/0/85 | 0.3 | 0.0 | 107.6 |
| shards t1 c20 | native-grouped-4 | 13 | 516.9 | 522.1 | 1 | 0.0/1.6/135.2/105.6 | 137.2/137.2 | 544.0 | 707.3 | 1,996/22,823/0/15,744/0/110 | 0.4 | 0.0 | 107.6 |
| shards t1 c21 | native-grouped-8 | 12 | 437.6 | 466.8 | 1 | 0.0/1.5/134.4/104.9 | 137.2/137.2 | 524.0 | 696.6 | 2,005/22,848/0/15,782/0/150 | 0.6 | 0.0 | 107.6 |
| smoke t1 c1 | sqlite-production | 6 | 14.1 | 14.5 | 0 | 0.0/0.2/5.1/— | —/— | 48.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| smoke t1 c2 | sqlite-device | 8 | 14.8 | 15.0 | 0 | 0.0/0.2/5.2/— | —/— | 48.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| smoke t1 c3 | native-independent | 9 | 68.8 | 70.1 | 0 | 0.0/0.4/16.7/12.9 | —/— | 100.0 | 85.9 | 246/2,802/0/1,977/0/0 | 0.0 | 0.0 | 13.1 |
| smoke t1 c4 | native-grouped | 9 | 73.8 | 74.6 | 0 | 0.0/0.4/17.3/13.4 | —/— | 104.0 | 92.7 | 246/2,802/0/1,982/0/0 | 0.0 | 0.0 | 13.1 |
| smoke t1 c5 | native-global | 14 | 69.0 | 70.2 | 0 | 0.0/0.4/16.9/13.0 | —/— | 96.0 | 88.3 | 246/2,802/0/1,977/0/0 | 0.0 | 0.0 | 13.1 |
| soak t1 c1 | sqlite-production | 119 | 15.4 | 16.7 | 119 | 0.0/0.2/6.6/— | 5.5/6.0 | 60.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| soak t1 c2 | sqlite-device | 119 | 15.8 | 17.8 | 119 | 0.0/0.2/6.7/— | 5.8/6.3 | 52.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| soak t1 c3 | native-independent | 119 | 608.1 | 612.6 | 119 | 0.0/0.4/82.1/72.3 | 70.5/80.7 | 1,956.0 | 155.7 | 4,084/12,284/0/3,055/0/274 | 1.1 | 0.4 | 52.1 |
| soak t1 c4 | native-grouped | 119 | 98.1 | 109.9 | 119 | 0.0/0.4/82.4/75.4 | 73.0/85.1 | 140.0 | 161.1 | 4,088/12,284/0/3,455/0/374 | 1.5 | 0.1 | 46.4 |
| soak t1 c5 | native-global | 119 | 670.3 | 679.2 | 119 | 0.0/0.4/80.3/74.3 | 70.5/81.6 | 2,280.0 | 158.3 | 4,090/12,284/0/2,935/0/281 | 1.1 | 0.4 | 49.8 |

</details>

<details>
<summary>Shard writer stages</summary>

Preparation, append, sync and publication report cumulative writer measurements divided by scheduler groups. Shared WAL waits observed by individual shard workers can overlap and differ from the domain's actual physical sync time. Wall time includes the remaining runtime and storage work. These stage means describe a different interval from offered-to-completion percentiles.

| Case | Mode | Scheduler groups | Requests/group | Wall ms/group | Prepare ms/group | Append ms/group | Sync ms/group | Data sync ms/group | Publish ms/group | Preparation rejections | Ambiguous groups |
|---|---|---|---|---|---|---|---|---|---|---|---|
| checkpoint t1 c1 | native-checkpoint-stress | 3,524 | 1.99 | 34.621 | 0.508 | 4.111 | 14.311 | 8.859 | 0.024 | 0 | 0 |
| checkpoint t1 c2 | native-checkpoint-stress | 3,379 | 1.99 | 36.023 | 0.483 | 3.572 | 15.259 | 9.685 | 0.016 | 0 | 0 |
| checkpoint t1 c3 | native-overflow | 5,904 | 1.32 | 15.861 | 0.189 | 3.091 | 9.980 | 0.977 | 0.020 | 0 | 0 |
| checkpoint t1 c4 | native-global | 0 | — | — | — | — | — | — | — | 0 | 0 |
| component-profile t1 c1 | native-independent | 9,380 | 1.02 | 8.163 | 0.322 | 0.697 | 5.651 | 0.566 | 0.022 | 0 | 0 |
| component-profile t1 c2 | native-independent | 9,332 | 1.03 | 8.179 | 0.338 | 0.765 | 5.586 | 0.499 | 0.015 | 0 | 0 |
| component-profile t1 c3 | native-global | 14,668 | 1.06 | 12.534 | 0.287 | 0.000 | 10.589 | 0.670 | 0.023 | 0 | 0 |
| component-profile t1 c4 | native-global | 14,902 | 1.05 | 10.891 | 0.158 | 0.000 | 9.638 | 0.557 | 0.007 | 0 | 0 |
| dwell t1 c1 | native-grouped | 160 | 1.00 | 7.097 | 0.399 | 0.000 | 5.200 | 0.000 | 0.011 | 0 | 0 |
| dwell t1 c2 | native-global | 160 | 1.00 | 7.338 | 0.425 | 0.000 | 5.348 | 0.000 | 0.014 | 0 | 0 |
| dwell t1 c3 | native-grouped | 160 | 1.00 | 7.034 | 0.388 | 0.000 | 5.188 | 0.000 | 0.012 | 0 | 0 |
| dwell t1 c4 | native-global | 160 | 1.00 | 6.953 | 0.236 | 0.000 | 5.522 | 0.000 | 0.008 | 0 | 0 |
| dwell t1 c5 | native-grouped | 160 | 1.00 | 13.703 | 0.234 | 0.000 | 11.319 | 0.000 | 0.009 | 0 | 0 |
| dwell t1 c6 | native-global | 160 | 1.00 | 12.649 | 0.176 | 0.000 | 10.218 | 0.000 | 0.008 | 0 | 0 |
| dwell t1 c7 | native-grouped | 160 | 1.00 | 10.050 | 0.448 | 0.000 | 7.789 | 0.000 | 0.015 | 0 | 0 |
| dwell t1 c8 | native-global | 160 | 1.00 | 8.033 | 0.486 | 0.000 | 5.731 | 0.000 | 0.016 | 0 | 0 |
| dwell t1 c9 | native-grouped | 160 | 1.00 | 7.592 | 0.418 | 0.000 | 5.571 | 0.000 | 0.015 | 0 | 0 |
| dwell t1 c10 | native-global | 160 | 1.00 | 7.769 | 0.468 | 0.000 | 5.605 | 0.000 | 0.013 | 0 | 0 |
| dwell t1 c11 | native-grouped | 160 | 1.00 | 12.667 | 0.159 | 0.000 | 10.839 | 0.000 | 0.008 | 0 | 0 |
| dwell t1 c12 | native-global | 160 | 1.00 | 13.199 | 0.203 | 0.000 | 10.233 | 0.000 | 0.048 | 0 | 0 |
| dwell t1 c13 | native-grouped | 160 | 1.00 | 10.001 | 0.234 | 0.000 | 8.223 | 0.000 | 0.009 | 0 | 0 |
| dwell t1 c14 | native-global | 160 | 1.00 | 9.892 | 0.305 | 0.000 | 7.898 | 0.000 | 0.015 | 0 | 0 |
| dwell t1 c15 | native-grouped | 160 | 1.00 | 10.508 | 0.253 | 0.000 | 8.739 | 0.000 | 0.011 | 0 | 0 |
| dwell t1 c16 | native-global | 160 | 1.00 | 11.732 | 0.343 | 0.000 | 9.527 | 0.000 | 0.018 | 0 | 0 |
| dwell t1 c17 | native-grouped | 1,081 | 1.20 | 23.472 | 0.259 | 0.000 | 20.923 | 0.957 | 0.012 | 0 | 0 |
| dwell t1 c18 | native-global | 1,258 | 1.03 | 10.657 | 0.158 | 0.000 | 9.145 | 0.499 | 0.007 | 0 | 0 |
| dwell t1 c19 | native-grouped | 1,098 | 1.18 | 22.735 | 0.223 | 0.000 | 20.280 | 0.990 | 0.011 | 0 | 0 |
| dwell t1 c20 | native-global | 947 | 1.37 | 32.927 | 0.289 | 0.000 | 30.044 | 1.109 | 0.013 | 0 | 0 |
| dwell t1 c21 | native-grouped | 997 | 1.30 | 29.798 | 0.221 | 0.000 | 27.103 | 1.069 | 0.009 | 0 | 0 |
| dwell t1 c22 | native-global | 1,099 | 1.18 | 21.597 | 0.205 | 0.000 | 19.784 | 0.447 | 0.009 | 0 | 0 |
| dwell t1 c23 | native-grouped | 1,040 | 1.25 | 26.178 | 0.243 | 0.000 | 23.533 | 0.946 | 0.012 | 0 | 0 |
| dwell t1 c24 | native-global | 973 | 1.34 | 30.861 | 0.306 | 0.000 | 28.418 | 0.594 | 0.014 | 0 | 0 |
| dwell t1 c25 | native-grouped | 905 | 1.44 | 35.837 | 0.174 | 0.000 | 32.969 | 1.109 | 0.005 | 0 | 0 |
| dwell t1 c26 | native-global | 1,210 | 1.07 | 13.563 | 0.203 | 0.000 | 10.957 | 0.344 | 0.008 | 0 | 0 |
| dwell t1 c27 | native-grouped | 1,093 | 1.19 | 22.572 | 0.246 | 0.000 | 20.093 | 0.885 | 0.011 | 0 | 0 |
| dwell t1 c28 | native-global | 1,257 | 1.03 | 10.831 | 0.191 | 0.000 | 9.219 | 0.406 | 0.013 | 0 | 0 |
| dwell t1 c29 | native-grouped | 1,078 | 1.21 | 24.263 | 0.224 | 0.000 | 21.623 | 0.892 | 0.012 | 0 | 0 |
| dwell t1 c30 | native-global | 1,257 | 1.03 | 10.759 | 0.170 | 0.000 | 9.172 | 0.357 | 0.010 | 0 | 0 |
| dwell t1 c31 | native-grouped | 1,121 | 1.16 | 21.391 | 0.238 | 0.000 | 18.886 | 0.869 | 0.013 | 0 | 0 |
| dwell t1 c32 | native-global | 1,258 | 1.03 | 10.593 | 0.219 | 0.000 | 8.969 | 0.458 | 0.010 | 0 | 0 |
| fixed-per-shard t1 c1 | native-independent | 200 | 1.00 | 6.972 | 0.450 | 0.242 | 5.036 | 0.228 | 0.014 | 0 | 0 |
| fixed-per-shard t1 c2 | native-global | 200 | 1.00 | 7.372 | 0.509 | 0.000 | 5.522 | 0.132 | 0.016 | 0 | 0 |
| fixed-per-shard t1 c3 | native-independent | 398 | 1.01 | 7.030 | 0.456 | 0.222 | 4.949 | 0.333 | 0.015 | 0 | 0 |
| fixed-per-shard t1 c4 | native-global | 399 | 1.00 | 7.397 | 0.436 | 0.000 | 5.631 | 0.256 | 0.016 | 0 | 0 |
| fixed-per-shard t1 c5 | native-independent | 784 | 1.02 | 7.856 | 0.313 | 0.499 | 5.483 | 0.607 | 0.016 | 0 | 0 |
| fixed-per-shard t1 c6 | native-global | 784 | 1.02 | 8.318 | 0.261 | 0.000 | 6.586 | 0.560 | 0.014 | 0 | 0 |
| fixed-per-shard t1 c7 | native-independent | 1,277 | 1.25 | 21.619 | 0.223 | 3.954 | 14.215 | 2.002 | 0.008 | 0 | 0 |
| fixed-per-shard t1 c8 | native-global | 1,419 | 1.13 | 14.508 | 0.206 | 0.000 | 11.532 | 1.214 | 0.009 | 0 | 0 |
| fixed-per-shard t1 c9 | native-independent | 1,867 | 1.71 | 39.958 | 0.243 | 11.060 | 22.479 | 3.180 | 0.007 | 0 | 0 |
| fixed-per-shard t1 c10 | native-global | 2,818 | 1.14 | 14.000 | 0.140 | 0.000 | 11.651 | 1.464 | 0.006 | 0 | 0 |
| fixed-per-shard t1 c11 | native-independent | 2,605 | 1.97 | 75.415 | 0.352 | 25.602 | 40.652 | 1.878 | 0.010 | 0 | 0 |
| fixed-per-shard t1 c12 | native-global | 5,040 | 1.27 | 20.407 | 0.190 | 0.000 | 16.419 | 2.060 | 0.006 | 0 | 0 |
| fixed-total t1 c1 | native-independent | 693 | 1.87 | 7.232 | 0.357 | 0.100 | 5.124 | 0.565 | 0.012 | 0 | 0 |
| fixed-total t1 c2 | native-global | 601 | 2.12 | 8.304 | 0.444 | 0.000 | 5.912 | 0.537 | 0.014 | 0 | 0 |
| fixed-total t1 c3 | native-independent | 850 | 1.53 | 10.362 | 0.436 | 1.709 | 6.033 | 0.820 | 0.024 | 0 | 0 |
| fixed-total t1 c4 | native-global | 760 | 1.71 | 12.098 | 0.487 | 0.000 | 9.311 | 0.726 | 0.026 | 0 | 0 |
| fixed-total t1 c5 | native-independent | 953 | 1.36 | 16.146 | 0.315 | 2.802 | 10.094 | 1.595 | 0.014 | 0 | 0 |
| fixed-total t1 c6 | native-global | 1,128 | 1.15 | 11.322 | 0.251 | 0.000 | 9.247 | 0.871 | 0.014 | 0 | 0 |
| fixed-total t1 c7 | native-independent | 1,157 | 1.12 | 18.459 | 0.204 | 3.443 | 12.829 | 0.869 | 0.010 | 0 | 0 |
| fixed-total t1 c8 | native-global | 1,258 | 1.03 | 10.742 | 0.205 | 0.000 | 9.092 | 0.421 | 0.011 | 0 | 0 |
| fixed-total t1 c9 | native-independent | 1,300 | 1.00 | 19.169 | 0.140 | 3.991 | 13.919 | 0.000 | 0.007 | 0 | 0 |
| fixed-total t1 c10 | native-global | 1,300 | 1.00 | 10.462 | 0.126 | 0.000 | 9.250 | 0.000 | 0.006 | 0 | 0 |
| fixed-total t1 c11 | native-independent | 1,300 | 1.00 | 20.999 | 0.114 | 4.464 | 15.131 | 0.000 | 0.007 | 0 | 0 |
| fixed-total t1 c12 | native-global | 1,300 | 1.00 | 11.639 | 0.105 | 0.000 | 9.730 | 0.000 | 0.006 | 0 | 0 |
| headline t1 c3 | native-independent | 10,124 | 1.54 | 20.836 | 0.294 | 3.858 | 13.559 | 0.989 | 0.016 | 0 | 0 |
| headline t1 c4 | native-grouped | 8,282 | 1.81 | 28.113 | 0.312 | 0.000 | 24.319 | 1.299 | 0.014 | 0 | 0 |
| headline t1 c5 | native-global | 12,033 | 1.30 | 14.561 | 0.241 | 0.000 | 12.288 | 0.709 | 0.013 | 0 | 0 |
| headline t2 c5 | native-global | 13,061 | 1.19 | 12.079 | 0.271 | 0.000 | 10.113 | 0.667 | 0.015 | 0 | 0 |
| headline t2 c4 | native-grouped | 10,260 | 1.52 | 20.432 | 0.333 | 0.000 | 17.437 | 0.970 | 0.022 | 0 | 0 |
| headline t2 c3 | native-independent | 11,386 | 1.37 | 17.132 | 0.359 | 3.395 | 10.721 | 0.927 | 0.023 | 0 | 0 |
| long-soak t1 c1 | native-global | 291,909 | 1.07 | 12.990 | 0.211 | 0.000 | 10.959 | 0.575 | 0.009 | 0 | 0 |
| qualification t1 c3 | native-independent | 55,960 | 1.39 | 17.406 | 0.316 | 3.497 | 10.958 | 0.815 | 0.025 | 0 | 0 |
| qualification t1 c4 | native-grouped | 49,647 | 1.56 | 21.500 | 0.310 | 0.000 | 18.264 | 0.947 | 0.023 | 0 | 0 |
| qualification t1 c5 | native-global | 65,964 | 1.18 | 11.666 | 0.267 | 0.000 | 9.642 | 0.605 | 0.014 | 0 | 0 |
| rates t1 c3 | native-independent | 1,920 | 1.00 | 6.285 | 0.422 | 0.202 | 4.797 | 0.040 | 0.018 | 0 | 0 |
| rates t1 c4 | native-grouped | 1,920 | 1.00 | 6.833 | 0.432 | 0.000 | 5.526 | 0.030 | 0.019 | 0 | 0 |
| rates t1 c5 | native-global | 1,920 | 1.00 | 6.804 | 0.432 | 0.000 | 5.467 | 0.033 | 0.020 | 0 | 0 |
| rates t1 c8 | native-independent | 4,794 | 1.00 | 6.848 | 0.445 | 0.261 | 4.993 | 0.272 | 0.021 | 0 | 0 |
| rates t1 c9 | native-grouped | 4,791 | 1.00 | 7.116 | 0.426 | 0.000 | 5.622 | 0.208 | 0.023 | 0 | 0 |
| rates t1 c10 | native-global | 4,792 | 1.00 | 6.977 | 0.345 | 0.000 | 5.648 | 0.197 | 0.020 | 0 | 0 |
| rates t1 c13 | native-independent | 9,395 | 1.02 | 7.965 | 0.352 | 0.675 | 5.430 | 0.545 | 0.024 | 0 | 0 |
| rates t1 c14 | native-grouped | 9,247 | 1.04 | 9.215 | 0.328 | 0.000 | 7.282 | 0.554 | 0.023 | 0 | 0 |
| rates t1 c15 | native-global | 9,370 | 1.02 | 8.734 | 0.341 | 0.000 | 6.924 | 0.461 | 0.023 | 0 | 0 |
| rates t1 c18 | native-independent | 11,200 | 1.07 | 10.079 | 0.284 | 1.618 | 6.590 | 0.568 | 0.027 | 0 | 0 |
| rates t1 c19 | native-grouped | 10,519 | 1.14 | 13.231 | 0.278 | 0.000 | 11.196 | 0.643 | 0.017 | 0 | 0 |
| rates t1 c20 | native-global | 11,262 | 1.07 | 10.009 | 0.274 | 0.000 | 8.313 | 0.505 | 0.020 | 0 | 0 |
| rates t1 c23 | native-independent | 11,542 | 1.35 | 16.485 | 0.347 | 3.389 | 10.285 | 0.881 | 0.027 | 0 | 0 |
| rates t1 c24 | native-grouped | 10,520 | 1.48 | 19.545 | 0.341 | 0.000 | 16.635 | 0.921 | 0.026 | 0 | 0 |
| rates t1 c25 | native-global | 13,044 | 1.20 | 12.187 | 0.277 | 0.000 | 10.188 | 0.623 | 0.018 | 0 | 0 |
| rates t1 c28 | native-independent | 11,479 | 1.67 | 19.512 | 0.357 | 4.064 | 12.020 | 1.141 | 0.026 | 0 | 0 |
| rates t1 c29 | native-grouped | 10,073 | 1.90 | 23.442 | 0.386 | 0.000 | 19.713 | 1.281 | 0.025 | 0 | 0 |
| rates t1 c30 | native-global | 14,803 | 1.30 | 12.168 | 0.269 | 0.000 | 10.152 | 0.684 | 0.015 | 0 | 0 |
| rates t1 c33 | native-independent | 11,386 | 1.99 | 21.115 | 0.338 | 4.333 | 13.045 | 1.335 | 0.018 | 0 | 0 |
| rates t1 c34 | native-grouped | 10,253 | 2.00 | 23.512 | 0.344 | 0.000 | 19.921 | 1.296 | 0.021 | 0 | 0 |
| rates t1 c35 | native-global | 16,018 | 1.50 | 12.925 | 0.242 | 0.000 | 10.905 | 0.782 | 0.012 | 0 | 0 |
| rates t1 c38 | native-independent | 11,731 | 2.00 | 20.563 | 0.298 | 4.148 | 12.956 | 1.298 | 0.014 | 0 | 0 |
| rates t1 c39 | native-grouped | 9,906 | 2.00 | 24.354 | 0.314 | 0.000 | 20.964 | 1.278 | 0.013 | 0 | 0 |
| rates t1 c40 | native-global | 15,280 | 1.93 | 15.528 | 0.308 | 0.000 | 12.884 | 1.027 | 0.011 | 0 | 0 |
| refine t1 c1 | native-independent | 11,243 | 1.17 | 13.507 | 0.323 | 2.507 | 8.613 | 0.761 | 0.027 | 0 | 0 |
| refine t1 c2 | native-grouped | 10,225 | 1.29 | 17.494 | 0.399 | 0.000 | 14.525 | 0.917 | 0.027 | 0 | 0 |
| refine t1 c3 | native-global | 11,719 | 1.13 | 11.896 | 0.347 | 0.000 | 9.657 | 0.671 | 0.021 | 0 | 0 |
| refine t1 c4 | native-independent | 10,879 | 1.32 | 17.076 | 0.347 | 3.332 | 10.816 | 0.891 | 0.026 | 0 | 0 |
| refine t1 c5 | native-grouped | 10,098 | 1.43 | 19.708 | 0.389 | 0.000 | 16.555 | 0.982 | 0.029 | 0 | 0 |
| refine t1 c6 | native-global | 12,297 | 1.17 | 12.387 | 0.327 | 0.000 | 10.129 | 0.715 | 0.019 | 0 | 0 |
| refine t1 c7 | native-independent | 11,134 | 1.51 | 18.899 | 0.384 | 3.689 | 11.865 | 1.075 | 0.023 | 0 | 0 |
| refine t1 c8 | native-grouped | 9,819 | 1.71 | 22.959 | 0.394 | 0.000 | 19.298 | 1.219 | 0.026 | 0 | 0 |
| refine t1 c9 | native-global | 13,278 | 1.27 | 13.112 | 0.321 | 0.000 | 10.779 | 0.744 | 0.017 | 0 | 0 |
| refine t1 c10 | native-independent | 10,580 | 1.97 | 22.651 | 0.416 | 4.497 | 13.867 | 1.464 | 0.022 | 0 | 0 |
| refine t1 c11 | native-grouped | 9,480 | 2.00 | 25.445 | 0.432 | 0.000 | 21.205 | 1.453 | 0.024 | 0 | 0 |
| refine t1 c12 | native-global | 14,386 | 1.50 | 14.376 | 0.330 | 0.000 | 11.801 | 0.895 | 0.014 | 0 | 0 |
| shards t1 c1 | native-independent | 672 | 1.93 | 7.515 | 0.478 | 0.118 | 5.015 | 0.594 | 0.015 | 0 | 0 |
| shards t1 c2 | native-global | 617 | 1.97 | 8.291 | 0.504 | 0.000 | 5.852 | 0.519 | 0.015 | 0 | 0 |
| shards t1 c3 | native-independent | 897 | 1.45 | 10.156 | 0.466 | 1.813 | 5.769 | 0.686 | 0.027 | 0 | 0 |
| shards t1 c4 | native-global | 816 | 1.59 | 11.549 | 0.529 | 0.000 | 8.814 | 0.768 | 0.018 | 0 | 0 |
| shards t1 c5 | native-independent | 960 | 1.35 | 17.079 | 0.415 | 3.141 | 10.120 | 1.558 | 0.031 | 0 | 0 |
| shards t1 c6 | native-global | 1,094 | 1.19 | 12.355 | 0.323 | 0.000 | 9.924 | 0.989 | 0.013 | 0 | 0 |
| shards t1 c7 | native-grouped-2 | 886 | 1.47 | 19.484 | 0.389 | 0.000 | 15.846 | 1.553 | 0.027 | 0 | 0 |
| shards t1 c8 | native-independent | 1,160 | 1.12 | 19.133 | 0.234 | 3.543 | 12.951 | 1.025 | 0.013 | 0 | 0 |
| shards t1 c9 | native-global | 1,256 | 1.04 | 10.916 | 0.209 | 0.000 | 9.176 | 0.554 | 0.011 | 0 | 0 |
| shards t1 c10 | native-grouped-2 | 1,091 | 1.19 | 23.158 | 0.249 | 0.000 | 20.310 | 1.165 | 0.012 | 0 | 0 |
| shards t1 c11 | native-grouped-4 | 1,171 | 1.11 | 17.674 | 0.223 | 0.000 | 15.535 | 0.925 | 0.009 | 0 | 0 |
| shards t1 c12 | native-independent | 1,254 | 1.04 | 20.875 | 0.119 | 4.296 | 15.111 | 0.000 | 0.007 | 0 | 0 |
| shards t1 c13 | native-global | 1,290 | 1.01 | 10.332 | 0.125 | 0.000 | 9.124 | 0.000 | 0.006 | 0 | 0 |
| shards t1 c14 | native-grouped-2 | 1,239 | 1.05 | 22.056 | 0.137 | 0.000 | 20.856 | 0.000 | 0.006 | 0 | 0 |
| shards t1 c15 | native-grouped-4 | 1,225 | 1.06 | 24.932 | 0.129 | 0.000 | 23.436 | 0.000 | 0.006 | 0 | 0 |
| shards t1 c16 | native-grouped-8 | 1,272 | 1.02 | 15.472 | 0.119 | 0.000 | 14.107 | 0.000 | 0.005 | 0 | 0 |
| shards t1 c17 | native-independent | 1,282 | 1.01 | 24.700 | 0.111 | 5.559 | 17.330 | 0.000 | 0.007 | 0 | 0 |
| shards t1 c18 | native-global | 1,300 | 1.00 | 10.517 | 0.112 | 0.000 | 9.101 | 0.000 | 0.006 | 0 | 0 |
| shards t1 c19 | native-grouped-2 | 1,296 | 1.00 | 18.932 | 0.115 | 0.000 | 17.466 | 0.000 | 0.005 | 0 | 0 |
| shards t1 c20 | native-grouped-4 | 1,279 | 1.02 | 27.967 | 0.114 | 0.000 | 26.048 | 0.000 | 0.007 | 0 | 0 |
| shards t1 c21 | native-grouped-8 | 1,286 | 1.01 | 22.690 | 0.122 | 0.000 | 21.191 | 0.000 | 0.006 | 0 | 0 |
| smoke t1 c3 | native-independent | 160 | 1.00 | 6.790 | 0.302 | 0.191 | 5.055 | 0.000 | 0.011 | 0 | 0 |
| smoke t1 c4 | native-grouped | 145 | 1.10 | 26.589 | 0.296 | 0.000 | 24.392 | 0.000 | 0.017 | 0 | 0 |
| smoke t1 c5 | native-global | 160 | 1.00 | 7.018 | 0.330 | 0.000 | 5.371 | 0.000 | 0.013 | 0 | 0 |
| soak t1 c3 | native-independent | 116,537 | 1.34 | 16.131 | 0.324 | 3.334 | 10.189 | 0.762 | 0.027 | 0 | 0 |
| soak t1 c4 | native-grouped | 100,421 | 1.55 | 21.099 | 0.271 | 0.000 | 18.095 | 0.910 | 0.017 | 0 | 0 |
| soak t1 c5 | native-global | 131,400 | 1.19 | 11.805 | 0.244 | 0.000 | 9.920 | 0.636 | 0.014 | 0 | 0 |

</details>

<details>
<summary>Waiting and outstanding requests</summary>

First and last quarter values are medians of end-of-second queued and executing requests. Harness queue and service p99 cover reads and writes. Writer p50/p95/p99 wait and acknowledgement use runtime histogram bounds after excluding setup. Differences between early and late backlog can coexist with temporary spikes.

| Case | Mode | First-quarter backlog R/W | Last-quarter R/W | Max backlog R/W | End-window R/W | Runtime writer wait p50/95/99 ms | Ack p50/95/99 ms | Harness queue p99 R/W ms | Service p99 R/W ms | Generator lag p99 ms | Voluntary switches | Involuntary switches |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| checkpoint t1 c1 | native-checkpoint-stress | 0.0/104.0 | 0.0/134.0 | 5.0/138.0 | 0/134 | 50.000/250.000/250.000 | 250.000/250.000/250.000 | 4.98/603.98 | 5.24/134.22 | 2.36 | 151,350 | 217,404 |
| checkpoint t1 c2 | native-checkpoint-stress | 0.0/101.0 | 0.0/129.0 | 7.0/143.0 | 0/123 | 50.000/250.000/250.000 | 250.000/250.000/250.000 | 3.41/671.09 | 4.98/142.61 | 1.18 | 145,192 | 191,156 |
| checkpoint t1 c3 | native-overflow | 0.0/9.0 | 0.0/8.0 | 7.0/21.0 | 0/12 | 10.000/50.000/250.000 | 50.000/50.000/250.000 | 5.24/117.44 | 5.51/159.38 | 1.90 | 79,500 | 226,932 |
| checkpoint t1 c4 | native-global | 0.0/0.0 | 0.0/0.0 | 3.0/0.0 | 0/0 | — | — | 0.52/— | 0.72/— | 1.90 | 2,918 | 160,416 |
| component-profile t1 c1 | native-independent | 0.0/1.0 | 0.0/1.0 | 2.0/7.0 | 0/1 | 0.025/10.000/50.000 | 10.000/50.000/250.000 | 1.31/2.62 | 1.57/83.89 | 2.23 | 91,254 | 263,348 |
| component-profile t1 c2 | native-independent | 0.0/0.0 | 0.0/1.0 | 2.0/7.0 | 0/3 | 0.025/10.000/50.000 | 10.000/50.000/250.000 | 1.31/1.38 | 2.75/71.30 | 1.51 | 91,519 | 287,009 |
| component-profile t1 c3 | native-global | 0.0/3.0 | 0.0/3.0 | 27.0/21.0 | 0/2 | 0.025/50.000/250.000 | 50.000/50.000/250.000 | 1.57/9.96 | 1.97/109.05 | 2.36 | 110,973 | 436,354 |
| component-profile t1 c4 | native-global | 0.0/2.0 | 0.0/3.0 | 7.0/18.0 | 0/3 | 0.010/50.000/50.000 | 10.000/50.000/250.000 | 0.33/0.95 | 1.51/83.89 | 0.39 | 126,656 | 436,513 |
| dwell t1 c1 | native-grouped | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.025/0.100/0.250 | 10.000/10.000/50.000 | 0.46/0.46 | 2.62/12.58 | 1.84 | 13,452 | 26,024 |
| dwell t1 c2 | native-global | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.025/0.100/0.250 | 10.000/10.000/50.000 | 0.23/0.36 | 2.75/13.63 | 1.57 | 11,770 | 22,534 |
| dwell t1 c3 | native-grouped | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.025/0.100/0.250 | 10.000/10.000/50.000 | 0.51/1.97 | 2.10/11.53 | 2.49 | 3,355 | 5,439 |
| dwell t1 c4 | native-global | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.010/0.050/0.250 | 10.000/10.000/50.000 | 0.11/0.69 | 2.10/17.83 | 1.57 | 3,339 | 5,359 |
| dwell t1 c5 | native-grouped | 0.0/0.0 | 5.0/1.0 | 5.0/1.0 | 5/1 | 0.010/5.000/10.000 | 50.000/50.000/50.000 | 7.86/4.46 | 13.11/54.53 | 7.34 | 4,052 | 7,141 |
| dwell t1 c6 | native-global | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.010/5.000/10.000 | 50.000/50.000/250.000 | 8.39/7.34 | 14.68/56.62 | 7.08 | 3,581 | 5,690 |
| dwell t1 c7 | native-grouped | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.025/0.050/0.250 | 10.000/50.000/50.000 | 0.24/0.36 | 2.88/31.46 | 3.01 | 3,492 | 5,710 |
| dwell t1 c8 | native-global | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.025/0.250/1.000 | 10.000/50.000/50.000 | 0.75/0.49 | 3.41/16.78 | 4.98 | 3,315 | 6,015 |
| dwell t1 c9 | native-grouped | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.025/0.050/0.500 | 10.000/10.000/50.000 | 0.20/0.16 | 2.49/14.16 | 1.64 | 3,344 | 5,482 |
| dwell t1 c10 | native-global | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.025/0.050/0.250 | 10.000/10.000/50.000 | 0.19/0.38 | 2.62/15.20 | 1.64 | 3,321 | 5,496 |
| dwell t1 c11 | native-grouped | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.010/1.000/2.000 | 50.000/50.000/50.000 | 2.75/1.84 | 4.46/27.26 | 4.19 | 3,347 | 6,703 |
| dwell t1 c12 | native-global | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.025/5.000/10.000 | 10.000/50.000/250.000 | 9.96/4.72 | 16.25/62.91 | 7.08 | 3,330 | 6,582 |
| dwell t1 c13 | native-grouped | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.025/0.050/0.250 | 10.000/50.000/50.000 | 0.62/0.19 | 2.75/25.17 | 2.36 | 3,551 | 5,719 |
| dwell t1 c14 | native-global | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.025/0.100/0.250 | 10.000/50.000/50.000 | 0.44/1.05 | 2.75/24.12 | 3.54 | 3,612 | 6,973 |
| dwell t1 c15 | native-grouped | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.025/0.100/0.500 | 10.000/50.000/50.000 | 0.31/0.20 | 2.62/28.31 | 2.49 | 3,454 | 5,790 |
| dwell t1 c16 | native-global | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.050/0.100/0.250 | 50.000/50.000/50.000 | 0.62/0.95 | 2.36/25.17 | 3.15 | 3,448 | 6,357 |
| dwell t1 c17 | native-grouped | 0.0/7.0 | 0.0/30.0 | 1.0/30.0 | 0/30 | 5.000/50.000/250.000 | 50.000/250.000/250.000 | 0.72/209.72 | 2.49/218.10 | 0.66 | 18,991 | 35,774 |
| dwell t1 c18 | native-global | 0.0/3.0 | 0.0/10.0 | 1.0/10.0 | 0/10 | 0.010/10.000/50.000 | 50.000/50.000/250.000 | 0.44/0.41 | 1.97/109.05 | 0.28 | 11,423 | 35,089 |
| dwell t1 c19 | native-grouped | 1.0/7.0 | 0.0/29.0 | 1.0/29.0 | 0/29 | 5.000/50.000/250.000 | 50.000/250.000/250.000 | 0.82/209.72 | 2.88/184.55 | 0.59 | 19,154 | 37,015 |
| dwell t1 c20 | native-global | 1.0/17.0 | 0.0/29.0 | 1.0/29.0 | 0/29 | 50.000/50.000/250.000 | 50.000/250.000/250.000 | 0.88/109.05 | 2.88/201.33 | 0.36 | 11,264 | 35,046 |
| dwell t1 c21 | native-grouped | 0.0/8.0 | 0.0/30.0 | 1.0/30.0 | 0/30 | 10.000/50.000/250.000 | 50.000/250.000/250.000 | 1.02/218.10 | 2.88/226.49 | 0.04 | 20,318 | 36,544 |
| dwell t1 c22 | native-global | 0.0/8.0 | 0.0/8.0 | 0.0/8.0 | 0/8 | 5.000/50.000/250.000 | 50.000/250.000/250.000 | 0.92/23.07 | 2.49/104.86 | 0.92 | 10,973 | 35,079 |
| dwell t1 c23 | native-grouped | 1.0/10.0 | 0.0/31.0 | 1.0/31.0 | 0/31 | 10.000/50.000/250.000 | 50.000/250.000/250.000 | 0.95/176.16 | 2.36/192.94 | 0.66 | 19,289 | 37,643 |
| dwell t1 c24 | native-global | 1.0/7.0 | 0.0/10.0 | 1.0/27.0 | 0/10 | 50.000/50.000/250.000 | 50.000/250.000/250.000 | 0.62/60.82 | 2.23/142.61 | 0.79 | 11,262 | 34,190 |
| dwell t1 c25 | native-grouped | 0.0/8.0 | 0.0/27.0 | 2.0/39.0 | 0/27 | 50.000/250.000/250.000 | 250.000/250.000/250.000 | 0.79/251.66 | 2.49/234.88 | 0.04 | 23,004 | 35,545 |
| dwell t1 c26 | native-global | 0.0/2.0 | 18.0/24.0 | 18.0/24.0 | 18/24 | 0.010/50.000/250.000 | 50.000/50.000/250.000 | 130.02/100.66 | 2.62/184.55 | 2.23 | 10,282 | 34,324 |
| dwell t1 c27 | native-grouped | 0.0/9.0 | 0.0/29.0 | 0.0/29.0 | 0/29 | 5.000/50.000/250.000 | 50.000/250.000/250.000 | 0.85/192.94 | 2.62/176.16 | 0.44 | 18,111 | 36,308 |
| dwell t1 c28 | native-global | 0.0/2.0 | 0.0/11.0 | 0.0/11.0 | 0/11 | 0.010/10.000/50.000 | 50.000/50.000/250.000 | 0.66/0.51 | 2.03/104.86 | 0.92 | 11,002 | 35,492 |
| dwell t1 c29 | native-grouped | 0.0/5.0 | 0.0/32.0 | 1.0/32.0 | 0/32 | 5.000/50.000/250.000 | 50.000/250.000/250.000 | 1.02/192.94 | 3.28/226.49 | 0.36 | 18,293 | 36,464 |
| dwell t1 c30 | native-global | 0.0/2.0 | 0.0/8.0 | 0.0/8.0 | 0/8 | 0.010/10.000/50.000 | 50.000/50.000/250.000 | 0.69/0.56 | 2.49/79.69 | 0.66 | 10,843 | 35,738 |
| dwell t1 c31 | native-grouped | 0.0/6.0 | 24.0/21.0 | 24.0/21.0 | 24/21 | 5.000/50.000/250.000 | 50.000/250.000/250.000 | 0.85/60.82 | 2.36/234.88 | 0.66 | 17,003 | 37,483 |
| dwell t1 c32 | native-global | 0.0/2.0 | 0.0/10.0 | 1.0/10.0 | 0/10 | 0.010/10.000/50.000 | 50.000/50.000/250.000 | 0.66/0.82 | 1.84/113.25 | 0.69 | 10,938 | 35,386 |
| fixed-per-shard t1 c1 | native-independent | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.025/0.050/0.500 | 10.000/10.000/50.000 | 0.15/0.16 | 1.70/24.12 | 1.51 | 1,899 | 5,398 |
| fixed-per-shard t1 c2 | native-global | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.025/0.250/5.000 | 10.000/50.000/50.000 | 0.52/0.43 | 2.23/27.26 | 5.77 | 1,750 | 6,130 |
| fixed-per-shard t1 c3 | native-independent | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.025/0.050/10.000 | 10.000/10.000/50.000 | 0.79/0.24 | 1.84/31.46 | 1.64 | 3,686 | 11,505 |
| fixed-per-shard t1 c4 | native-global | 0.0/0.0 | 1.0/0.0 | 1.0/0.0 | 1/0 | 0.025/0.050/5.000 | 10.000/10.000/50.000 | 0.52/0.16 | 1.77/39.85 | 1.31 | 3,794 | 12,401 |
| fixed-per-shard t1 c5 | native-independent | 0.0/1.0 | 0.0/0.0 | 0.0/1.0 | 0/0 | 0.025/10.000/250.000 | 10.000/50.000/250.000 | 0.85/29.36 | 1.97/117.44 | 1.51 | 7,848 | 21,509 |
| fixed-per-shard t1 c6 | native-global | 0.0/1.0 | 0.0/1.0 | 1.0/6.0 | 0/1 | 0.025/10.000/50.000 | 10.000/50.000/250.000 | 0.49/15.73 | 1.77/92.27 | 1.31 | 7,448 | 23,352 |
| fixed-per-shard t1 c7 | native-independent | 1.0/6.0 | 0.0/67.0 | 1.0/67.0 | 0/67 | 5.000/50.000/250.000 | 50.000/50.000/1,000.000 | 0.85/385.88 | 3.93/402.65 | 0.01 | 25,642 | 44,238 |
| fixed-per-shard t1 c8 | native-global | 0.0/4.0 | 0.0/2.0 | 29.0/28.0 | 0/2 | 0.025/50.000/250.000 | 50.000/50.000/1,000.000 | 62.91/234.88 | 4.06/268.44 | 0.02 | 13,025 | 42,442 |
| fixed-per-shard t1 c9 | native-independent | 0.0/64.0 | 0.0/88.0 | 5.0/163.0 | 0/88 | 50.000/250.000/1,000.000 | 250.000/250.000/1,000.000 | 10.49/469.76 | 5.77/469.76 | 0.03 | 60,039 | 103,067 |
| fixed-per-shard t1 c10 | native-global | 0.0/7.0 | 0.0/7.0 | 1.0/30.0 | 0/7 | 0.010/50.000/250.000 | 50.000/250.000/1,000.000 | 0.66/209.72 | 1.97/285.21 | 0.00 | 22,886 | 91,584 |
| fixed-per-shard t1 c11 | native-independent | 1.0/404.0 | 0.0/1,111.0 | 30.0/1,111.0 | 0/1111 | 250.000/250.000/250.000 | 250.000/1,000.000/1,000.000 | 31.46/1,677.72 | 2.36/402.65 | 0.06 | 136,475 | 156,229 |
| fixed-per-shard t1 c12 | native-global | 4.0/22.0 | 17.0/701.0 | 17.0/701.0 | 17/701 | 2.000/250.000/1,000.000 | 50.000/250.000/1,000.000 | 1.31/536.87 | 2.49/436.21 | 0.05 | 38,876 | 183,935 |
| fixed-total t1 c1 | native-independent | 0.0/2.0 | 0.0/16.0 | 0.0/16.0 | 0/16 | 5.000/50.000/250.000 | 10.000/250.000/250.000 | 9.96/0.14 | 1.18/79.69 | 0.23 | 8,442 | 28,701 |
| fixed-total t1 c2 | native-global | 0.0/2.0 | 0.0/1.0 | 0.0/8.0 | 0/1 | 5.000/50.000/250.000 | 50.000/250.000/250.000 | 0.92/0.19 | 0.88/100.66 | 0.51 | 7,661 | 30,012 |
| fixed-total t1 c3 | native-independent | 0.0/3.0 | 0.0/14.0 | 0.0/14.0 | 0/14 | 5.000/50.000/250.000 | 50.000/250.000/250.000 | 2.36/14.68 | 2.23/142.61 | 1.31 | 8,113 | 34,034 |
| fixed-total t1 c4 | native-global | 0.0/4.0 | 0.0/4.0 | 0.0/16.0 | 0/4 | 5.000/50.000/250.000 | 50.000/250.000/250.000 | 2.62/35.65 | 1.84/150.99 | 1.97 | 7,441 | 34,158 |
| fixed-total t1 c5 | native-independent | 0.0/6.0 | 0.0/13.0 | 0.0/24.0 | 0/13 | 5.000/50.000/250.000 | 50.000/50.000/1,000.000 | 1.51/150.99 | 3.54/268.44 | 0.98 | 13,123 | 33,816 |
| fixed-total t1 c6 | native-global | 0.0/2.0 | 0.0/9.0 | 3.0/14.0 | 0/9 | 2.000/50.000/250.000 | 50.000/50.000/250.000 | 0.95/71.30 | 1.97/192.94 | 0.92 | 9,002 | 35,246 |
| fixed-total t1 c7 | native-independent | 0.0/6.0 | 0.0/19.0 | 0.0/19.0 | 0/19 | 1.000/50.000/50.000 | 50.000/50.000/250.000 | 0.69/134.22 | 2.49/201.33 | 0.28 | 20,312 | 34,387 |
| fixed-total t1 c8 | native-global | 0.0/2.0 | 0.0/9.0 | 0.0/9.0 | 0/9 | 0.010/10.000/50.000 | 50.000/50.000/250.000 | 0.66/0.72 | 1.90/113.25 | 0.69 | 11,129 | 35,728 |
| fixed-total t1 c9 | native-independent | 0.0/6.0 | 0.0/2.0 | 0.0/8.0 | 0/2 | 0.010/50.000/50.000 | 50.000/50.000/50.000 | 0.20/11.01 | 2.23/48.23 | 0.03 | 26,081 | 35,922 |
| fixed-total t1 c10 | native-global | 0.0/2.0 | 0.0/2.0 | 0.0/2.0 | 0/2 | 0.010/10.000/50.000 | 50.000/50.000/50.000 | 0.05/0.07 | 1.97/31.46 | 0.03 | 15,560 | 33,738 |
| fixed-total t1 c11 | native-independent | 0.0/6.0 | 0.0/4.0 | 1.0/6.0 | 0/4 | 0.010/0.025/0.025 | 50.000/50.000/50.000 | 0.03/24.12 | 2.23/41.94 | 0.03 | 33,467 | 34,892 |
| fixed-total t1 c12 | native-global | 2.0/3.0 | 2.0/3.0 | 2.0/3.0 | 2/3 | 0.010/0.025/0.025 | 50.000/50.000/50.000 | 0.08/13.63 | 4.72/35.65 | 0.03 | 20,196 | 33,949 |
| headline t1 c1 | sqlite-production | 0.0/0.0 | 0.0/0.0 | 8.0/3.0 | 0/3 | 0.010/5.000/10.000 | 2.000/10.000/50.000 | 6.03/1.70 | 4.98/18.87 | 2.23 | 63,957 | 362,216 |
| headline t1 c2 | sqlite-device | 1.0/11.0 | 0.0/7.0 | 11.0/34.0 | 0/4 | 50.000/50.000/250.000 | 50.000/250.000/250.000 | 15.73/142.61 | 11.01/130.02 | 1.51 | 142,156 | 486,649 |
| headline t1 c3 | native-independent | 0.0/8.0 | 0.0/23.0 | 19.0/112.0 | 0/24 | 50.000/50.000/250.000 | 50.000/250.000/250.000 | 8.91/352.32 | 4.72/226.49 | 2.03 | 214,853 | 376,063 |
| headline t1 c4 | native-grouped | 0.0/117.0 | 0.0/25.0 | 2.0/140.0 | 0/87 | 50.000/250.000/250.000 | 50.000/250.000/250.000 | 5.24/905.97 | 3.80/218.10 | 1.57 | 179,440 | 376,721 |
| headline t1 c5 | native-global | 0.0/2.0 | 0.0/3.0 | 65.0/91.0 | 0/10 | 5.000/50.000/250.000 | 50.000/250.000/250.000 | 11.53/285.21 | 3.80/142.61 | 1.84 | 138,186 | 405,937 |
| headline t2 c5 | native-global | 0.0/3.0 | 0.0/4.0 | 2.0/20.0 | 0/17 | 5.000/50.000/250.000 | 50.000/50.000/250.000 | 1.38/83.89 | 1.51/109.05 | 1.44 | 137,601 | 410,895 |
| headline t2 c4 | native-grouped | 0.0/11.0 | 0.0/9.0 | 4.0/68.0 | 0/16 | 50.000/50.000/250.000 | 50.000/250.000/250.000 | 1.70/260.05 | 1.77/167.77 | 1.64 | 172,450 | 414,452 |
| headline t2 c3 | native-independent | 0.0/11.0 | 0.0/7.0 | 7.0/127.0 | 0/16 | 10.000/50.000/250.000 | 50.000/250.000/250.000 | 4.72/268.44 | 3.80/150.99 | 1.57 | 191,260 | 400,193 |
| headline t2 c2 | sqlite-device | 0.0/10.0 | 0.0/6.0 | 3.0/28.0 | 0/5 | 10.000/50.000/50.000 | 50.000/250.000/250.000 | 4.72/52.43 | 6.03/88.08 | 0.79 | 121,244 | 456,584 |
| headline t2 c1 | sqlite-production | 0.0/0.0 | 0.0/0.0 | 3.0/1.0 | 0/0 | 0.010/0.025/2.000 | 1.000/5.000/10.000 | 0.38/0.09 | 0.46/9.44 | 1.02 | 62,536 | 353,417 |
| long-soak t1 c1 | native-global | 0.0/3.0 | 0.0/3.0 | 23.0/92.0 | 0/2 | 0.010/50.000/250.000 | 50.000/50.000/250.000 | 0.69/27.26 | 1.25/104.86 | 0.92 | 4,318,883 | 8,395,765 |
| qualification t1 c1 | sqlite-production | 0.0/0.0 | 0.0/0.0 | 16.0/4.0 | 0/1 | 0.010/0.050/5.000 | 1.000/5.000/50.000 | 2.36/0.79 | 1.11/12.58 | 1.77 | 368,837 | 1,782,003 |
| qualification t1 c2 | sqlite-device | 0.0/7.0 | 0.0/7.0 | 8.0/135.0 | 2/9 | 10.000/50.000/50.000 | 50.000/250.000/250.000 | 5.24/75.50 | 6.55/88.08 | 1.97 | 641,391 | 2,353,119 |
| qualification t1 c3 | native-independent | 0.0/6.0 | 0.0/8.0 | 60.0/141.0 | 0/7 | 10.000/50.000/250.000 | 50.000/250.000/250.000 | 3.01/536.87 | 2.62/142.61 | 2.36 | 1,117,090 | 2,215,509 |
| qualification t1 c4 | native-grouped | 0.0/14.0 | 0.0/10.0 | 21.0/138.0 | 0/20 | 50.000/50.000/250.000 | 50.000/250.000/250.000 | 3.41/419.43 | 2.03/167.77 | 3.54 | 1,053,780 | 2,228,289 |
| qualification t1 c5 | native-global | 0.0/3.0 | 0.0/3.0 | 4.0/123.0 | 0/3 | 2.000/50.000/250.000 | 50.000/250.000/250.000 | 1.51/301.99 | 1.44/104.86 | 1.31 | 901,486 | 2,222,577 |
| rates t1 c1 | sqlite-production | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.025/0.050/0.250 | 5.000/5.000/50.000 | 0.38/0.44 | 2.23/12.06 | 2.62 | 6,241 | 56,773 |
| rates t1 c2 | sqlite-device | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.025/0.050/0.250 | 10.000/50.000/50.000 | 0.38/0.36 | 1.44/24.12 | 2.75 | 11,924 | 54,059 |
| rates t1 c3 | native-independent | 0.0/0.0 | 0.0/0.0 | 1.0/0.0 | 0/0 | 0.025/0.050/0.250 | 10.000/10.000/50.000 | 0.33/0.28 | 1.31/13.11 | 2.49 | 14,082 | 61,704 |
| rates t1 c4 | native-grouped | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.025/0.100/0.250 | 10.000/10.000/50.000 | 0.33/0.36 | 1.44/18.87 | 2.62 | 14,174 | 74,010 |
| rates t1 c5 | native-global | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.025/0.050/0.250 | 10.000/10.000/50.000 | 0.29/0.29 | 1.25/15.73 | 2.36 | 13,865 | 66,538 |
| rates t1 c6 | sqlite-production | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.010/0.050/0.250 | 1.000/5.000/10.000 | 0.51/0.25 | 1.11/8.13 | 1.77 | 15,945 | 119,449 |
| rates t1 c7 | sqlite-device | 0.0/0.0 | 0.0/0.0 | 1.0/1.0 | 0/0 | 0.025/0.100/5.000 | 10.000/50.000/50.000 | 0.75/0.33 | 1.70/28.31 | 2.36 | 29,598 | 144,920 |
| rates t1 c8 | native-independent | 0.0/0.0 | 0.0/0.0 | 0.0/1.0 | 0/0 | 0.025/0.050/1.000 | 10.000/50.000/50.000 | 0.75/0.29 | 1.51/19.92 | 2.49 | 36,449 | 149,839 |
| rates t1 c9 | native-grouped | 0.0/0.0 | 0.0/0.0 | 1.0/1.0 | 0/0 | 0.025/0.100/2.000 | 10.000/50.000/50.000 | 0.75/0.23 | 1.44/29.36 | 2.36 | 36,386 | 176,852 |
| rates t1 c10 | native-global | 0.0/0.0 | 0.0/0.0 | 2.0/2.0 | 0/0 | 0.025/0.050/2.000 | 10.000/50.000/50.000 | 0.66/0.33 | 1.25/27.26 | 2.36 | 36,139 | 175,443 |
| rates t1 c11 | sqlite-production | 0.0/0.0 | 0.0/0.0 | 1.0/0.0 | 0/0 | 0.025/0.050/1.000 | 2.000/5.000/50.000 | 0.82/0.25 | 1.11/12.06 | 2.23 | 36,131 | 260,686 |
| rates t1 c12 | sqlite-device | 0.0/1.0 | 0.0/1.0 | 2.0/5.0 | 0/0 | 0.025/10.000/50.000 | 10.000/50.000/50.000 | 1.44/0.46 | 3.41/46.14 | 2.36 | 62,787 | 283,725 |
| rates t1 c13 | native-independent | 0.0/1.0 | 0.0/1.0 | 1.0/8.0 | 0/1 | 0.025/10.000/50.000 | 10.000/50.000/250.000 | 1.11/1.70 | 1.64/79.69 | 2.10 | 87,530 | 282,873 |
| rates t1 c14 | native-grouped | 0.0/1.0 | 0.0/1.0 | 2.0/10.0 | 0/1 | 0.025/50.000/250.000 | 10.000/50.000/250.000 | 1.02/17.83 | 1.51/92.27 | 1.84 | 88,310 | 321,577 |
| rates t1 c15 | native-global | 0.0/1.0 | 0.0/1.0 | 4.0/8.0 | 0/1 | 0.025/10.000/50.000 | 10.000/50.000/250.000 | 1.11/1.70 | 1.64/75.50 | 1.84 | 83,338 | 330,940 |
| rates t1 c16 | sqlite-production | 0.0/0.0 | 0.0/0.0 | 6.0/3.0 | 0/0 | 0.025/0.050/2.000 | 2.000/5.000/10.000 | 1.02/0.33 | 1.31/10.49 | 1.90 | 45,822 | 352,816 |
| rates t1 c17 | sqlite-device | 0.0/3.0 | 0.0/3.0 | 3.0/7.0 | 0/1 | 0.250/50.000/50.000 | 50.000/50.000/250.000 | 3.54/7.08 | 5.51/67.11 | 2.23 | 81,194 | 362,353 |
| rates t1 c18 | native-independent | 0.0/1.0 | 0.0/2.0 | 4.0/8.0 | 0/1 | 0.025/50.000/250.000 | 10.000/50.000/250.000 | 1.57/31.46 | 1.70/88.08 | 1.90 | 120,132 | 375,515 |
| rates t1 c19 | native-grouped | 0.0/2.0 | 0.0/3.0 | 1.0/21.0 | 0/1 | 1.000/50.000/250.000 | 50.000/50.000/250.000 | 1.18/79.69 | 1.51/125.83 | 1.44 | 125,483 | 357,672 |
| rates t1 c20 | native-global | 0.0/1.0 | 0.0/1.0 | 3.0/10.0 | 0/2 | 0.025/50.000/250.000 | 10.000/50.000/250.000 | 1.31/20.97 | 1.51/83.89 | 1.57 | 107,047 | 353,270 |
| rates t1 c21 | sqlite-production | 0.0/0.0 | 0.0/0.0 | 0.0/1.0 | 0/0 | 0.010/0.025/1.000 | 1.000/5.000/10.000 | 0.56/0.15 | 0.69/9.44 | 1.31 | 61,976 | 381,690 |
| rates t1 c22 | sqlite-device | 1.0/8.0 | 0.0/6.0 | 4.0/18.0 | 1/4 | 10.000/50.000/50.000 | 50.000/250.000/250.000 | 5.51/48.23 | 6.82/79.69 | 2.03 | 107,390 | 498,064 |
| rates t1 c23 | native-independent | 0.0/6.0 | 0.0/7.0 | 3.0/38.0 | 0/12 | 10.000/50.000/250.000 | 50.000/50.000/250.000 | 2.23/134.22 | 2.49/142.61 | 1.77 | 176,928 | 425,656 |
| rates t1 c24 | native-grouped | 0.0/12.0 | 0.0/10.0 | 1.0/26.0 | 0/24 | 50.000/50.000/250.000 | 50.000/250.000/250.000 | 1.64/142.61 | 1.90/159.38 | 1.51 | 165,175 | 421,785 |
| rates t1 c25 | native-global | 0.0/4.0 | 0.0/3.0 | 3.0/17.0 | 0/6 | 5.000/50.000/250.000 | 50.000/50.000/250.000 | 1.90/104.86 | 1.84/104.86 | 2.36 | 136,003 | 469,775 |
| rates t1 c26 | sqlite-production | 0.0/0.0 | 0.0/0.0 | 2.0/0.0 | 0/0 | 0.010/0.025/1.000 | 1.000/5.000/10.000 | 0.23/0.05 | 0.31/7.86 | 0.56 | 79,058 | 426,913 |
| rates t1 c27 | sqlite-device | 1.0/14.0 | 1.0/12.0 | 10.0/25.0 | 0/6 | 50.000/50.000/250.000 | 50.000/250.000/250.000 | 7.08/100.66 | 6.82/96.47 | 1.44 | 141,369 | 594,228 |
| rates t1 c28 | native-independent | 0.0/26.0 | 0.0/13.0 | 8.0/50.0 | 0/13 | 50.000/50.000/250.000 | 50.000/250.000/250.000 | 2.62/226.49 | 2.75/167.77 | 1.57 | 239,022 | 476,155 |
| rates t1 c29 | native-grouped | 0.0/64.0 | 0.0/62.0 | 4.0/114.0 | 0/55 | 50.000/50.000/250.000 | 50.000/250.000/250.000 | 2.03/402.65 | 2.23/184.55 | 1.38 | 212,646 | 458,409 |
| rates t1 c30 | native-global | 0.0/4.0 | 0.0/7.0 | 3.0/29.0 | 0/7 | 5.000/50.000/250.000 | 50.000/50.000/250.000 | 1.51/92.27 | 1.51/109.05 | 1.38 | 172,057 | 494,790 |
| rates t1 c31 | sqlite-production | 0.0/0.0 | 0.0/0.0 | 4.0/1.0 | 0/0 | 0.010/0.025/5.000 | 1.000/5.000/10.000 | 1.25/0.36 | 0.69/8.39 | 1.11 | 100,563 | 549,881 |
| rates t1 c32 | sqlite-device | 1.0/61.0 | 1.0/44.0 | 14.0/95.0 | 0/45 | 50.000/50.000/250.000 | 50.000/250.000/250.000 | 7.08/301.99 | 6.29/104.86 | 1.05 | 164,176 | 763,280 |
| rates t1 c33 | native-independent | 0.0/110.0 | 0.0/96.0 | 8.0/130.0 | 0/89 | 50.000/50.000/250.000 | 50.000/250.000/250.000 | 2.88/469.76 | 2.62/176.16 | 0.85 | 292,884 | 530,258 |
| rates t1 c34 | native-grouped | 0.0/129.0 | 0.0/129.0 | 3.0/141.0 | 0/118 | 50.000/50.000/250.000 | 50.000/250.000/250.000 | 1.77/503.32 | 1.70/184.55 | 1.05 | 232,102 | 530,634 |
| rates t1 c35 | native-global | 0.0/11.0 | 0.0/13.0 | 1.0/51.0 | 0/13 | 10.000/50.000/250.000 | 50.000/50.000/250.000 | 0.72/117.44 | 0.85/113.25 | 0.39 | 218,075 | 562,769 |
| rates t1 c36 | sqlite-production | 0.0/0.0 | 0.0/0.0 | 0.0/2.0 | 0/0 | 0.010/0.010/5.000 | 1.000/1.000/10.000 | 0.02/0.02 | 0.12/6.82 | 0.00 | 132,294 | 660,682 |
| rates t1 c37 | sqlite-device | 1.0/132.0 | 0.0/133.0 | 31.0/140.0 | 1/140 | 50.000/50.000/250.000 | 50.000/250.000/250.000 | 6.55/369.10 | 5.77/96.47 | 0.07 | 175,837 | 867,437 |
| rates t1 c38 | native-independent | 0.0/133.0 | 0.0/135.0 | 5.0/142.0 | 0/142 | 50.000/50.000/250.000 | 50.000/50.000/250.000 | 2.36/503.32 | 2.23/176.16 | 0.17 | 310,443 | 620,415 |
| rates t1 c39 | native-grouped | 0.0/140.0 | 0.0/138.0 | 3.0/144.0 | 0/139 | 50.000/50.000/250.000 | 50.000/250.000/250.000 | 0.79/637.53 | 0.69/176.16 | 0.00 | 230,315 | 591,825 |
| rates t1 c40 | native-global | 0.0/115.0 | 0.0/54.0 | 3.0/138.0 | 0/72 | 50.000/50.000/250.000 | 50.000/250.000/250.000 | 0.88/335.54 | 0.59/130.02 | 0.01 | 276,266 | 649,272 |
| refine t1 c1 | native-independent | 0.0/6.0 | 0.0/4.0 | 6.0/20.0 | 0/4 | 2.000/50.000/250.000 | 50.000/50.000/250.000 | 2.62/88.08 | 2.62/121.63 | 2.75 | 146,735 | 359,575 |
| refine t1 c2 | native-grouped | 0.0/4.0 | 0.0/6.0 | 1.0/25.0 | 0/3 | 10.000/50.000/250.000 | 50.000/250.000/250.000 | 1.31/142.61 | 1.70/159.38 | 1.38 | 137,872 | 374,147 |
| refine t1 c3 | native-global | 0.0/3.0 | 0.0/5.0 | 1.0/15.0 | 0/5 | 0.500/50.000/250.000 | 50.000/50.000/250.000 | 1.31/62.91 | 1.64/104.86 | 1.57 | 113,957 | 374,729 |
| refine t1 c4 | native-independent | 0.0/7.0 | 0.0/7.0 | 2.0/19.0 | 0/15 | 10.000/50.000/250.000 | 50.000/50.000/250.000 | 1.97/104.86 | 2.10/159.38 | 1.90 | 171,389 | 377,754 |
| refine t1 c5 | native-grouped | 0.0/7.0 | 0.0/10.0 | 3.0/35.0 | 0/5 | 10.000/50.000/250.000 | 50.000/250.000/250.000 | 1.51/159.38 | 1.70/167.77 | 1.51 | 153,838 | 384,932 |
| refine t1 c6 | native-global | 0.0/3.0 | 0.0/2.0 | 7.0/24.0 | 0/2 | 2.000/50.000/250.000 | 50.000/50.000/250.000 | 1.38/79.69 | 1.57/113.25 | 1.64 | 125,333 | 385,382 |
| refine t1 c7 | native-independent | 0.0/16.0 | 0.0/9.0 | 2.0/37.0 | 0/12 | 50.000/50.000/250.000 | 50.000/50.000/250.000 | 1.70/176.16 | 2.10/167.77 | 1.51 | 209,544 | 408,484 |
| refine t1 c8 | native-grouped | 0.0/26.0 | 0.0/20.0 | 3.0/64.0 | 0/14 | 50.000/50.000/250.000 | 50.000/250.000/250.000 | 1.77/318.77 | 2.23/184.55 | 1.51 | 183,838 | 409,725 |
| refine t1 c9 | native-global | 0.0/5.0 | 0.0/4.0 | 2.0/25.0 | 0/4 | 5.000/50.000/250.000 | 50.000/50.000/250.000 | 1.77/104.86 | 1.64/121.63 | 1.70 | 146,258 | 430,088 |
| refine t1 c10 | native-independent | 0.0/91.0 | 0.0/84.0 | 7.0/135.0 | 0/63 | 50.000/50.000/250.000 | 50.000/250.000/250.000 | 2.75/520.09 | 2.75/192.94 | 1.31 | 272,656 | 480,055 |
| refine t1 c11 | native-grouped | 0.0/123.0 | 0.0/126.0 | 3.0/138.0 | 0/124 | 50.000/250.000/250.000 | 50.000/250.000/250.000 | 1.90/570.43 | 1.90/201.33 | 1.25 | 212,961 | 466,276 |
| refine t1 c12 | native-global | 0.0/13.0 | 0.0/7.0 | 4.0/109.0 | 0/6 | 10.000/50.000/250.000 | 50.000/250.000/250.000 | 1.44/226.49 | 1.38/130.02 | 0.98 | 191,670 | 506,273 |
| shards t1 c1 | native-independent | 0.0/4.0 | 0.0/22.0 | 0.0/22.0 | 0/22 | 10.000/10.000/250.000 | 50.000/50.000/250.000 | 0.82/67.11 | 0.92/65.01 | 0.92 | 9,317 | 27,380 |
| shards t1 c2 | native-global | 0.0/12.0 | 0.0/33.0 | 0.0/34.0 | 0/33 | 10.000/10.000/250.000 | 50.000/50.000/250.000 | 0.95/192.94 | 0.95/75.50 | 0.88 | 8,407 | 29,176 |
| shards t1 c3 | native-independent | 0.0/2.0 | 0.0/14.0 | 0.0/14.0 | 0/14 | 10.000/50.000/250.000 | 50.000/50.000/250.000 | 2.62/88.08 | 2.36/104.86 | 1.38 | 10,143 | 36,766 |
| shards t1 c4 | native-global | 0.0/2.0 | 0.0/3.0 | 2.0/18.0 | 0/3 | 10.000/50.000/250.000 | 50.000/50.000/250.000 | 2.23/142.61 | 1.77/130.02 | 1.25 | 9,763 | 39,177 |
| shards t1 c5 | native-independent | 0.0/8.0 | 0.0/36.0 | 3.0/44.0 | 0/36 | 10.000/50.000/250.000 | 50.000/50.000/1,000.000 | 3.15/251.66 | 4.46/268.44 | 1.44 | 12,599 | 34,783 |
| shards t1 c6 | native-global | 0.0/3.0 | 0.0/7.0 | 1.0/29.0 | 0/7 | 5.000/50.000/250.000 | 50.000/50.000/250.000 | 1.64/192.94 | 3.28/209.72 | 1.02 | 8,748 | 35,055 |
| shards t1 c7 | native-grouped-2 | 0.0/13.0 | 0.0/26.0 | 0.0/32.0 | 0/26 | 10.000/50.000/250.000 | 50.000/250.000/250.000 | 2.49/192.94 | 3.67/226.49 | 1.31 | 11,264 | 35,020 |
| shards t1 c8 | native-independent | 1.0/6.0 | 0.0/32.0 | 1.0/32.0 | 0/32 | 1.000/50.000/50.000 | 50.000/50.000/1,000.000 | 1.11/201.33 | 3.01/260.05 | 0.95 | 28,309 | 47,072 |
| shards t1 c9 | native-global | 0.0/2.0 | 0.0/10.0 | 0.0/10.0 | 0/10 | 0.010/10.000/50.000 | 50.000/50.000/250.000 | 0.59/0.95 | 2.03/104.86 | 0.66 | 11,198 | 36,211 |
| shards t1 c10 | native-grouped-2 | 0.0/6.0 | 0.0/48.0 | 1.0/48.0 | 0/48 | 5.000/50.000/250.000 | 50.000/250.000/1,000.000 | 0.92/335.54 | 2.49/260.05 | 0.56 | 18,797 | 37,370 |
| shards t1 c11 | native-grouped-4 | 0.0/4.0 | 0.0/19.0 | 1.0/19.0 | 0/19 | 0.025/50.000/250.000 | 50.000/50.000/250.000 | 0.88/44.04 | 2.49/117.44 | 0.43 | 22,519 | 55,399 |
| shards t1 c12 | native-independent | 0.0/7.0 | 0.0/4.0 | 0.0/7.0 | 0/4 | 0.010/50.000/50.000 | 50.000/50.000/50.000 | 0.44/0.03 | 3.67/50.33 | 0.03 | 43,465 | 58,869 |
| shards t1 c13 | native-global | 0.0/2.0 | 0.0/2.0 | 1.0/3.0 | 0/2 | 0.010/10.000/10.000 | 50.000/50.000/50.000 | 0.04/0.03 | 1.97/27.26 | 0.03 | 31,847 | 72,251 |
| shards t1 c14 | native-grouped-2 | 0.0/5.0 | 0.0/6.0 | 0.0/18.0 | 0/6 | 0.010/50.000/50.000 | 50.000/250.000/250.000 | 0.04/0.03 | 2.10/92.27 | 0.03 | 43,378 | 74,094 |
| shards t1 c15 | native-grouped-4 | 1.0/16.0 | 0.0/6.0 | 1.0/16.0 | 0/6 | 0.010/50.000/50.000 | 50.000/250.000/250.000 | 0.62/0.02 | 3.93/92.27 | 0.03 | 40,149 | 70,469 |
| shards t1 c16 | native-grouped-8 | 0.0/5.0 | 5.0/6.0 | 5.0/6.0 | 5/6 | 0.010/50.000/50.000 | 50.000/50.000/250.000 | 0.07/0.02 | 2.36/52.43 | 0.02 | 33,481 | 73,292 |
| shards t1 c17 | native-independent | 2.0/7.0 | 2.0/6.0 | 3.0/12.0 | 2/6 | 0.010/50.000/50.000 | 50.000/50.000/250.000 | 0.25/0.03 | 5.24/71.30 | 0.03 | 67,755 | 81,140 |
| shards t1 c18 | native-global | 0.0/2.0 | 1.0/3.0 | 1.0/3.0 | 1/3 | 0.010/2.000/10.000 | 50.000/50.000/50.000 | 0.03/0.04 | 2.36/27.26 | 0.04 | 20,880 | 37,013 |
| shards t1 c19 | native-grouped-2 | 0.0/4.0 | 0.0/5.0 | 1.0/6.0 | 0/5 | 0.010/50.000/50.000 | 50.000/50.000/50.000 | 0.52/0.21 | 2.49/41.94 | 0.49 | 64,579 | 127,749 |
| shards t1 c20 | native-grouped-4 | 0.0/6.0 | 1.0/5.0 | 1.0/10.0 | 1/5 | 0.010/50.000/250.000 | 50.000/250.000/250.000 | 0.15/0.03 | 4.46/121.63 | 0.03 | 65,040 | 115,911 |
| shards t1 c21 | native-grouped-8 | 0.0/5.0 | 0.0/6.0 | 0.0/7.0 | 0/6 | 0.010/50.000/50.000 | 50.000/50.000/250.000 | 0.33/0.13 | 2.49/75.50 | 0.18 | 62,982 | 108,960 |
| smoke t1 c1 | sqlite-production | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.010/0.025/0.050 | 1.000/2.000/5.000 | 0.05/0.06 | 0.88/3.41 | 0.49 | 2,683 | 6,532 |
| smoke t1 c2 | sqlite-device | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.010/0.050/2.000 | 10.000/50.000/50.000 | 2.62/1.31 | 2.88/15.20 | 3.67 | 6,374 | 7,606 |
| smoke t1 c3 | native-independent | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.025/0.050/1.000 | 10.000/10.000/50.000 | 0.23/1.05 | 2.62/14.68 | 1.84 | 6,777 | 11,694 |
| smoke t1 c4 | native-grouped | 0.0/5.0 | 0.0/3.0 | 0.0/5.0 | 0/3 | 0.025/50.000/250.000 | 50.000/250.000/250.000 | 0.46/0.95 | 2.75/117.44 | 1.51 | 7,799 | 14,458 |
| smoke t1 c5 | native-global | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.025/0.050/0.250 | 10.000/10.000/50.000 | 0.28/0.20 | 2.23/11.53 | 1.25 | 7,375 | 20,173 |
| soak t1 c1 | sqlite-production | 0.0/0.0 | 0.0/0.0 | 13.0/3.0 | 0/0 | 0.010/0.050/5.000 | 2.000/5.000/50.000 | 0.79/0.23 | 0.85/11.53 | 1.51 | 769,587 | 3,817,757 |
| soak t1 c2 | sqlite-device | 0.0/6.0 | 0.0/6.0 | 8.0/139.0 | 0/8 | 10.000/50.000/50.000 | 50.000/250.000/250.000 | 6.82/285.21 | 7.60/83.89 | 3.01 | 1,147,175 | 5,446,970 |
| soak t1 c3 | native-independent | 0.0/7.0 | 0.0/6.0 | 13.0/141.0 | 0/6 | 10.000/50.000/250.000 | 50.000/250.000/250.000 | 1.90/226.49 | 1.77/130.02 | 1.77 | 2,197,811 | 4,274,512 |
| soak t1 c4 | native-grouped | 0.0/10.5 | 0.0/9.0 | 10.0/140.0 | 0/12 | 50.000/50.000/250.000 | 50.000/250.000/250.000 | 1.31/402.65 | 1.44/159.38 | 1.25 | 2,229,374 | 4,299,371 |
| soak t1 c5 | native-global | 0.0/3.0 | 0.0/3.0 | 4.0/138.0 | 0/3 | 2.000/50.000/250.000 | 50.000/50.000/250.000 | 1.18/184.55 | 1.11/104.86 | 1.38 | 1,853,204 | 4,265,029 |

</details>

<details>
<summary>Correlated slow-read examples</summary>

Each table row is one sampled read. Generator lag, harness queue and service are sequential. Dispatch, kernel lookups, I/O and decoding are nested diagnostics. Population p99 values are in the per-run outcome table.

| Case | Mode | Arrival # | End-to-end ms | Generator ms | Queue ms | Service ms | Dispatch ms | Kernel ms | Cache lock ms | File I/O ms | Decode ms | Reply ms | File reads | Checkpoint overlap | Publication overlap |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| checkpoint t1 c1 | native-checkpoint-stress | 2368 | 41.701 | 0.492 | 40.946 | 0.263 | 0.017 | 0.216 | 0.000 | 0.208 | 0.003 | 0.015 | 1 | False | False |
| checkpoint t1 c2 | native-checkpoint-stress | 28544 | 10.146 | 0.008 | 10.099 | 0.038 | 0.009 | 0.006 | 0.001 | 0.000 | 0.002 | 0.008 | 0 | True | False |
| checkpoint t1 c3 | native-overflow | 35264 | 22.252 | 20.582 | 0.977 | 0.693 | 0.314 | 0.023 | 0.000 | 0.007 | 0.026 | 0.307 | 3 | False | False |
| checkpoint t1 c4 | native-global | 24448 | 17.028 | 1.125 | 15.870 | 0.034 | 0.009 | 0.003 | 0.000 | 0.000 | 0.001 | 0.007 | 0 | False | False |
| headline t1 c3 | native-independent | 9920 | 74.204 | 1.049 | 65.334 | 7.821 | 5.646 | 0.008 | 0.000 | 0.000 | 0.004 | 2.139 | 0 | False | False |
| headline t1 c4 | native-grouped | 6848 | 38.989 | 0.555 | 38.303 | 0.132 | 0.054 | 0.007 | 0.000 | 0.000 | 0.002 | 0.054 | 0 | False | False |
| headline t1 c5 | native-global | 6720 | 91.798 | 0.013 | 0.013 | 91.772 | 0.018 | 91.709 | 0.000 | 91.579 | 0.005 | 0.015 | 1 | True | False |
| headline t2 c5 | native-global | 67392 | 13.581 | 0.538 | 10.261 | 2.782 | 2.527 | 0.018 | 0.000 | 0.004 | 0.005 | 0.009 | 1 | False | False |
| headline t2 c4 | native-grouped | 11840 | 14.741 | 12.008 | 2.655 | 0.079 | 0.011 | 0.004 | 0.000 | 0.000 | 0.003 | 0.015 | 0 | True | False |
| headline t2 c3 | native-independent | 64 | 50.268 | 0.009 | 47.437 | 2.822 | 0.013 | 2.778 | 0.000 | 2.753 | 0.004 | 0.013 | 2 | False | False |
| long-soak t1 c1 | native-global | 30144 | 73.393 | 0.018 | 0.008 | 73.367 | 0.012 | 73.336 | 0.000 | 73.297 | 0.002 | 0.006 | 1 | True | False |
| qualification t1 c3 | native-independent | 210432 | 164.601 | 22.967 | 141.412 | 0.222 | 0.185 | 0.015 | 0.000 | 0.004 | 0.003 | 0.010 | 1 | False | False |
| qualification t1 c4 | native-grouped | 216192 | 115.944 | 4.463 | 111.457 | 0.025 | 0.004 | 0.010 | 0.000 | 0.003 | 0.001 | 0.003 | 1 | False | False |
| qualification t1 c5 | native-global | 357888 | 108.949 | 85.932 | 22.929 | 0.088 | 0.028 | 0.003 | 0.000 | 0.000 | 0.001 | 0.031 | 0 | False | False |
| soak t1 c3 | native-independent | 530112 | 67.484 | 7.079 | 60.381 | 0.024 | 0.006 | 0.004 | 0.000 | 0.000 | 0.001 | 0.006 | 0 | False | False |
| soak t1 c4 | native-grouped | 252672 | 171.152 | 0.013 | 171.102 | 0.037 | 0.005 | 0.003 | 0.000 | 0.000 | 0.001 | 0.011 | 0 | True | False |
| soak t1 c5 | native-global | 90688 | 49.390 | 4.556 | 44.780 | 0.054 | 0.005 | 0.014 | 0.000 | 0.000 | 0.001 | 0.017 | 0 | False | False |

</details>

Separate measurements and tests are available in [darwin-sync-probe.jsonl](darwin-sync-probe.jsonl) · [checkpoint-verification.txt](checkpoint-verification.txt) · [runtime-source.patch.gz](runtime-source.patch.gz) · [component-profile-source.json](component-profile-source.json) · [README.md](wal-delta/README.md) · [VOICE_MODEL_INTERFERENCE.md](VOICE_MODEL_INTERFERENCE.md) · [verification](verification).

Regenerate the report with `python3 scripts/report_phase83.py` from the repository root.
