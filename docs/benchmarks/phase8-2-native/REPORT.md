# Phase 8.2 runtime measurements

All counts come from completed process records. R/W means reads/writes. Throughput counts records that finished inside the measurement window. Refused counts are full harness queues. Expiry counts missed generator deadlines. Worker errors include API failures returned after dequeue. Open-loop latency percentiles are histogram bucket upper bounds for successful operations, including drain. CPU is total process user plus system seconds, and RSS is peak process resident memory. Process totals include setup, fixture access, drain and close. The JSONL header fingerprints each executable and its source inputs.

## Capture coverage

Measurements ran on Apple M1 Pro (MacBookPro18,3) with 10 logical CPUs and 16 GiB RAM. The machine's OS cache and unrelated host activity were uncontrolled. [Host and concurrent workload conditions](host.json)

| Raw file | Suite | Binary SHA-256 prefix | Prepared fixture cache | Cases recorded / expected | Coverage | Start load (1 min) |
|---|---|---|---|---|---|---|
| [capacity-fixed-shard](capacity-fixed-shard.jsonl) | fixed-shard | 227371078248 | Yes | 6 / 6 | Complete | 63.8 |
| [capacity-fixed-total](capacity-fixed-total.jsonl) | fixed-total | 227371078248 | Yes | 6 / 6 | Complete | 141.4 |
| [capacity-rates](capacity-rates.jsonl) | rates | 227371078248 | Yes | 18 / 18 | Complete | 22.5 |
| [capacity-read-only](capacity-read-only.jsonl) | read-only | 227371078248 | Yes | 2 / 2 | Complete | 13.0 |
| [capacity-reader-phases](capacity-reader-phases.jsonl) | reader-phases | 227371078248 | Yes | 4 / 4 | Complete | 18.6 |
| [capacity-shards](capacity-shards.jsonl) | shards | 227371078248 | Yes | 6 / 6 | Complete | 31.8 |
| [checkout-baseline-exact](checkout-baseline-exact.jsonl) | exact | 351118fc94e0 | No | 2 / 2 | Complete | 9.1 |
| [final-audited-runtime](final-audited-runtime.jsonl) | audited-runtime | 93c948303c0c | Yes | 3 / 3 | Complete | 8.4 |
| [final-audited-sustained](final-audited-sustained.jsonl) | audited-sustained | 93c948303c0c | Yes | 2 / 2 | Complete | 527.5 |
| [final-barrier-control](final-barrier-control.jsonl) | barrier-control | 93c948303c0c | Yes | 2 / 2 | Complete | 1.9 |
| [final-best-shard](final-best-shard.jsonl) | best-shard | 93c948303c0c | Yes | 3 / 3 | Complete | 2.6 |
| [final-exact](final-exact.jsonl) | exact | 93c948303c0c | Yes | 2 / 2 | Complete | 4.7 |
| [final-qualification](final-qualification.jsonl) | qualification | 93c948303c0c | Yes | 10 / 10 | Complete | 23.4 |
| [final-refine](final-refine.jsonl) | refine | 93c948303c0c | Yes | 6 / 6 | Complete | 7.0 |
| [final-soak](final-soak.jsonl) | soak | 93c948303c0c | Yes | 2 / 2 | Complete | 16.3 |
| [final-sustained-rates](final-sustained-rates.jsonl) | sustained-rates | 93c948303c0c | Yes | 14 / 14 | Complete | 4.3 |
| [final-sustained](final-sustained.jsonl) | sustained | 0134c617eed6 | Yes | 4 / 4 | Complete | 47.5 |
| [screen-exact](screen-exact.jsonl) | exact | 3afe1e4f477e | No | 2 / 2 | Complete | 22.1 |

## Fixed offered load

![Four-shard throughput and completion curves](capacity.svg)

The figure uses paired engine trials with identical offered load, seed, duration, submitter count, binary and fixture-cache setting. Each point is the median of available paired measurements. Figure inputs are [final-audited-runtime.jsonl](final-audited-runtime.jsonl), [final-refine.jsonl](final-refine.jsonl), [final-sustained-rates.jsonl](final-sustained-rates.jsonl).

The table uses the offered rates pictured above. Loss means any refusal, expiry or worker error in either lane. The final column also requires read p99 below 3 ms and write p99 below 50 ms in every paired trial at that load. An em dash indicates that no pictured point met the condition.

| Engine | Highest observed zero-loss req/s | Lowest observed loss req/s | Highest zero-loss req/s meeting both p99 targets |
|---|---|---|---|
| native | 1600 | 1400 | 160 |
| sqlite | 2000 | 1400 | 2000 |

### Exact fixture, sustained runs and device-barrier control

The exact fixture uses one synchronous write submitter per shard. The concurrent fixture allows four. The barrier-control SQLite arm also enables fullfsync and checkpoint_fullfsync on shard writers under macOS. Its paired native arm retains the native device barrier.

| Capture | Executable | Engine | Path | Shards | Req/s | s | W rows/s | W in-window % | W refused | Read p99 ms | Write p99 ms |
|---|---|---|---|---|---|---|---|---|---|---|---|
| checkout-baseline-exact | 351118fc94 | sqlite | runtime | 4 | 1300 | 20 | 8,320.0 | 100.00 | 0 | 6.29 | 15.20 |
| checkout-baseline-exact | 351118fc94 | native | runtime | 4 | 1300 | 20 | 2,756.8 | 33.13 | 3345 | 26.21 | 2,147.48 |
| final-audited-runtime | 93c948303c | sqlite | runtime-concurrent | 4 | 1300 | 60 | 8,320.0 | 100.00 | 0 | 1.44 | 9.96 |
| final-audited-runtime | 93c948303c | native | runtime-concurrent | 4 | 1300 | 60 | 8,317.3 | 99.97 | 0 | 1.90 | 184.55 |
| final-audited-runtime | 93c948303c | sqlite | runtime-fullfsync | 4 | 1300 | 60 | 8,239.5 | 99.03 | 147 | 10.49 | 704.64 |
| final-audited-sustained | 93c948303c | sqlite | runtime-concurrent | 4 | 1300 | 300 | 8,316.9 | 99.96 | 29 | 28.31 | 54.53 |
| final-audited-sustained | 93c948303c | native | runtime-concurrent | 4 | 1300 | 300 | 8,259.8 | 99.28 | 559 | 4.06 | 738.20 |
| final-barrier-control | 93c948303c | sqlite | runtime-fullfsync | 4 | 1300 | 60 | 8,314.1 | 99.93 | 0 | 6.82 | 96.47 |
| final-barrier-control | 93c948303c | native | runtime-concurrent | 4 | 1300 | 60 | 8,317.3 | 99.97 | 0 | 2.23 | 167.77 |
| final-best-shard | 93c948303c | sqlite | runtime-concurrent | 8 | 1300 | 60 | 8,320.0 | 100.00 | 0 | 1.64 | 8.39 |
| final-best-shard | 93c948303c | native | runtime-concurrent | 8 | 1300 | 60 | 8,313.6 | 99.92 | 0 | 2.75 | 201.33 |
| final-best-shard | 93c948303c | native | runtime-concurrent | 8 | 1300 | 600 | 8,319.6 | 100.00 | 0 | 1.70 | 201.33 |
| final-exact | 93c948303c | sqlite | runtime | 4 | 1300 | 20 | 8,320.0 | 100.00 | 0 | 1.64 | 7.08 |
| final-exact | 93c948303c | native | runtime | 4 | 1300 | 20 | 6,945.6 | 83.48 | 736 | 2.03 | 738.20 |
| final-soak | 93c948303c | native | runtime-concurrent | 4 | 800 | 600 | 5,119.9 | 100.00 | 0 | 3.93 | 142.61 |
| final-soak | 93c948303c | sqlite | runtime-concurrent | 4 | 800 | 600 | 5,120.0 | 100.00 | 0 | 3.80 | 12.58 |
| final-sustained | 0134c617ee | sqlite | runtime-concurrent | 4 | 1300 | 60 | 8,320.0 | 100.00 | 0 | 15.73 | 48.23 |
| final-sustained | 0134c617ee | native | runtime-concurrent | 4 | 1300 | 60 | 8,305.1 | 99.82 | 22 | 6.29 | 469.76 |
| final-sustained | 0134c617ee | native | runtime-concurrent | 4 | 1300 | 300 | 8,192.0 | 98.46 | 1188 | 8.13 | 905.97 |
| final-sustained | 0134c617ee | sqlite | runtime-concurrent | 4 | 1300 | 300 | 8,320.0 | 100.00 | 0 | 17.83 | 27.26 |
| screen-exact | 3afe1e4f47 | sqlite | runtime | 4 | 1300 | 20 | 8,315.2 | 99.94 | 0 | 58.72 | 234.88 |
| screen-exact | 3afe1e4f47 | native | runtime | 4 | 1300 | 20 | 3,459.2 | 41.58 | 2907 | 24.12 | 1,946.16 |

The original final-sustained capture measures the earlier checkpoint implementation. The final-audited-sustained 300-second pair measures the later executable and reports its own synchronization counters.

<details>
<summary>Fixed-rate screens and refinement</summary>

| Capture | Trial | Engine · path | Shards | s | Req/s | Offered R/W | Window R/W | Drain R/W | Refused R/W | Expired R/W | Errors R/W | W rows/s | E2E p99 R/W ms | CPU s | RSS MiB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| capacity-rates | 1 | sqlite · runtime-concurrent | 4 | 3 | 160 | 384/96 | 384/96 | 0/0 | 0/0 | 0/0 | 0/0 | 1,024.0 | 10.49/58.72 | 1.7 | 13.7 |
| capacity-rates | 1 | native · runtime-concurrent | 4 | 3 | 160 | 384/96 | 384/96 | 0/0 | 0/0 | 0/0 | 0/0 | 1,024.0 | 9.44/52.43 | 1.0 | 71.0 |
| capacity-rates | 1 | sqlite · runtime-concurrent | 4 | 3 | 400 | 960/240 | 960/237 | 0/3 | 0/0 | 0/0 | 0/0 | 2,528.0 | 13.11/113.25 | 0.6 | 14.0 |
| capacity-rates | 1 | native · runtime-concurrent | 4 | 3 | 400 | 960/240 | 958/239 | 2/1 | 0/0 | 0/0 | 0/0 | 2,549.3 | 10.49/62.91 | 0.5 | 34.7 |
| capacity-rates | 1 | sqlite · runtime-concurrent | 4 | 3 | 600 | 1,440/360 | 1,439/359 | 1/1 | 0/0 | 0/0 | 0/0 | 3,829.3 | 13.11/75.50 | 0.7 | 14.2 |
| capacity-rates | 1 | native · runtime-concurrent | 4 | 3 | 600 | 1,440/360 | 1,440/357 | 0/3 | 0/0 | 0/0 | 0/0 | 3,808.0 | 37.75/352.32 | 0.7 | 45.2 |
| capacity-rates | 1 | sqlite · runtime-concurrent | 4 | 3 | 800 | 1,920/480 | 1,920/479 | 0/1 | 0/0 | 0/0 | 0/0 | 5,109.3 | 15.73/104.86 | 0.9 | 14.7 |
| capacity-rates | 1 | native · runtime-concurrent | 4 | 3 | 800 | 1,920/480 | 1,920/471 | 0/9 | 0/0 | 0/0 | 0/0 | 5,024.0 | 8.39/117.44 | 0.8 | 52.0 |
| capacity-rates | 1 | sqlite · runtime-concurrent | 4 | 3 | 1000 | 2,400/600 | 2,400/600 | 0/0 | 0/0 | 0/0 | 0/0 | 6,400.0 | 23.07/79.69 | 1.0 | 15.0 |
| capacity-rates | 1 | native · runtime-concurrent | 4 | 3 | 1000 | 2,400/600 | 2,400/587 | 0/13 | 0/0 | 0/0 | 0/0 | 6,261.3 | 6.55/109.05 | 1.0 | 57.2 |
| capacity-rates | 1 | sqlite · runtime-concurrent | 4 | 3 | 1300 | 3,120/780 | 3,120/775 | 0/5 | 0/0 | 0/0 | 0/0 | 8,266.7 | 19.92/218.10 | 1.4 | 16.2 |
| capacity-rates | 1 | native · runtime-concurrent | 4 | 3 | 1300 | 3,120/780 | 3,120/713 | 0/67 | 0/0 | 0/0 | 0/0 | 7,605.3 | 11.53/738.20 | 1.3 | 73.8 |
| capacity-rates | 1 | sqlite · runtime-concurrent | 4 | 3 | 1600 | 3,840/960 | 3,827/958 | 13/2 | 0/0 | 0/0 | 0/0 | 10,218.7 | 29.36/218.10 | 1.7 | 16.3 |
| capacity-rates | 1 | native · runtime-concurrent | 4 | 3 | 1600 | 3,840/960 | 3,840/693 | 0/136 | 0/131 | 0/0 | 0/0 | 7,392.0 | 41.94/872.42 | 1.2 | 69.2 |
| capacity-rates | 1 | sqlite · runtime-concurrent | 4 | 3 | 2000 | 4,800/1,200 | 4,765/1,194 | 5/6 | 30/0 | 0/0 | 0/0 | 12,736.0 | 104.86/285.21 | 1.9 | 16.2 |
| capacity-rates | 1 | native · runtime-concurrent | 4 | 3 | 2000 | 4,800/1,200 | 4,781/741 | 18/144 | 0/315 | 1/0 | 0/0 | 7,904.0 | 12.58/973.08 | 1.3 | 75.4 |
| capacity-rates | 1 | sqlite · runtime-concurrent | 4 | 3 | 2500 | 6,000/1,500 | 5,853/1,372 | 1/6 | 146/122 | 0/0 | 0/0 | 14,634.7 | 100.66/520.09 | 2.3 | 16.8 |
| capacity-rates | 1 | native · runtime-concurrent | 4 | 3 | 2500 | 6,000/1,500 | 5,953/705 | 1/139 | 46/656 | 0/0 | 0/0 | 7,520.0 | 67.11/1,073.74 | 1.4 | 74.0 |
| final-refine | 1 | sqlite · runtime-concurrent | 4 | 60 | 1000 | 48,000/12,000 | 48,000/12,000 | 0/0 | 0/0 | 0/0 | 0/0 | 6,400.0 | 2.03/9.96 | 18.8 | 14.4 |
| final-refine | 1 | native · runtime-concurrent | 4 | 60 | 1000 | 48,000/12,000 | 48,000/11,997 | 0/3 | 0/0 | 0/0 | 0/0 | 6,398.4 | 3.28/121.63 | 16.6 | 86.0 |
| final-refine | 1 | sqlite · runtime-concurrent | 4 | 60 | 1400 | 67,200/16,800 | 66,987/16,800 | 0/0 | 213/0 | 0/0 | 0/0 | 8,960.0 | 52.43/83.89 | 23.2 | 16.6 |
| final-refine | 1 | native · runtime-concurrent | 4 | 60 | 1400 | 67,200/16,800 | 67,117/16,785 | 0/7 | 83/8 | 0/0 | 0/0 | 8,952.0 | 15.20/402.65 | 20.1 | 125.8 |
| final-refine | 1 | sqlite · runtime-concurrent | 4 | 60 | 1500 | 72,000/18,000 | 72,000/18,000 | 0/0 | 0/0 | 0/0 | 0/0 | 9,600.0 | 1.38/8.13 | 23.2 | 14.1 |
| final-refine | 1 | native · runtime-concurrent | 4 | 60 | 1500 | 72,000/18,000 | 72,000/17,979 | 0/21 | 0/0 | 0/0 | 0/0 | 9,588.8 | 4.72/260.05 | 23.7 | 124.1 |
| final-sustained-rates | 1 | sqlite · runtime-concurrent | 4 | 60 | 160 | 7,680/1,920 | 7,680/1,920 | 0/0 | 0/0 | 0/0 | 0/0 | 1,024.0 | 2.49/9.44 | 4.5 | 13.6 |
| final-sustained-rates | 1 | native · runtime-concurrent | 4 | 60 | 160 | 7,680/1,920 | 7,680/1,920 | 0/0 | 0/0 | 0/0 | 0/0 | 1,024.0 | 2.36/12.58 | 3.4 | 80.7 |
| final-sustained-rates | 1 | sqlite · runtime-concurrent | 4 | 60 | 400 | 19,200/4,800 | 19,200/4,800 | 0/0 | 0/0 | 0/0 | 0/0 | 2,560.0 | 1.97/8.13 | 8.2 | 14.3 |
| final-sustained-rates | 1 | native · runtime-concurrent | 4 | 60 | 400 | 19,200/4,800 | 19,200/4,800 | 0/0 | 0/0 | 0/0 | 0/0 | 2,560.0 | 3.15/17.83 | 12.3 | 81.0 |
| final-sustained-rates | 1 | sqlite · runtime-concurrent | 4 | 60 | 600 | 28,800/7,200 | 28,800/7,200 | 0/0 | 0/0 | 0/0 | 0/0 | 3,840.0 | 3.28/11.01 | 17.8 | 14.4 |
| final-sustained-rates | 1 | native · runtime-concurrent | 4 | 60 | 600 | 28,800/7,200 | 28,800/7,200 | 0/0 | 0/0 | 0/0 | 0/0 | 3,840.0 | 3.15/46.14 | 16.0 | 82.2 |
| final-sustained-rates | 1 | sqlite · runtime-concurrent | 4 | 60 | 800 | 38,400/9,600 | 38,400/9,600 | 0/0 | 0/0 | 0/0 | 0/0 | 5,120.0 | 2.36/10.49 | 21.4 | 14.5 |
| final-sustained-rates | 1 | native · runtime-concurrent | 4 | 60 | 800 | 38,400/9,600 | 38,400/9,599 | 0/1 | 0/0 | 0/0 | 0/0 | 5,119.5 | 2.75/75.50 | 18.3 | 84.5 |
| final-sustained-rates | 1 | sqlite · runtime-concurrent | 4 | 60 | 1600 | 76,800/19,200 | 76,800/19,200 | 0/0 | 0/0 | 0/0 | 0/0 | 10,240.0 | 0.29/11.01 | 31.4 | 14.6 |
| final-sustained-rates | 1 | native · runtime-concurrent | 4 | 60 | 1600 | 76,800/19,200 | 76,800/19,186 | 0/14 | 0/0 | 0/0 | 0/0 | 10,232.5 | 2.23/176.16 | 25.7 | 106.9 |
| final-sustained-rates | 1 | sqlite · runtime-concurrent | 4 | 60 | 2000 | 96,000/24,000 | 96,000/24,000 | 0/0 | 0/0 | 0/0 | 0/0 | 12,800.0 | 0.11/7.86 | 33.5 | 14.5 |
| final-sustained-rates | 1 | native · runtime-concurrent | 4 | 60 | 2000 | 96,000/24,000 | 96,000/23,003 | 0/103 | 0/894 | 0/0 | 0/0 | 12,268.3 | 2.36/436.21 | 33.6 | 197.3 |
| final-sustained-rates | 1 | sqlite · runtime-concurrent | 4 | 60 | 2500 | 120,000/30,000 | 119,943/30,000 | 0/0 | 57/0 | 0/0 | 0/0 | 16,000.0 | 0.16/6.55 | 38.2 | 16.5 |
| final-sustained-rates | 1 | native · runtime-concurrent | 4 | 60 | 2500 | 120,000/30,000 | 120,000/23,700 | 0/139 | 0/6,161 | 0/0 | 0/0 | 12,640.0 | 2.23/469.76 | 37.2 | 187.6 |

</details>

<details>
<summary>Matched fixture, repeated comparisons and soaks</summary>

| Capture | Trial | Engine · path | Shards | s | Req/s | Offered R/W | Window R/W | Drain R/W | Refused R/W | Expired R/W | Errors R/W | W rows/s | E2E p99 R/W ms | CPU s | RSS MiB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| checkout-baseline-exact | 1 | sqlite · runtime | 4 | 20 | 1300 | 20,800/5,200 | 20,800/5,200 | 0/0 | 0/0 | 0/0 | 0/0 | 8,320.0 | 6.29/15.20 | 6.2 | 13.6 |
| checkout-baseline-exact | 1 | native · runtime | 4 | 20 | 1300 | 20,800/5,200 | 20,800/1,723 | 0/132 | 0/3,345 | 0/0 | 0/0 | 2,756.8 | 26.21/2,147.48 | 16.2 | 78.3 |
| final-audited-runtime | 1 | sqlite · runtime-concurrent | 4 | 60 | 1300 | 62,400/15,600 | 62,400/15,600 | 0/0 | 0/0 | 0/0 | 0/0 | 8,320.0 | 1.44/9.96 | 19.7 | 15.6 |
| final-audited-runtime | 1 | native · runtime-concurrent | 4 | 60 | 1300 | 62,400/15,600 | 62,400/15,595 | 0/5 | 0/0 | 0/0 | 0/0 | 8,317.3 | 1.90/184.55 | 19.2 | 108.1 |
| final-audited-runtime | 1 | sqlite · runtime-fullfsync | 4 | 60 | 1300 | 62,400/15,600 | 62,392/15,449 | 0/4 | 8/147 | 0/0 | 0/0 | 8,239.5 | 10.49/704.64 | 24.2 | 17.1 |
| final-audited-sustained | 1 | sqlite · runtime-concurrent | 4 | 300 | 1300 | 312,000/78,000 | 311,256/77,971 | 0/0 | 744/29 | 0/0 | 0/0 | 8,316.9 | 28.31/54.53 | 87.6 | 16.2 |
| final-audited-sustained | 1 | native · runtime-concurrent | 4 | 300 | 1300 | 312,000/78,000 | 312,000/77,436 | 0/5 | 0/559 | 0/0 | 0/0 | 8,259.8 | 4.06/738.20 | 81.5 | 189.3 |
| final-barrier-control | 1 | sqlite · runtime-fullfsync | 4 | 60 | 1300 | 62,400/15,600 | 62,400/15,589 | 0/11 | 0/0 | 0/0 | 0/0 | 8,314.1 | 6.82/96.47 | 27.8 | 16.4 |
| final-barrier-control | 1 | native · runtime-concurrent | 4 | 60 | 1300 | 62,400/15,600 | 62,400/15,595 | 0/5 | 0/0 | 0/0 | 0/0 | 8,317.3 | 2.23/167.77 | 22.9 | 115.9 |
| final-best-shard | 1 | sqlite · runtime-concurrent | 8 | 60 | 1300 | 62,400/15,600 | 62,400/15,600 | 0/0 | 0/0 | 0/0 | 0/0 | 8,320.0 | 1.64/8.39 | 24.9 | 23.5 |
| final-best-shard | 1 | native · runtime-concurrent | 8 | 60 | 1300 | 62,400/15,600 | 62,400/15,588 | 0/12 | 0/0 | 0/0 | 0/0 | 8,313.6 | 2.75/201.33 | 26.4 | 233.5 |
| final-best-shard | 1 | native · runtime-concurrent | 8 | 600 | 1300 | 624,000/156,000 | 624,000/155,993 | 0/7 | 0/0 | 0/0 | 0/0 | 8,319.6 | 1.70/201.33 | 232.2 | 640.6 |
| final-exact | 1 | sqlite · runtime | 4 | 20 | 1300 | 20,800/5,200 | 20,800/5,200 | 0/0 | 0/0 | 0/0 | 0/0 | 8,320.0 | 1.64/7.08 | 7.7 | 14.1 |
| final-exact | 1 | native · runtime | 4 | 20 | 1300 | 20,800/5,200 | 20,800/4,341 | 0/123 | 0/736 | 0/0 | 0/0 | 6,945.6 | 2.03/738.20 | 8.1 | 91.1 |
| final-qualification | 1 | sqlite · runtime-concurrent | 4 | 20 | 1300 | 20,800/5,200 | 20,800/5,200 | 0/0 | 0/0 | 0/0 | 0/0 | 8,320.0 | 6.29/11.53 | 7.1 | 15.5 |
| final-qualification | 1 | native · runtime-concurrent | 4 | 20 | 1300 | 20,800/5,200 | 20,800/5,189 | 0/11 | 0/0 | 0/0 | 0/0 | 8,302.4 | 7.60/234.88 | 5.9 | 107.0 |
| final-qualification | 2 | native · runtime-concurrent | 4 | 20 | 1300 | 20,800/5,200 | 20,800/4,858 | 0/7 | 0/335 | 0/0 | 0/0 | 7,772.8 | 7.86/1,207.96 | 5.9 | 114.3 |
| final-qualification | 2 | sqlite · runtime-concurrent | 4 | 20 | 1300 | 20,800/5,200 | 20,800/5,200 | 0/0 | 0/0 | 0/0 | 0/0 | 8,320.0 | 17.83/28.31 | 7.2 | 15.9 |
| final-qualification | 3 | sqlite · runtime-concurrent | 4 | 20 | 1300 | 20,800/5,200 | 20,800/5,200 | 0/0 | 0/0 | 0/0 | 0/0 | 8,320.0 | 6.29/10.49 | 6.9 | 15.4 |
| final-qualification | 3 | native · runtime-concurrent | 4 | 20 | 1300 | 20,800/5,200 | 20,800/5,188 | 0/12 | 0/0 | 0/0 | 0/0 | 8,300.8 | 7.60/260.05 | 7.0 | 111.3 |
| final-qualification | 4 | native · runtime-concurrent | 4 | 20 | 1300 | 20,800/5,200 | 20,800/4,997 | 0/6 | 0/197 | 0/0 | 0/0 | 7,995.2 | 7.08/905.97 | 6.0 | 104.0 |
| final-qualification | 4 | sqlite · runtime-concurrent | 4 | 20 | 1300 | 20,800/5,200 | 20,800/5,200 | 0/0 | 0/0 | 0/0 | 0/0 | 8,320.0 | 25.17/26.21 | 6.3 | 14.6 |
| final-qualification | 5 | sqlite · runtime-concurrent | 4 | 20 | 1300 | 20,800/5,200 | 20,800/5,200 | 0/0 | 0/0 | 0/0 | 0/0 | 8,320.0 | 8.39/13.63 | 7.0 | 15.3 |
| final-qualification | 5 | native · runtime-concurrent | 4 | 20 | 1300 | 20,800/5,200 | 20,800/4,967 | 0/21 | 0/212 | 0/0 | 0/0 | 7,947.2 | 12.58/1,006.63 | 5.6 | 104.1 |
| final-soak | 1 | native · runtime-concurrent | 4 | 600 | 800 | 384,000/96,000 | 384,000/95,999 | 0/1 | 0/0 | 0/0 | 0/0 | 5,119.9 | 3.93/142.61 | 127.9 | 419.7 |
| final-soak | 1 | sqlite · runtime-concurrent | 4 | 600 | 800 | 384,000/96,000 | 384,000/96,000 | 0/0 | 0/0 | 0/0 | 0/0 | 5,120.0 | 3.80/12.58 | 168.1 | 15.3 |
| final-sustained | 1 | sqlite · runtime-concurrent | 4 | 60 | 1300 | 62,400/15,600 | 62,400/15,600 | 0/0 | 0/0 | 0/0 | 0/0 | 8,320.0 | 15.73/48.23 | 19.1 | 15.5 |
| final-sustained | 1 | native · runtime-concurrent | 4 | 60 | 1300 | 62,400/15,600 | 62,400/15,572 | 0/6 | 0/22 | 0/0 | 0/0 | 8,305.1 | 6.29/469.76 | 19.7 | 153.5 |
| final-sustained | 1 | native · runtime-concurrent | 4 | 300 | 1300 | 312,000/78,000 | 311,983/76,800 | 0/12 | 17/1,188 | 0/0 | 0/0 | 8,192.0 | 8.13/905.97 | 92.9 | 146.9 |
| final-sustained | 1 | sqlite · runtime-concurrent | 4 | 300 | 1300 | 312,000/78,000 | 311,941/78,000 | 0/0 | 59/0 | 0/0 | 0/0 | 8,320.0 | 17.83/27.26 | 94.0 | 16.1 |
| screen-exact | 1 | sqlite · runtime | 4 | 20 | 1300 | 20,800/5,200 | 20,800/5,197 | 0/3 | 0/0 | 0/0 | 0/0 | 8,315.2 | 58.72/234.88 | 10.9 | 15.5 |
| screen-exact | 1 | native · runtime | 4 | 20 | 1300 | 20,800/5,200 | 20,795/2,162 | 5/131 | 0/2,907 | 0/0 | 0/0 | 3,459.2 | 24.12/1,946.16 | 17.8 | 85.1 |

</details>

<details>
<summary>Fixed load across shard counts and reader controls</summary>

| Capture | Trial | Engine · path | Shards | s | Req/s | Offered R/W | Window R/W | Drain R/W | Refused R/W | Expired R/W | Errors R/W | W rows/s | E2E p99 R/W ms | CPU s | RSS MiB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| capacity-read-only | 1 | sqlite · runtime-concurrent | 4 | 10 | 1300 | 13,000/0 | 12,967/0 | 30/0 | 0/0 | 3/0 | 0/0 | 0.0 | 30.41/— | 1.3 | 11.6 |
| capacity-read-only | 1 | native · runtime-concurrent | 4 | 10 | 1300 | 13,000/0 | 13,000/0 | 0/0 | 0/0 | 0/0 | 0/0 | 0.0 | 37.75/— | 1.0 | 34.4 |
| capacity-reader-phases | 1 | native · runtime | 4 | 10 | 1300 | 10,400/2,600 | 10,400/1,416 | 0/127 | 0/1,057 | 0/0 | 0/0 | 4,531.2 | 5.51/1,476.40 | 15.9 | 104.7 |
| capacity-reader-phases | 1 | native · runtime-concurrent | 4 | 10 | 1300 | 10,400/2,600 | 10,400/2,529 | 0/52 | 0/19 | 0/0 | 0/0 | 8,092.8 | 7.34/570.43 | 3.5 | 86.2 |
| capacity-reader-phases | 1 | native · runtime-checkpoint | 4 | 10 | 1300 | 10,400/2,600 | 10,400/920 | 0/142 | 0/1,538 | 0/0 | 0/0 | 2,944.0 | 18.87/2,818.57 | 2.4 | 67.7 |
| capacity-reader-phases | 1 | native · runtime-overflow | 4 | 10 | 1300 | 10,400/2,600 | 10,367/2,050 | 4/87 | 29/463 | 0/0 | 0/0 | 820.0 | 96.47/1,342.18 | 3.2 | 95.7 |
| capacity-shards | 1 | native · runtime-concurrent | 1 | 3 | 1300 | 3,120/780 | 3,120/268 | 0/36 | 0/476 | 0/0 | 0/0 | 2,858.7 | 14.68/704.64 | 0.7 | 33.2 |
| capacity-shards | 1 | native · runtime-concurrent | 2 | 3 | 1300 | 3,120/780 | 3,116/493 | 0/70 | 4/217 | 0/0 | 0/0 | 5,258.7 | 52.43/671.09 | 1.1 | 57.8 |
| capacity-shards | 1 | native · runtime-concurrent | 4 | 3 | 1300 | 3,120/780 | 3,119/729 | 1/51 | 0/0 | 0/0 | 0/0 | 7,776.0 | 6.55/419.43 | 0.9 | 66.1 |
| capacity-shards | 1 | native · runtime-concurrent | 8 | 3 | 1300 | 3,120/780 | 3,120/774 | 0/6 | 0/0 | 0/0 | 0/0 | 8,256.0 | 2.75/75.50 | 2.6 | 157.5 |
| capacity-shards | 1 | native · runtime-concurrent | 16 | 3 | 1300 | 3,120/780 | 3,120/768 | 0/12 | 0/0 | 0/0 | 0/0 | 8,192.0 | 3.15/109.05 | 4.7 | 233.3 |
| capacity-shards | 1 | native · runtime-concurrent | 32 | 3 | 1300 | 3,120/780 | 3,120/773 | 0/7 | 0/0 | 0/0 | 0/0 | 8,245.3 | 4.98/88.08 | 7.1 | 516.9 |

</details>

## Repeated four-shard comparison

Each row uses only trials that contain both engines in the same capture and configuration. Ranges are minimum / median / maximum across runs. Five paired repetitions are required for the requested repeated comparison. Per-second completions and final drain counts alone cannot establish the absence of sustained queue growth.

| Capture | Engine | Paired trials | W rows/s | Read p99 ms | Write p99 ms | Trials ≥8,320 W rows/s | Trials R p99 <3 ms | Trials W p99 <50 ms | Trials zero W refusals | Trials zero expiry/error |
|---|---|---|---|---|---|---|---|---|---|---|
| final-qualification | sqlite | 5 | 8,320.00 / 8,320.00 / 8,320.00 | 6.29 / 8.39 / 25.17 | 10.49 / 13.63 / 28.31 | 5 | 0 | 5 | 5 | 5 |
| final-qualification | native | 5 | 7,772.80 / 7,995.20 / 8,302.40 | 7.08 / 7.60 / 12.58 | 234.88 / 905.97 / 1,207.96 | 0 | 0 | 0 | 2 | 5 |

## Closed-loop concurrency

Fixed-total keeps 32 clients across all shards. Fixed-shard uses two clients per shard. Each closed-loop request includes authentication and the embedded database call. These records expose measured completions, refusals and errors. Group/barrier counters include the final drain.

| Suite | Capture | Shards | Clients | Reads/s | W rows/s | Completions R/W | Refused R/W | Errors | Client p99 R/W ms | Txn/barrier | CPU s | RSS MiB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| fixed-shard | capacity-fixed-shard | 1 | 2 | 680.9 | 5,124.6 | 2045/481 | 0/0 | 0 | 0.11/39.51 | 1.00 | 0.6 | 28.3 |
| fixed-shard | capacity-fixed-shard | 2 | 4 | 966.7 | 7,634.7 | 2901/716 | 0/0 | 0 | 0.14/52.77 | 1.33 | 0.8 | 42.3 |
| fixed-shard | capacity-fixed-shard | 4 | 8 | 981.7 | 7,557.6 | 2947/709 | 0/0 | 0 | 0.35/103.42 | 1.48 | 0.9 | 51.1 |
| fixed-shard | capacity-fixed-shard | 8 | 16 | 1,601.2 | 12,574.9 | 4808/1180 | 0/0 | 0 | 0.11/176.81 | 1.49 | 1.5 | 87.9 |
| fixed-shard | capacity-fixed-shard | 16 | 32 | 2,145.6 | 16,898.5 | 6440/1585 | 0/0 | 0 | 0.42/245.18 | 1.54 | 3.1 | 145.8 |
| fixed-shard | capacity-fixed-shard | 32 | 64 | 1,930.9 | 15,683.4 | 5811/1475 | 0/0 | 0 | 0.85/600.28 | 1.50 | 4.3 | 229.1 |
| fixed-total | capacity-fixed-total | 1 | 32 | 1,601.5 | 13,128.8 | 4809/1232 | 0/2 | 0 | 0.29/268.58 | 8.10 | 1.1 | 41.5 |
| fixed-total | capacity-fixed-total | 2 | 32 | 1,187.3 | 9,360.0 | 3564/878 | 18/29 | 0 | 14.41/355.06 | 6.36 | 0.9 | 58.7 |
| fixed-total | capacity-fixed-total | 4 | 32 | 2,225.0 | 16,500.5 | 6684/1549 | 0/81 | 0 | 0.18/418.31 | 3.34 | 1.5 | 85.4 |
| fixed-total | capacity-fixed-total | 8 | 32 | 2,418.1 | 18,740.0 | 7259/1758 | 0/0 | 0 | 0.21/263.49 | 2.21 | 1.9 | 118.8 |
| fixed-total | capacity-fixed-total | 16 | 32 | 1,877.7 | 15,040.6 | 5637/1411 | 0/0 | 0 | 0.81/225.79 | 1.54 | 2.8 | 145.2 |
| fixed-total | capacity-fixed-total | 32 | 32 | 1,639.2 | 13,017.8 | 4924/1222 | 0/0 | 0 | 0.25/490.55 | 1.20 | 3.3 | 205.1 |

## Fixed-load shard selection

Each completed six-arm fixed-load screen yields one candidate. Selection minimizes unsuccessful arrivals across both lanes, then minimizes the worse ratio of observed read and write p99 to the 3 ms and 50 ms targets, then maximizes in-window write throughput. The duration, drain and RSS below apply to that candidate. A three-second result requires longer validation before choosing a production shard count.

| Capture | Trial | Shards | Req/s | s | Unsuccessful R+W | Read p99 ms | Write p99 ms | W rows/s | Drain R/W | CPU s | RSS MiB |
|---|---|---|---|---|---|---|---|---|---|---|---|
| capacity-shards | 1 | 8 | 1300 | 3 | 0 | 2.75 | 75.50 | 8,256.0 | 0/6 | 2.6 | 157.5 |

## Grouping, queue time and fairness

Counts are sums of per-shard measurement deltas including drain. Txn/barrier divides successful WAL transactions by successful commit barriers. Native VFS syncs count data and WAL synchronizations, including checkpoint activity. Harness queue wait starts at enqueue. Service starts at dequeue and includes authentication, runtime admission and storage. Each p50/p95/p99 triple describes one distribution. Jain fairness uses the per-tenant in-window completion fraction separately for reads and writes.

| Capture | Trial | Engine | Shards | Req/s | s | Scheduler groups | Requests | Requests/group | WAL txn | Commit barriers | Txn/barrier | Native VFS syncs | W queue p50/95/99 ms | W service p50/95/99 ms | Jain R/W |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| capacity-shards | 1 | native | 1 | 1300 | 3 | 152 | 304 | 2.00 | 304 | 152 | 2.00 | 156 | 301.99/637.53/671.09 | 39.85/62.91/335.54 | 1.0000/0.9997 |
| capacity-shards | 1 | native | 2 | 1300 | 3 | 283 | 563 | 1.99 | 563 | 283 | 1.99 | 291 | 335.54/570.43/637.53 | 41.94/71.30/209.72 | 1.0000/0.9968 |
| capacity-shards | 1 | native | 4 | 1300 | 3 | 488 | 780 | 1.60 | 780 | 488 | 1.60 | 500 | 0.01/83.89/352.32 | 39.85/62.91/385.88 | 1.0000/0.9978 |
| capacity-shards | 1 | native | 8 | 1300 | 3 | 652 | 780 | 1.20 | 780 | 652 | 1.20 | 652 | 0.01/0.03/3.54 | 30.41/54.53/75.50 | 1.0000/0.9997 |
| capacity-shards | 1 | native | 16 | 1300 | 3 | 689 | 780 | 1.13 | 780 | 689 | 1.13 | 689 | 0.01/0.06/1.31 | 44.04/88.08/104.86 | 1.0000/0.9987 |
| capacity-shards | 1 | native | 32 | 1300 | 3 | 761 | 780 | 1.02 | 780 | 761 | 1.02 | 761 | 0.01/0.05/0.72 | 32.51/71.30/88.08 | 1.0000/0.9991 |
| checkout-baseline-exact | 1 | sqlite | 4 | 1300 | 20 | 5,200 | 5,200 | 1.00 | — | — | — | — | 0.01/2.62/6.55 | 2.03/9.44/14.16 | 1.0000/1.0000 |
| checkout-baseline-exact | 1 | native | 4 | 1300 | 20 | 1,855 | 1,855 | 1.00 | 1,855 | 1,855 | 1.00 | — | 1,476.40/2,013.27/2,080.37 | 41.94/83.89/121.63 | 1.0000/0.9942 |
| final-audited-runtime | 1 | sqlite | 4 | 1300 | 60 | 15,552 | 15,600 | 1.00 | — | — | — | — | 0.01/0.02/0.08 | 0.85/2.49/8.91 | 1.0000/1.0000 |
| final-audited-runtime | 1 | native | 4 | 1300 | 60 | 11,833 | 15,600 | 1.32 | 15,600 | 11,833 | 1.32 | 12,193 | 0.01/48.23/117.44 | 22.02/46.14/134.22 | 1.0000/1.0000 |
| final-audited-runtime | 1 | sqlite | 4 | 1300 | 60 | 10,991 | 15,453 | 1.41 | — | — | — | — | 0.01/218.10/637.53 | 26.21/75.50/104.86 | 1.0000/1.0000 |
| final-audited-sustained | 1 | sqlite | 4 | 1300 | 300 | 76,619 | 77,971 | 1.02 | — | — | — | — | 0.01/0.11/10.49 | 0.82/11.01/28.31 | 1.0000/1.0000 |
| final-audited-sustained | 1 | native | 4 | 1300 | 300 | 54,594 | 77,441 | 1.42 | 77,441 | 54,594 | 1.42 | 56,526 | 0.01/92.27/637.53 | 26.21/75.50/142.61 | 1.0000/1.0000 |
| final-barrier-control | 1 | sqlite | 4 | 1300 | 60 | 11,425 | 15,600 | 1.37 | — | — | — | — | 0.01/15.73/44.04 | 24.12/54.53/83.89 | 1.0000/1.0000 |
| final-barrier-control | 1 | native | 4 | 1300 | 60 | 11,695 | 15,600 | 1.33 | 15,600 | 11,695 | 1.33 | 12,055 | 0.01/39.85/109.05 | 23.07/44.04/125.83 | 1.0000/1.0000 |
| final-best-shard | 1 | sqlite | 8 | 1300 | 60 | 15,594 | 15,600 | 1.00 | — | — | — | — | 0.01/0.03/0.06 | 0.98/3.01/8.13 | 1.0000/1.0000 |
| final-best-shard | 1 | native | 8 | 1300 | 60 | 13,547 | 15,600 | 1.15 | 15,600 | 13,547 | 1.15 | 13,874 | 0.01/0.25/100.66 | 23.07/56.62/184.55 | 1.0000/1.0000 |
| final-best-shard | 1 | native | 8 | 1300 | 600 | 135,289 | 156,000 | 1.15 | 156,000 | 135,289 | 1.15 | 139,183 | 0.01/0.20/100.66 | 23.07/60.82/167.77 | 1.0000/1.0000 |
| final-exact | 1 | sqlite | 4 | 1300 | 20 | 5,200 | 5,200 | 1.00 | — | — | — | — | 0.01/0.02/0.38 | 0.92/2.88/6.82 | 1.0000/1.0000 |
| final-exact | 1 | native | 4 | 1300 | 20 | 4,464 | 4,464 | 1.00 | 4,464 | 4,464 | 1.00 | 4,554 | 536.87/671.09/738.20 | 17.83/25.17/44.04 | 1.0000/0.9990 |
| final-qualification | 1 | sqlite | 4 | 1300 | 20 | 5,180 | 5,200 | 1.00 | — | — | — | — | 0.01/0.08/0.69 | 0.82/3.80/8.91 | 1.0000/1.0000 |
| final-qualification | 1 | native | 4 | 1300 | 20 | 3,696 | 5,200 | 1.41 | 5,200 | 3,696 | 1.41 | 3,795 | 0.01/104.86/159.38 | 26.21/50.33/192.94 | 1.0000/1.0000 |
| final-qualification | 2 | native | 4 | 1300 | 20 | 3,209 | 4,865 | 1.52 | 4,865 | 3,209 | 1.52 | 3,299 | 0.02/771.75/1,140.85 | 30.41/117.44/260.05 | 1.0000/0.9997 |
| final-qualification | 2 | sqlite | 4 | 1300 | 20 | 5,121 | 5,200 | 1.02 | — | — | — | — | 0.01/0.08/0.95 | 0.85/8.91/27.26 | 1.0000/1.0000 |
| final-qualification | 3 | sqlite | 4 | 1300 | 20 | 5,181 | 5,200 | 1.00 | — | — | — | — | 0.01/0.08/0.66 | 0.79/3.54/8.39 | 1.0000/1.0000 |
| final-qualification | 3 | native | 4 | 1300 | 20 | 3,605 | 5,200 | 1.44 | 5,200 | 3,605 | 1.44 | 3,704 | 0.01/113.25/209.72 | 28.31/52.43/184.55 | 1.0000/1.0000 |
| final-qualification | 4 | native | 4 | 1300 | 20 | 3,423 | 5,003 | 1.46 | 5,003 | 3,423 | 1.46 | 3,516 | 0.01/637.53/805.31 | 28.31/96.47/209.72 | 1.0000/0.9998 |
| final-qualification | 4 | sqlite | 4 | 1300 | 20 | 5,157 | 5,200 | 1.01 | — | — | — | — | 0.01/0.06/2.23 | 0.79/4.46/13.63 | 1.0000/1.0000 |
| final-qualification | 5 | sqlite | 4 | 1300 | 20 | 5,182 | 5,200 | 1.00 | — | — | — | — | 0.01/0.38/1.84 | 0.85/5.24/12.06 | 1.0000/1.0000 |
| final-qualification | 5 | native | 4 | 1300 | 20 | 3,120 | 4,988 | 1.60 | 4,988 | 3,120 | 1.60 | 3,213 | 0.04/671.09/939.52 | 35.65/104.86/234.88 | 1.0000/0.9999 |
| final-soak | 1 | native | 4 | 800 | 600 | 92,632 | 96,000 | 1.04 | 96,000 | 92,632 | 1.04 | 95,041 | 0.01/0.08/54.53 | 6.55/33.55/96.47 | 1.0000/1.0000 |
| final-soak | 1 | sqlite | 4 | 800 | 600 | 95,899 | 96,000 | 1.00 | — | — | — | — | 0.01/0.06/0.34 | 1.11/4.19/11.53 | 1.0000/1.0000 |
| final-sustained | 1 | sqlite | 4 | 1300 | 60 | 15,306 | 15,600 | 1.02 | — | — | — | — | 0.01/0.06/4.72 | 0.85/14.16/33.55 | 1.0000/1.0000 |
| final-sustained | 1 | native | 4 | 1300 | 60 | 10,725 | 15,578 | 1.45 | 15,578 | 10,725 | 1.45 | 11,205 | 0.01/134.22/402.65 | 28.31/71.30/176.16 | 1.0000/1.0000 |
| final-sustained | 1 | native | 4 | 1300 | 300 | 54,963 | 76,812 | 1.40 | 76,812 | 54,963 | 1.40 | 57,519 | 0.01/113.25/805.31 | 25.17/88.08/150.99 | 1.0000/1.0000 |
| final-sustained | 1 | sqlite | 4 | 1300 | 300 | 77,009 | 78,000 | 1.01 | — | — | — | — | 0.01/0.07/2.88 | 0.82/11.01/23.07 | 1.0000/1.0000 |
| screen-exact | 1 | sqlite | 4 | 1300 | 20 | 5,200 | 5,200 | 1.00 | — | — | — | — | 0.10/83.89/218.10 | 7.08/18.87/56.62 | 1.0000/1.0000 |
| screen-exact | 1 | native | 4 | 1300 | 20 | 2,293 | 2,293 | 1.00 | 2,293 | 2,293 | 1.00 | 2,349 | 1,140.85/1,677.72/1,879.05 | 30.41/62.91/176.16 | 1.0000/0.9946 |

### Instrumented synchronization calls

The supplemental executable counts SQLite xSync completions for all SQLite connections during the workload and drain, including the catalog when native owns the physical shard. The native data/WAL counters use the same interval. Combined calls sum these disjoint file sets. SQLite FULL and NORMAL are xSync mode flags. DATAONLY is an independent flag that may accompany a mode. Storage devices can implement a synchronization call with multiple lower-level operations.

| Capture | Trial | Path | Engine | Shards | Req/s | s | SQLite DB/WAL/journal/other | SQLite calls | FULL/NORMAL/DATAONLY | SQLite errors | SQLite sync s | Native data/WAL | Combined calls |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| final-audited-runtime | 1 | runtime-concurrent | sqlite | 4 | 1300 | 60 | 355/16,272/0/0 | 16,627 | 0/16,627/0 | 0 | 3.329 | — | 16,627 |
| final-audited-runtime | 1 | runtime-concurrent | native | 4 | 1300 | 60 | 0/0/0/0 | 0 | 0/0/0 | 0 | 0.000 | 240/11,953 | 12,193 |
| final-audited-runtime | 1 | runtime-fullfsync | sqlite | 4 | 1300 | 60 | 311/11,618/0/0 | 11,929 | 11,929/0/0 | 0 | 180.454 | — | 11,929 |
| final-audited-sustained | 1 | runtime-concurrent | sqlite | 4 | 1300 | 300 | 1,820/80,405/0/0 | 82,225 | 0/82,225/0 | 0 | 87.626 | — | 82,225 |
| final-audited-sustained | 1 | runtime-concurrent | native | 4 | 1300 | 300 | 0/0/0/0 | 0 | 0/0/0 | 0 | 0.000 | 1,288/55,238 | 56,526 |
| final-barrier-control | 1 | runtime-fullfsync | sqlite | 4 | 1300 | 60 | 318/12,067/0/0 | 12,385 | 12,385/0/0 | 0 | 174.325 | — | 12,385 |
| final-barrier-control | 1 | runtime-concurrent | native | 4 | 1300 | 60 | 0/0/0/0 | 0 | 0/0/0 | 0 | 0.000 | 240/11,815 | 12,055 |
| final-best-shard | 1 | runtime-concurrent | sqlite | 8 | 1300 | 60 | 343/16,289/0/0 | 16,632 | 0/16,632/0 | 0 | 3.158 | — | 16,632 |
| final-best-shard | 1 | runtime-concurrent | native | 8 | 1300 | 60 | 0/0/0/0 | 0 | 0/0/0 | 0 | 0.000 | 218/13,656 | 13,874 |
| final-best-shard | 1 | runtime-concurrent | native | 8 | 1300 | 600 | 0/0/0/0 | 0 | 0/0/0 | 0 | 0.000 | 2,596/136,587 | 139,183 |
| final-exact | 1 | runtime | sqlite | 4 | 1300 | 20 | 111/5,426/0/0 | 5,537 | 0/5,537/0 | 0 | 0.892 | — | 5,537 |
| final-exact | 1 | runtime | native | 4 | 1300 | 20 | 0/0/0/0 | 0 | 0/0/0 | 0 | 0.000 | 60/4,494 | 4,554 |
| final-qualification | 1 | runtime-concurrent | sqlite | 4 | 1300 | 20 | 110/5,407/0/0 | 5,517 | 0/5,517/0 | 0 | 1.122 | — | 5,517 |
| final-qualification | 1 | runtime-concurrent | native | 4 | 1300 | 20 | 0/0/0/0 | 0 | 0/0/0 | 0 | 0.000 | 66/3,729 | 3,795 |
| final-qualification | 2 | runtime-concurrent | native | 4 | 1300 | 20 | 0/0/0/0 | 0 | 0/0/0 | 0 | 0.000 | 60/3,239 | 3,299 |
| final-qualification | 2 | runtime-concurrent | sqlite | 4 | 1300 | 20 | 109/5,344/0/0 | 5,453 | 0/5,453/0 | 0 | 3.166 | — | 5,453 |
| final-qualification | 3 | runtime-concurrent | sqlite | 4 | 1300 | 20 | 110/5,409/0/0 | 5,519 | 0/5,519/0 | 0 | 1.034 | — | 5,519 |
| final-qualification | 3 | runtime-concurrent | native | 4 | 1300 | 20 | 0/0/0/0 | 0 | 0/0/0 | 0 | 0.000 | 66/3,638 | 3,704 |
| final-qualification | 4 | runtime-concurrent | native | 4 | 1300 | 20 | 0/0/0/0 | 0 | 0/0/0 | 0 | 0.000 | 62/3,454 | 3,516 |
| final-qualification | 4 | runtime-concurrent | sqlite | 4 | 1300 | 20 | 110/5,382/0/0 | 5,492 | 0/5,492/0 | 0 | 1.077 | — | 5,492 |
| final-qualification | 5 | runtime-concurrent | sqlite | 4 | 1300 | 20 | 110/5,408/0/0 | 5,518 | 0/5,518/0 | 0 | 1.271 | — | 5,518 |
| final-qualification | 5 | runtime-concurrent | native | 4 | 1300 | 20 | 0/0/0/0 | 0 | 0/0/0 | 0 | 0.000 | 62/3,151 | 3,213 |
| final-refine | 1 | runtime-concurrent | sqlite | 4 | 1000 | 60 | 271/12,541/0/0 | 12,812 | 0/12,812/0 | 0 | 2.567 | — | 12,812 |
| final-refine | 1 | runtime-concurrent | native | 4 | 1000 | 60 | 0/0/0/0 | 0 | 0/0/0 | 0 | 0.000 | 178/11,279 | 11,457 |
| final-refine | 1 | runtime-concurrent | sqlite | 4 | 1400 | 60 | 380/17,188/0/0 | 17,568 | 0/17,568/0 | 0 | 4.649 | — | 17,568 |
| final-refine | 1 | runtime-concurrent | native | 4 | 1400 | 60 | 0/0/0/0 | 0 | 0/0/0 | 0 | 0.000 | 260/11,299 | 11,559 |
| final-refine | 1 | runtime-concurrent | sqlite | 4 | 1500 | 60 | 411/18,798/0/0 | 19,209 | 0/19,209/0 | 0 | 3.351 | — | 19,209 |
| final-refine | 1 | runtime-concurrent | native | 4 | 1500 | 60 | 0/0/0/0 | 0 | 0/0/0 | 0 | 0.000 | 282/11,710 | 11,992 |
| final-soak | 1 | runtime-concurrent | native | 4 | 800 | 600 | 0/0/0/0 | 0 | 0/0/0 | 0 | 0.000 | 1,606/93,435 | 95,041 |
| final-soak | 1 | runtime-concurrent | sqlite | 4 | 800 | 600 | 2,262/100,438/0/0 | 102,700 | 0/102,700/0 | 0 | 26.757 | — | 102,700 |
| final-sustained-rates | 1 | runtime-concurrent | sqlite | 4 | 160 | 60 | 36/1,996/0/0 | 2,032 | 0/2,032/0 | 0 | 0.507 | — | 2,032 |
| final-sustained-rates | 1 | runtime-concurrent | native | 4 | 160 | 60 | 0/0/0/0 | 0 | 0/0/0 | 0 | 0.000 | 16/1,928 | 1,944 |
| final-sustained-rates | 1 | runtime-concurrent | sqlite | 4 | 400 | 60 | 100/5,002/0/0 | 5,102 | 0/5,102/0 | 0 | 1.150 | — | 5,102 |
| final-sustained-rates | 1 | runtime-concurrent | native | 4 | 400 | 60 | 0/0/0/0 | 0 | 0/0/0 | 0 | 0.000 | 58/4,824 | 4,882 |
| final-sustained-rates | 1 | runtime-concurrent | sqlite | 4 | 600 | 60 | 157/7,519/0/0 | 7,676 | 0/7,676/0 | 0 | 2.391 | — | 7,676 |
| final-sustained-rates | 1 | runtime-concurrent | native | 4 | 600 | 60 | 0/0/0/0 | 0 | 0/0/0 | 0 | 0.000 | 98/7,200 | 7,298 |
| final-sustained-rates | 1 | runtime-concurrent | sqlite | 4 | 800 | 60 | 214/10,032/0/0 | 10,246 | 0/10,246/0 | 0 | 2.760 | — | 10,246 |
| final-sustained-rates | 1 | runtime-concurrent | native | 4 | 800 | 60 | 0/0/0/0 | 0 | 0/0/0 | 0 | 0.000 | 138/9,489 | 9,627 |
| final-sustained-rates | 1 | runtime-concurrent | sqlite | 4 | 1600 | 60 | 441/20,033/0/0 | 20,474 | 0/20,474/0 | 0 | 3.953 | — | 20,474 |
| final-sustained-rates | 1 | runtime-concurrent | native | 4 | 1600 | 60 | 0/0/0/0 | 0 | 0/0/0 | 0 | 0.000 | 302/12,139 | 12,441 |
| final-sustained-rates | 1 | runtime-concurrent | sqlite | 4 | 2000 | 60 | 553/25,050/0/0 | 25,603 | 0/25,603/0 | 0 | 3.879 | — | 25,603 |
| final-sustained-rates | 1 | runtime-concurrent | native | 4 | 2000 | 60 | 0/0/0/0 | 0 | 0/0/0 | 0 | 0.000 | 366/11,813 | 12,179 |
| final-sustained-rates | 1 | runtime-concurrent | sqlite | 4 | 2500 | 60 | 696/31,281/0/0 | 31,977 | 0/31,977/0 | 0 | 4.083 | — | 31,977 |
| final-sustained-rates | 1 | runtime-concurrent | native | 4 | 2500 | 60 | 0/0/0/0 | 0 | 0/0/0 | 0 | 0.000 | 378/12,111 | 12,489 |

### Native group stage timings

Each stage value is cumulative measured time divided by scheduler groups, in milliseconds per group. The wall column covers transact_group. Data sync includes checkpoint work. The final column reports the maximum observed runtime writer queue wait across shards over the full process, including setup and drain. These measurements use different timing boundaries from end-to-end request percentiles.

| Capture | Trial | Shards | s | Groups | Wall | Prepare | WAL append | WAL sync | Publish | Data sync | Max runtime queue ms incl. setup |
|---|---|---|---|---|---|---|---|---|---|---|---|
| capacity-shards | 1 | 1 | 3 | 152 | 21.461 | 0.305 | 3.536 | 14.201 | 0.013 | 1.669 | 316.75 |
| capacity-shards | 1 | 2 | 3 | 283 | 23.815 | 0.355 | 3.629 | 15.554 | 0.015 | 0.988 | 234.41 |
| capacity-shards | 1 | 4 | 3 | 488 | 24.203 | 0.203 | 4.678 | 15.614 | 0.006 | 1.633 | 381.24 |
| capacity-shards | 1 | 8 | 3 | 652 | 23.664 | 0.147 | 5.604 | 16.453 | 0.005 | 0.000 | 79.45 |
| capacity-shards | 1 | 16 | 3 | 689 | 37.132 | 0.158 | 10.725 | 24.771 | 0.007 | 0.000 | 90.81 |
| capacity-shards | 1 | 32 | 3 | 761 | 31.740 | 0.138 | 8.452 | 21.373 | 0.004 | 0.000 | 54.80 |
| checkout-baseline-exact | 1 | 4 | 20 | 1855 | 45.565 | 0.188 | 2.862 | 19.350 | 0.002 | 0.458 | 15.69 |
| final-audited-runtime | 1 | 4 | 60 | 11833 | 15.678 | 0.221 | 2.975 | 10.766 | 0.011 | 0.742 | 221.30 |
| final-audited-sustained | 1 | 4 | 300 | 54594 | 18.326 | 0.194 | 3.284 | 12.856 | 0.009 | 0.772 | 367.90 |
| final-barrier-control | 1 | 4 | 60 | 11695 | 16.212 | 0.282 | 3.111 | 10.903 | 0.019 | 0.757 | 263.90 |
| final-best-shard | 1 | 8 | 60 | 13547 | 20.166 | 0.247 | 3.625 | 14.040 | 0.016 | 0.827 | 314.28 |
| final-best-shard | 1 | 8 | 600 | 135289 | 20.167 | 0.217 | 3.686 | 14.063 | 0.014 | 0.684 | 536.88 |
| final-exact | 1 | 4 | 20 | 4464 | 18.160 | 0.196 | 4.481 | 12.320 | 0.014 | 0.287 | 5.39 |
| final-soak | 1 | 4 | 600 | 92632 | 8.433 | 0.180 | 0.794 | 6.095 | 0.012 | 0.533 | 285.50 |
| final-sustained | 1 | 4 | 60 | 10725 | 19.065 | 0.255 | 3.507 | 12.907 | 0.012 | 1.051 | 345.38 |
| final-sustained | 1 | 4 | 300 | 54963 | 17.959 | 0.224 | 3.518 | 11.874 | 0.011 | 0.958 | 448.31 |
| screen-exact | 1 | 4 | 20 | 2293 | 36.485 | 0.207 | 9.075 | 22.367 | 0.007 | 0.726 | 20.10 |

### Outstanding arrivals and runtime waiting

Each second-end sample counts successfully enqueued reads and writes still queued or executing. Early and late columns are medians across the first and last quarter of the measurement window. A finite queue can remain full while refusals accumulate. Runtime writer wait spans runtime enqueue to dequeue. Acknowledgement spans runtime enqueue to reply. Each p50/95/99 triple reports histogram bucket upper bounds in milliseconds, using per-shard count deltas from window start through drain, excluding setup. Older executables did not record these intervals.

| Capture | Trial | Engine | Req/s | s | Early median R/W | Late median R/W | Max R/W | Final R/W | Runtime wait p50/95/99 | Ack p50/95/99 |
|---|---|---|---|---|---|---|---|---|---|---|
| final-audited-runtime | 1 | sqlite | 1300 | 60 | 0.0/0.0 | 0.0/0.0 | 1.0/1.0 | 0/0 | 0.010/0.025/2.000 | 1.000/2.000/10.000 |
| final-audited-runtime | 1 | native | 1300 | 60 | 0.0/4.0 | 0.0/7.0 | 1.0/23.0 | 0/5 | 10.000/50.000/250.000 | 50.000/50.000/250.000 |
| final-audited-runtime | 1 | sqlite | 1300 | 60 | 0.0/7.0 | 0.0/6.0 | 6.0/136.0 | 0/4 | 10.000/50.000/250.000 | 50.000/250.000/250.000 |
| final-audited-sustained | 1 | sqlite | 1300 | 300 | 0.0/0.0 | 0.0/0.0 | 132.0/134.0 | 0/0 | 0.010/5.000/50.000 | 1.000/50.000/50.000 |
| final-audited-sustained | 1 | native | 1300 | 300 | 0.0/8.0 | 0.0/7.0 | 16.0/141.0 | 0/5 | 10.000/50.000/250.000 | 50.000/250.000/250.000 |
| final-barrier-control | 1 | sqlite | 1300 | 60 | 0.0/9.0 | 0.0/7.0 | 3.0/19.0 | 0/11 | 10.000/50.000/50.000 | 50.000/250.000/250.000 |
| final-barrier-control | 1 | native | 1300 | 60 | 0.0/7.0 | 0.0/6.0 | 1.0/25.0 | 0/5 | 10.000/50.000/250.000 | 50.000/50.000/250.000 |
| final-best-shard | 1 | sqlite | 1300 | 60 | 0.0/0.0 | 0.0/0.0 | 0.0/1.0 | 0/0 | 0.010/0.025/0.100 | 1.000/5.000/10.000 |
| final-best-shard | 1 | native | 1300 | 60 | 0.0/7.0 | 0.0/6.0 | 2.0/29.0 | 0/12 | 2.000/50.000/250.000 | 50.000/250.000/250.000 |
| final-best-shard | 1 | native | 1300 | 600 | 0.0/6.0 | 0.0/6.0 | 3.0/120.0 | 0/7 | 2.000/50.000/250.000 | 50.000/250.000/250.000 |
| final-exact | 1 | sqlite | 1300 | 20 | 0.0/0.0 | 0.0/0.0 | 0.0/1.0 | 0/0 | 0.010/0.025/0.050 | 1.000/5.000/10.000 |
| final-exact | 1 | native | 1300 | 20 | 0.0/95.0 | 0.0/125.0 | 0.0/129.0 | 0/123 | 0.010/0.025/0.250 | 50.000/50.000/50.000 |
| final-qualification | 1 | sqlite | 1300 | 20 | 0.0/0.0 | 0.0/0.0 | 1.0/0.0 | 0/0 | 0.010/0.100/2.000 | 1.000/5.000/10.000 |
| final-qualification | 1 | native | 1300 | 20 | 0.0/6.0 | 0.0/8.0 | 1.0/32.0 | 0/11 | 10.000/50.000/250.000 | 50.000/50.000/250.000 |
| final-qualification | 2 | native | 1300 | 20 | 0.0/6.0 | 0.0/14.0 | 5.0/142.0 | 0/7 | 50.000/250.000/250.000 | 50.000/250.000/1,000.000 |
| final-qualification | 2 | sqlite | 1300 | 20 | 0.0/0.0 | 0.0/0.0 | 6.0/3.0 | 0/0 | 0.010/1.000/50.000 | 1.000/10.000/50.000 |
| final-qualification | 3 | sqlite | 1300 | 20 | 0.0/0.0 | 0.0/0.0 | 10.0/2.0 | 0/0 | 0.010/0.100/2.000 | 1.000/5.000/10.000 |
| final-qualification | 3 | native | 1300 | 20 | 0.0/5.0 | 0.0/8.0 | 2.0/34.0 | 0/12 | 10.000/50.000/250.000 | 50.000/250.000/250.000 |
| final-qualification | 4 | native | 1300 | 20 | 0.0/8.0 | 0.0/74.0 | 0.0/140.0 | 0/6 | 10.000/50.000/250.000 | 50.000/250.000/250.000 |
| final-qualification | 4 | sqlite | 1300 | 20 | 0.0/0.0 | 0.0/0.0 | 0.0/1.0 | 0/0 | 0.010/0.250/5.000 | 1.000/5.000/50.000 |
| final-qualification | 5 | sqlite | 1300 | 20 | 0.0/0.0 | 0.0/0.0 | 8.0/3.0 | 0/0 | 0.010/1.000/5.000 | 1.000/5.000/50.000 |
| final-qualification | 5 | native | 1300 | 20 | 0.0/13.0 | 0.0/8.0 | 16.0/137.0 | 0/21 | 50.000/50.000/250.000 | 50.000/250.000/250.000 |
| final-refine | 1 | sqlite | 1000 | 60 | 0.0/0.0 | 0.0/0.0 | 0.0/1.0 | 0/0 | 0.010/0.050/1.000 | 1.000/5.000/10.000 |
| final-refine | 1 | native | 1000 | 60 | 0.0/1.0 | 0.0/2.0 | 2.0/20.0 | 0/3 | 0.010/50.000/250.000 | 10.000/50.000/250.000 |
| final-refine | 1 | sqlite | 1400 | 60 | 0.0/0.0 | 0.0/0.0 | 4.0/1.0 | 0/0 | 0.010/2.000/50.000 | 1.000/10.000/50.000 |
| final-refine | 1 | native | 1400 | 60 | 0.0/11.0 | 0.0/10.0 | 2.0/122.0 | 0/7 | 50.000/50.000/250.000 | 50.000/250.000/250.000 |
| final-refine | 1 | sqlite | 1500 | 60 | 0.0/0.0 | 0.0/0.0 | 0.0/1.0 | 0/0 | 0.010/0.025/1.000 | 1.000/5.000/10.000 |
| final-refine | 1 | native | 1500 | 60 | 0.0/8.0 | 0.0/13.0 | 2.0/37.0 | 0/21 | 50.000/50.000/250.000 | 50.000/250.000/250.000 |
| final-soak | 1 | native | 800 | 600 | 0.0/1.0 | 0.0/1.0 | 15.0/49.0 | 0/1 | 0.010/50.000/250.000 | 10.000/50.000/250.000 |
| final-soak | 1 | sqlite | 800 | 600 | 0.0/0.0 | 0.0/0.0 | 22.0/6.0 | 0/0 | 0.010/0.050/1.000 | 1.000/5.000/50.000 |
| final-sustained-rates | 1 | sqlite | 160 | 60 | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.025/0.050/0.100 | 1.000/5.000/10.000 |
| final-sustained-rates | 1 | native | 160 | 60 | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.025/0.050/0.100 | 10.000/10.000/50.000 |
| final-sustained-rates | 1 | sqlite | 400 | 60 | 0.0/0.0 | 0.0/0.0 | 0.0/0.0 | 0/0 | 0.010/0.025/0.050 | 1.000/5.000/10.000 |
| final-sustained-rates | 1 | native | 400 | 60 | 0.0/0.0 | 0.0/0.0 | 0.0/2.0 | 0/0 | 0.025/0.100/2.000 | 10.000/10.000/50.000 |
| final-sustained-rates | 1 | sqlite | 600 | 60 | 0.0/0.0 | 0.0/0.0 | 0.0/1.0 | 0/0 | 0.010/0.050/0.500 | 2.000/5.000/50.000 |
| final-sustained-rates | 1 | native | 600 | 60 | 0.0/0.0 | 0.0/0.0 | 0.0/4.0 | 0/0 | 0.010/0.250/50.000 | 10.000/50.000/50.000 |
| final-sustained-rates | 1 | sqlite | 800 | 60 | 0.0/0.0 | 0.0/0.0 | 0.0/1.0 | 0/0 | 0.010/0.050/0.250 | 2.000/5.000/10.000 |
| final-sustained-rates | 1 | native | 800 | 60 | 0.0/0.0 | 0.0/1.0 | 1.0/6.0 | 0/1 | 0.010/10.000/50.000 | 10.000/50.000/250.000 |
| final-sustained-rates | 1 | sqlite | 1600 | 60 | 0.0/0.0 | 0.0/0.0 | 0.0/2.0 | 0/0 | 0.010/0.025/5.000 | 1.000/5.000/50.000 |
| final-sustained-rates | 1 | native | 1600 | 60 | 0.0/11.0 | 0.0/14.0 | 1.0/41.0 | 0/14 | 50.000/50.000/250.000 | 50.000/50.000/250.000 |
| final-sustained-rates | 1 | sqlite | 2000 | 60 | 0.0/0.0 | 0.0/0.0 | 0.0/2.0 | 0/0 | 0.010/0.010/2.000 | 1.000/1.000/10.000 |
| final-sustained-rates | 1 | native | 2000 | 60 | 0.0/96.0 | 0.0/94.0 | 3.0/125.0 | 0/103 | 50.000/50.000/250.000 | 50.000/250.000/250.000 |
| final-sustained-rates | 1 | sqlite | 2500 | 60 | 0.0/0.0 | 0.0/0.0 | 0.0/1.0 | 0/0 | 0.010/0.010/2.000 | 0.500/1.000/10.000 |
| final-sustained-rates | 1 | native | 2500 | 60 | 0.0/136.0 | 0.0/133.0 | 2.0/142.0 | 0/139 | 50.000/50.000/250.000 | 50.000/250.000/250.000 |
| final-sustained | 1 | sqlite | 1300 | 60 | 0.0/0.0 | 0.0/0.0 | 9.0/10.0 | 0/0 | 0.010/5.000/50.000 | 1.000/50.000/50.000 |
| final-sustained | 1 | native | 1300 | 60 | 0.0/10.0 | 0.0/6.0 | 5.0/105.0 | 0/6 | 10.000/50.000/250.000 | 50.000/250.000/250.000 |
| final-sustained | 1 | native | 1300 | 300 | 0.0/8.0 | 0.0/8.0 | 101.0/144.0 | 0/12 | 10.000/50.000/250.000 | 50.000/250.000/250.000 |
| final-sustained | 1 | sqlite | 1300 | 300 | 0.0/0.0 | 0.0/0.0 | 17.0/16.0 | 0/0 | 0.010/5.000/10.000 | 1.000/50.000/50.000 |

## Individual slow reads

These are up to two of the slowest retained sampled reads for each capture, path and duration across its trials. Each row identifies a single arrival. Generator lag, harness queue time and service are sequential. Authentication, dispatch, kernel, decoding and reply are nested diagnostics within service. Cache lock and file I/O are nested within kernel time. Overlap is the checkpoint flag measured by that read. Sampling prevents interpreting these rows as a population percentile.

| Capture | Path | s | Trial | Arrival | E2E ms | Gen ms | Queue ms | Service ms | Auth ms | Dispatch ms | Kernel ms | Cache lock ms | I/O ms | Reserve ms | Decode ms | Reply ms | File reads | Checkpoint overlap | Publish overlap |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| capacity-read-only | runtime-concurrent | 10 | 1 | 5824 | 62.730 | 0.000 | 56.227 | 6.502 | 0.004 | 2.991 | 0.010 | 0.000 | 0.000 | — | 0.006 | 3.469 | 0 | False | — |
| capacity-read-only | runtime-concurrent | 10 | 1 | 8768 | 53.125 | 0.972 | 51.194 | 0.959 | 0.004 | 0.849 | 0.073 | 0.000 | 0.013 | — | 0.004 | 0.010 | 1 | False | — |
| capacity-reader-phases | runtime | 10 | 1 | 4288 | 8.939 | 8.672 | 0.131 | 0.136 | 0.002 | 0.067 | 0.006 | 0.000 | 0.000 | — | 0.002 | 0.046 | 0 | False | — |
| capacity-reader-phases | runtime | 10 | 1 | 8128 | 8.427 | 0.012 | 1.294 | 7.122 | 0.002 | 0.010 | 7.081 | 0.000 | 7.065 | — | 0.004 | 0.011 | 1 | True | — |
| capacity-reader-phases | runtime-concurrent | 10 | 1 | 7680 | 10.419 | 9.011 | 1.308 | 0.101 | 0.003 | 0.022 | 0.044 | 0.000 | 0.019 | — | 0.003 | 0.013 | 1 | False | — |
| capacity-reader-phases | runtime-concurrent | 10 | 1 | 10624 | 10.175 | 0.011 | 0.961 | 9.203 | 0.014 | 0.069 | 9.068 | 0.000 | 9.053 | — | 0.004 | 0.032 | 1 | True | — |
| capacity-reader-phases | runtime-checkpoint | 10 | 1 | 8832 | 32.925 | 0.016 | 32.852 | 0.057 | 0.002 | 0.010 | 0.003 | 0.000 | 0.000 | — | 0.001 | 0.035 | 0 | True | — |
| capacity-reader-phases | runtime-checkpoint | 10 | 1 | 6592 | 27.995 | 0.012 | 0.006 | 27.977 | 0.002 | 0.006 | 27.924 | 0.000 | 27.914 | — | 0.004 | 0.032 | 1 | True | — |
| capacity-reader-phases | runtime-overflow | 10 | 1 | 2688 | 119.599 | 0.055 | 119.334 | 0.211 | 0.001 | 0.008 | 0.183 | 0.000 | 0.170 | — | 0.001 | 0.009 | 1 | False | — |
| capacity-reader-phases | runtime-overflow | 10 | 1 | 2624 | 105.303 | 0.009 | 89.792 | 15.502 | 0.001 | 0.014 | 15.470 | 0.000 | 15.460 | — | 0.001 | 0.008 | 1 | False | — |
| final-audited-runtime | runtime-concurrent | 60 | 1 | 27712 | 6.530 | 0.010 | 0.004 | 6.515 | 0.001 | 0.007 | 6.492 | 0.000 | 6.485 | 0.000 | 0.002 | 0.005 | 1 | True | False |
| final-audited-runtime | runtime-concurrent | 60 | 1 | 17280 | 5.068 | 0.010 | 0.006 | 5.051 | 0.004 | 0.007 | 5.021 | 0.000 | 5.011 | 0.000 | 0.002 | 0.008 | 1 | True | False |
| final-audited-sustained | runtime-concurrent | 300 | 1 | 244032 | 48.214 | 3.992 | 39.357 | 4.865 | 0.004 | 3.303 | 0.008 | 0.000 | 0.000 | 0.000 | 0.004 | 1.523 | 0 | True | False |
| final-audited-sustained | runtime-concurrent | 300 | 1 | 64 | 26.727 | 0.008 | 26.302 | 0.416 | 0.001 | 0.005 | 0.376 | 0.000 | 0.366 | 0.000 | 0.001 | 0.027 | 2 | False | False |
| final-best-shard | runtime-concurrent | 60 | 1 | 52480 | 13.547 | 0.545 | 0.283 | 12.719 | 0.027 | 1.937 | 0.008 | 0.001 | 0.000 | 0.000 | 0.003 | 0.037 | 0 | False | False |
| final-best-shard | runtime-concurrent | 60 | 1 | 28864 | 4.546 | 0.010 | 0.010 | 4.527 | 0.002 | 0.012 | 4.485 | 0.000 | 4.470 | 0.000 | 0.002 | 0.011 | 1 | True | False |
| final-best-shard | runtime-concurrent | 600 | 1 | 353024 | 49.408 | 7.825 | 41.049 | 0.534 | 0.001 | 0.021 | 0.011 | 0.000 | 0.004 | 0.000 | 0.002 | 0.492 | 1 | False | False |
| final-best-shard | runtime-concurrent | 600 | 1 | 444672 | 41.576 | 0.007 | 41.533 | 0.035 | 0.001 | 0.006 | 0.010 | 0.000 | 0.003 | 0.000 | 0.002 | 0.009 | 1 | False | False |
| final-exact | runtime | 20 | 1 | 8832 | 4.260 | 0.014 | 0.012 | 4.234 | 0.005 | 0.016 | 4.167 | 0.001 | 4.147 | 0.000 | 0.003 | 0.024 | 1 | False | False |
| final-exact | runtime | 20 | 1 | 16320 | 1.756 | 1.726 | 0.008 | 0.022 | 0.001 | 0.005 | 0.005 | 0.000 | 0.000 | 0.000 | 0.001 | 0.003 | 0 | False | False |
| final-qualification | runtime-concurrent | 20 | 2 | 10048 | 44.388 | 32.895 | 11.079 | 0.414 | 0.001 | 0.205 | 0.004 | 0.000 | 0.000 | 0.000 | 0.002 | 0.195 | 0 | False | False |
| final-qualification | runtime-concurrent | 20 | 1 | 11712 | 40.016 | 0.995 | 38.978 | 0.043 | 0.001 | 0.017 | 0.003 | 0.000 | 0.000 | 0.000 | 0.001 | 0.013 | 0 | False | False |
| final-soak | runtime-concurrent | 600 | 1 | 150528 | 58.497 | 0.739 | 46.267 | 11.491 | 0.001 | 4.360 | 0.010 | 0.000 | 0.000 | 0.000 | 0.005 | 3.880 | 0 | True | False |
| final-soak | runtime-concurrent | 600 | 1 | 156672 | 45.446 | 43.749 | 0.387 | 1.310 | 0.006 | 1.055 | 0.005 | 0.000 | 0.000 | 0.000 | 0.002 | 0.232 | 0 | False | False |
| final-sustained | runtime-concurrent | 60 | 1 | 20672 | 52.799 | 19.163 | 33.599 | 0.037 | 0.001 | 0.016 | 0.004 | 0.000 | 0.000 | 0.000 | 0.002 | 0.008 | 0 | False | False |
| final-sustained | runtime-concurrent | 60 | 1 | 76032 | 31.739 | 27.946 | 3.737 | 0.056 | 0.004 | 0.013 | 0.012 | 0.000 | 0.004 | 0.000 | 0.002 | 0.017 | 1 | False | False |
| final-sustained | runtime-concurrent | 300 | 1 | 158528 | 100.694 | 3.421 | 97.087 | 0.186 | 0.001 | 0.117 | 0.008 | 0.000 | 0.002 | 0.000 | 0.001 | 0.053 | 1 | False | False |
| final-sustained | runtime-concurrent | 300 | 1 | 158464 | 99.687 | 33.331 | 5.948 | 60.408 | 0.001 | 58.720 | 0.010 | 0.000 | 0.000 | 0.000 | 0.004 | 1.661 | 0 | False | False |
| screen-exact | runtime | 20 | 1 | 2560 | 50.649 | 0.007 | 49.661 | 0.981 | 0.005 | 0.435 | 0.014 | 0.000 | 0.000 | — | 0.003 | 0.503 | 0 | True | — |
| screen-exact | runtime | 20 | 1 | 3968 | 35.815 | 2.057 | 28.395 | 5.362 | 0.004 | 2.773 | 0.089 | 0.000 | 0.000 | — | 0.007 | 2.464 | 0 | False | — |

Separate fixtures cover [shared durability and overflow](durability/README.md), [graph and vector storage](../../native/MULTIMODEL_READINESS.md), [voice sessions](../../native/VOICE_PARITY.md).

Regenerate from the repository root with `python3 scripts/report_phase82.py`. The program reads the runtime JSONL captures and writes this report and the adjacent SVG. The original M1 capture files are historical references in the [native benchmark report](../../native/BENCHMARKS.md).
