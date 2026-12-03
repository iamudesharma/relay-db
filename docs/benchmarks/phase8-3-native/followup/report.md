# Phase 8.3 runtime benchmark report

This report uses completed captures. R/W denotes reads/writes. In-window throughput excludes drain. Accepted counts include requests dequeued by a worker that later returned an error. Read and write tail latencies use successful operations during the window and drain. All durations, cache settings, mode assignments, platform information and fingerprints remain in the JSONL captures.

## Capture coverage

| Raw capture | Suite | Binary SHA-256 prefix | Completed / planned | Coverage | Start load (1 min) | Capture notes |
|---|---|---|---|---|---|---|
| [background-screen.jsonl](background-screen.jsonl) | p99-background | f25d88c34d27 | 4 / 4 | Complete | 8.97 | — |
| [candidate-screen.jsonl](candidate-screen.jsonl) | p99-screen | a28000166c14 | 8 / 8 | Complete | 5.33 | — |
| [checkpoint-screen.jsonl](checkpoint-screen.jsonl) | p99-checkpoints | 3146ded0d753 | 6 / 6 | Complete | 6.90 | — |
| [controls.jsonl](controls.jsonl) | p99-controls | dfbfe182ed2c | 3 / 3 | Complete | 4.72 | — |
| [dwell-screen.jsonl](dwell-screen.jsonl) | p99-dwell | 34e1f155596e | 4 / 4 | Complete | 2.99 | — |
| [initial-tuning.jsonl](initial-tuning.jsonl) | p99-tuning | cf822e5aee38 | 8 / 8 | Complete | 9.37 | — |
| [long-repeat.jsonl](long-repeat.jsonl) | p99-long | 34e1f155596e | 1 / 1 | Complete | 5.84 | — |
| [qualification.jsonl](qualification.jsonl) | p99-qualification | dfbfe182ed2c | 1 / 1 | Complete | 12.79 | — |
| [reuse-qualification-1000.jsonl](reuse-qualification-1000.jsonl) | p99-qualification | 7e61d7086a8c | 1 / 1 | Complete | 3.83 | — |
| [reuse-qualification-5000.jsonl](reuse-qualification-5000.jsonl) | p99-qualification | 7e61d7086a8c | 1 / 1 | Complete | 5.98 | — |
| [reuse-screen.jsonl](reuse-screen.jsonl) | p99-reuse | 7e61d7086a8c | 3 / 3 | Complete | 13.90 | — |
| [rotation-screen.jsonl](rotation-screen.jsonl) | p99-rotation | 365004a5e0a6 | 3 / 3 | Complete | 9.33 | — |
| [settled-repeat.jsonl](settled-repeat.jsonl) | p99-long | 7e61d7086a8c | 1 / 1 | Complete | 4.97 | — |
| [steady-repeat.jsonl](steady-repeat.jsonl) | p99-long | 7e61d7086a8c | 1 / 1 | Complete | 14.64 | — |
| [sustained.jsonl](sustained.jsonl) | p99-sustained | dfbfe182ed2c | 2 / 2 | Complete | 4.54 | — |

## Write tail and working-set follow-up

Late writes counts successful responses at or above 50 ms, including drain. At least 99% of successful writes below 50 ms places p99 below 50 ms, even when its histogram bucket extends past the threshold. The sync column counts successful shared commit barriers above 50 ms against all successful shared commit barriers. It excludes segment initialization, manifest, directory and checkpoint syncs. Peak RSS includes setup and drain.

| Case | Mode | Shards | Seconds | Segment/checkpoint MiB | Dwell µs | Dirty pages/shard | Background sync | Rows/s | Unsuccessful R+W | p99 R/W bucket upper ms | Late writes | W below 50 ms % | W queue p99 ms | W service p99 ms | W generator p99 ms | Physical commit syncs >50 ms / all | Peak RSS MiB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| background-screen t1 c1 | native-global | 4 | 60 | 32/16 | 1000 | 1024 | yes | 8,318.9 | 0 | 3.93/46.14 | 95 | 99.391 | 2.36 | 44.04 | 1.51 | 0/10,063 | 48.4 |
| background-screen t1 c2 | native-global | 4 | 60 | 64/32 | 1000 | 1024 | yes | 8,319.5 | 0 | 3.93/39.85 | 52 | 99.667 | 1.51 | 37.75 | 1.51 | 0/10,316 | 46.9 |
| background-screen t1 c3 | native-global | 4 | 60 | 64/48 | 1000 | 1024 | yes | 8,318.9 | 0 | 3.80/37.75 | 30 | 99.808 | 1.18 | 35.65 | 1.64 | 0/10,416 | 46.5 |
| background-screen t1 c4 | native-global | 4 | 60 | 64/64 | 1000 | 2048 | yes | 8,318.4 | 0 | 3.54/35.65 | 38 | 99.756 | 1.18 | 33.55 | 1.51 | 0/10,581 | 59.2 |
| candidate-screen t1 c1 | native-global | 4 | 30 | 16/16 | 100 | 256 | — | 8,317.9 | 0 | 8.39/167.77 | 605 | 92.244 | 113.25 | 109.05 | 2.62 | 0/4,848 | 36.9 |
| candidate-screen t1 c2 | native-global | 4 | 30 | 32/16 | 1000 | 256 | — | 8,317.9 | 0 | 4.19/121.63 | 373 | 95.218 | 75.50 | 92.27 | 1.18 | 0/4,990 | 36.8 |
| candidate-screen t1 c3 | native-global | 4 | 30 | 64/48 | 1000 | 256 | — | 8,316.8 | 0 | 3.80/75.50 | 121 | 98.449 | 16.78 | 37.75 | 1.02 | 0/5,271 | 35.2 |
| candidate-screen t1 c4 | native-global | 8 | 30 | 64/32 | 100 | 256 | — | 8,317.9 | 0 | 6.55/100.66 | 149 | 98.090 | 2.75 | 83.89 | 1.64 | 0/5,454 | 56.0 |
| candidate-screen t1 c5 | native-global | 8 | 30 | 64/32 | 1000 | 256 | — | 8,314.7 | 0 | 6.29/79.69 | 136 | 98.256 | 1.70 | 65.01 | 2.36 | 0/4,875 | 53.8 |
| candidate-screen t1 c6 | native-global | 8 | 30 | 64/48 | 1000 | 256 | — | 8,318.9 | 0 | 5.51/62.91 | 93 | 98.808 | 1.18 | 48.23 | 1.57 | 0/5,414 | 55.2 |
| candidate-screen t1 c7 | native-global | 16 | 30 | 64/32 | 1000 | 256 | — | 8,269.9 | 46 | 6.03/46.14 | 72 | 99.071 | 1.31 | 39.85 | 2.36 | 0/5,500 | 96.3 |
| candidate-screen t1 c8 | native-global | 16 | 30 | 64/48 | 1000 | 256 | — | 8,266.7 | 49 | 8.13/35.65 | 56 | 99.278 | 1.31 | 31.46 | 2.36 | 0/5,598 | 105.0 |
| checkpoint-screen t1 c1 | native-global | 4 | 30 | 64/64 | 1000 | 256 | — | 8,316.8 | 0 | 4.98/58.72 | 88 | 98.872 | 3.67 | 35.65 | 1.64 | 0/5,158 | 35.1 |
| checkpoint-screen t1 c2 | native-global | 4 | 30 | 64/64 | 1000 | 1024 | — | 8,316.8 | 0 | 4.46/52.43 | 82 | 98.949 | 3.15 | 37.75 | 1.44 | 0/5,272 | 40.0 |
| checkpoint-screen t1 c3 | native-global | 4 | 30 | 64/80 | 1000 | 1024 | — | 8,318.9 | 0 | 5.24/65.01 | 96 | 98.769 | 5.51 | 35.65 | 2.10 | 0/5,251 | 40.5 |
| checkpoint-screen t1 c4 | native-global | 4 | 30 | 64/96 | 1000 | 256 | — | 8,212.3 | 3 | 5.51/469.76 | 272 | 96.513 | 369.10 | 117.44 | 2.23 | 1/5,031 | 38.2 |
| checkpoint-screen t1 c5 | native-global | 4 | 30 | 64/96 | 2000 | 1024 | — | 8,200.5 | 99 | 6.55/637.53 | 3,004 | 60.992 | 603.98 | 125.83 | 2.36 | 1/2,770 | 159.8 |
| checkpoint-screen t1 c6 | native-global | 4 | 30 | 64/96 | 2000 | 2048 | — | 8,318.9 | 0 | 4.19/35.65 | 33 | 99.577 | 1.51 | 32.51 | 1.84 | 0/4,777 | 48.4 |
| controls t1 c1 | sqlite-production | 4 | 300 | — | 0 | 1024 | — | 8,320.0 | 0 | 2.10/13.63 | 21 | 99.973 | 0.12 | 13.11 | 0.39 | — | 16.8 |
| controls t1 c2 | sqlite-device | 4 | 300 | — | 0 | 1024 | — | 8,319.0 | 9 | 8.13/109.05 | 9,890 | 87.321 | 56.62 | 83.89 | 1.84 | — | 17.7 |
| controls t1 c3 | native-independent | 4 | 300 | 16/16 | 0 | 1024 | — | 8,278.3 | 385 | 6.55/603.98 | 11,268 | 85.483 | 520.09 | 117.44 | 2.49 | — | 50.0 |
| dwell-screen t1 c1 | native-global | 4 | 90 | 64/48 | 1000 | 1024 | yes | 8,318.9 | 0 | 6.82/121.63 | 783 | 96.654 | 62.91 | 56.62 | 2.88 | 3/14,542 | 42.7 |
| dwell-screen t1 c2 | native-global | 4 | 90 | 64/48 | 2000 | 1024 | yes | 8,318.9 | 0 | 5.24/71.30 | 415 | 98.226 | 18.87 | 50.33 | 2.23 | 0/13,195 | 42.4 |
| dwell-screen t1 c3 | native-global | 4 | 90 | 64/48 | 3500 | 1024 | yes | 8,319.6 | 0 | 7.34/301.99 | 773 | 96.697 | 234.88 | 67.11 | 4.46 | 0/10,904 | 44.6 |
| dwell-screen t1 c4 | native-global | 4 | 90 | 64/48 | 5000 | 1024 | yes | 8,317.9 | 0 | 8.39/56.62 | 344 | 98.530 | 11.53 | 50.33 | 5.24 | 0/8,557 | 44.7 |
| initial-tuning t1 c1 | native-global | 4 | 20 | 16/16 | 1000 | 256 | — | 8,313.6 | 0 | 2.88/100.66 | — | — | 48.23 | 96.47 | — | — | 39.7 |
| initial-tuning t1 c2 | native-global | 4 | 20 | 32/16 | 1000 | 256 | — | 8,313.6 | 0 | 4.98/104.86 | — | — | 52.43 | 96.47 | — | — | 38.8 |
| initial-tuning t1 c3 | native-global | 4 | 20 | 64/32 | 1000 | 256 | — | 8,316.8 | 0 | 3.41/117.44 | — | — | 62.91 | 88.08 | — | — | 36.0 |
| initial-tuning t1 c4 | native-global | 4 | 20 | 64/48 | 1000 | 256 | — | 8,316.8 | 13 | 4.98/113.25 | — | — | 46.14 | 79.69 | — | — | 36.8 |
| initial-tuning t1 c5 | native-global | 8 | 20 | 16/16 | 1000 | 256 | — | 8,310.4 | 0 | 26.21/469.76 | — | — | 352.32 | 268.44 | — | — | 55.1 |
| initial-tuning t1 c6 | native-global | 8 | 20 | 32/16 | 1000 | 256 | — | 8,316.8 | 0 | 5.24/121.63 | — | — | 6.29 | 113.25 | — | — | 51.5 |
| initial-tuning t1 c7 | native-global | 8 | 20 | 64/32 | 1000 | 256 | — | 8,315.2 | 0 | 6.29/79.69 | — | — | 1.84 | 65.01 | — | — | 50.5 |
| initial-tuning t1 c8 | native-global | 8 | 20 | 64/48 | 1000 | 256 | — | 8,316.8 | 0 | 19.92/60.82 | — | — | 4.46 | 54.53 | — | — | 51.5 |
| long-repeat t1 c1 | native-global | 4 | 1200 | 64/48 | 5000 | 1024 | yes | 8,315.8 | 154 | 5.24/109.05 | 7,873 | 97.475 | 50.33 | 58.72 | 2.75 | 3/115,636 | 409.7 |
| qualification t1 c1 | native-global | 4 | 300 | 64/48 | 1000 | 1024 | yes | 8,319.7 | 17 | 3.28/41.94 | 390 | 99.500 | 1.51 | 39.85 | 1.51 | 1/52,081 | 53.5 |
| reuse-qualification-1000 t1 c1 | native-global | 4 | 300 | 64/48 | 1000 | 1024 | yes | 8,319.7 | 0 | 3.15/44.04 | 490 | 99.372 | 1.51 | 41.94 | 1.51 | 0/53,309 | 53.9 |
| reuse-qualification-5000 t1 c1 | native-global | 4 | 300 | 64/48 | 5000 | 1024 | yes | 8,318.7 | 25 | 5.51/121.63 | 1,367 | 98.247 | 65.01 | 52.43 | 2.62 | 0/39,100 | 50.0 |
| reuse-screen t1 c1 | native-global | 4 | 120 | 64/48 | 1000 | 1024 | yes | 8,319.5 | 0 | 3.80/39.85 | 139 | 99.554 | 1.57 | 37.75 | 1.64 | 0/20,594 | 45.6 |
| reuse-screen t1 c2 | native-global | 4 | 120 | 64/48 | 2000 | 1024 | yes | 8,319.5 | 0 | 4.72/192.94 | 515 | 98.349 | 117.44 | 54.53 | 1.38 | 0/19,636 | 43.7 |
| reuse-screen t1 c3 | native-global | 4 | 120 | 64/48 | 3500 | 1024 | yes | 8,319.5 | 0 | 3.41/71.30 | 603 | 98.067 | 16.78 | 52.43 | 1.38 | 1/17,378 | 47.7 |
| rotation-screen t1 c1 | native-global | 4 | 120 | 64/48 | 5000 | 1024 | yes | 8,318.9 | 0 | 6.29/48.23 | 263 | 99.157 | 7.60 | 46.14 | 3.67 | 0/11,597 | 43.9 |
| rotation-screen t1 c2 | native-global | 4 | 120 | 128/48 | 5000 | 1024 | yes | 8,318.7 | 0 | 5.24/83.89 | 644 | 97.936 | 29.36 | 52.43 | 1.77 | 0/11,795 | 92.1 |
| rotation-screen t1 c3 | native-global | 4 | 120 | 128/48 | 5000 | 2048 | yes | 8,309.1 | 39 | 4.98/335.54 | 969 | 96.890 | 285.21 | 71.30 | 2.49 | 1/11,686 | 130.6 |
| settled-repeat t1 c1 | native-global | 4 | 1200 | 64/48 | 1000 | 1024 | yes | 8,289.6 | 1,165 | 4.72/209.72 | 9,327 | 97.000 | 150.99 | 71.30 | 1.51 | 2/197,572 | 66.2 |
| steady-repeat t1 c1 | native-global | 4 | 1200 | 64/48 | 1000 | 1024 | yes | 8,296.9 | 908 | 3.41/218.10 | 6,735 | 97.835 | 159.38 | 62.91 | 1.25 | 5/200,170 | 68.4 |
| sustained t1 c1 | native-global | 4 | 600 | 64/48 | 1000 | 1024 | yes | 8,319.8 | 88 | 3.93/50.33 | 1,506 | 99.035 | 5.51 | 44.04 | 1.90 | 1/102,366 | 66.5 |
| sustained t1 c2 | native-global | 4 | 1200 | 64/48 | 1000 | 1024 | yes | 8,319.9 | 5 | 3.28/54.53 | 3,914 | 98.746 | 7.60 | 48.23 | 1.64 | 2/196,116 | 91.4 |

## Sustained memory and retained WAL

RSS quarter medians and sampled peak use child process samples inside the timed window. Whole-child peak RSS includes setup and result serialization. macOS physical footprint is sampled separately through libc. The allocator column estimates reserved high-water capacity. The peak retained WAL column sums individual durability domain peaks.

| Case | Mode | Seconds | Four RSS quarter medians MiB | Sampled window peak RSS MiB | Whole-child peak RSS MiB | Sampled physical footprint MiB | Peak native reservation MiB | Allocator reservation at drain MiB | Peak retained WAL MiB |
|---|---|---|---|---|---|---|---|---|---|
| controls t1 c3 | native-independent | 300 | 39.8/39.2/39.8/41.6 | 42.2 | 50.0 | — | 44.3 | 2.4 | — |
| long-repeat t1 c1 | native-global | 1200 | 43.0/61.5/191.0/77.5 | 407.3 | 409.7 | — | 47.7 | 3.1 | 319.4 |
| qualification t1 c1 | native-global | 300 | 40.0/41.2/41.9/43.8 | 44.9 | 53.5 | — | 46.2 | 2.4 | 319.6 |
| reuse-qualification-1000 t1 c1 | native-global | 300 | 40.5/43.0/43.1/45.2 | 47.4 | 53.9 | 48.6 | 46.8 | 2.4 | 319.8 |
| reuse-qualification-5000 t1 c1 | native-global | 300 | 39.9/41.5/44.3/39.1 | 48.8 | 50.0 | 49.6 | 47.2 | 2.4 | 319.5 |
| settled-repeat t1 c1 | native-global | 1200 | 42.9/43.2/48.9/51.7 | 66.0 | 66.2 | 58.3 | 47.7 | 3.1 | 319.5 |
| steady-repeat t1 c1 | native-global | 1200 | 42.2/47.1/47.4/48.2 | 68.3 | 68.4 | 56.3 | 47.9 | 3.1 | 319.8 |
| sustained t1 c1 | native-global | 600 | 40.7/41.5/40.4/48.2 | 49.1 | 66.5 | — | 46.6 | 2.6 | 319.8 |
| sustained t1 c2 | native-global | 1200 | 44.0/49.7/63.5/55.7 | 81.2 | 91.4 | — | 48.1 | 3.1 | 319.8 |

<details>
<summary>Per-run outcomes by lane</summary>

Peak RSS and CPU time include setup and cleanup. One-minute load was sampled before starting each child. A † marks load at or above the host's logical CPU count. All completed observations are preserved. Case labels show the capture name, repeat and one-based matrix position. Writers per shard are harness submitters. Queue refusals are failed harness enqueues. Worker error counts include rejections from the embedded API.

| Case | Mode | Shards | Req/s | Seconds | Width/dwell µs | Writers/shard | Checkpoint schedule | Clean/dirty page cap | Offered R/W | Accepted R/W | In-window R/W | Drain R/W | Queue refusals R/W | Expired R/W | Worker errors R/W | W rows/s | p99 R/W ms | Jain fairness R/W | CPU s | Peak RSS MiB | Start load |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| background-screen t1 c1 | native-global | 4 | 1300 | 60 | auto/1000 | 4 | 1 | 1024/1024 | 62,400/15,600 | 62,400/15,600 | 62,400/15,598 | 0/2 | 0/0 | 0/0 | 0/0 | 8,318.9 | 3.93/46.14 | 1.000/1.000 | 25.40 | 48.4 | 8.97 |
| background-screen t1 c2 | native-global | 4 | 1300 | 60 | auto/1000 | 4 | 1 | 1024/1024 | 62,400/15,600 | 62,400/15,600 | 62,400/15,599 | 0/1 | 0/0 | 0/0 | 0/0 | 8,319.5 | 3.93/39.85 | 1.000/1.000 | 26.79 | 46.9 | 6.46 |
| background-screen t1 c3 | native-global | 4 | 1300 | 60 | auto/1000 | 4 | 1 | 1024/1024 | 62,400/15,600 | 62,400/15,600 | 62,400/15,598 | 0/2 | 0/0 | 0/0 | 0/0 | 8,318.9 | 3.80/37.75 | 1.000/1.000 | 24.91 | 46.5 | 5.37 |
| background-screen t1 c4 | native-global | 4 | 1300 | 60 | auto/1000 | 4 | 1 | 1024/2048 | 62,400/15,600 | 62,400/15,600 | 62,400/15,597 | 0/3 | 0/0 | 0/0 | 0/0 | 8,318.4 | 3.54/35.65 | 1.000/1.000 | 25.34 | 59.2 | 5.02 |
| candidate-screen t1 c1 | native-global | 4 | 1300 | 30 | auto/100 | 4 | 1 | 1024/256 | 31,200/7,800 | 31,200/7,800 | 31,200/7,798 | 0/2 | 0/0 | 0/0 | 0/0 | 8,317.9 | 8.39/167.77 | 1.000/1.000 | 13.55 | 36.9 | 5.33 |
| candidate-screen t1 c2 | native-global | 4 | 1300 | 30 | auto/1000 | 4 | 1 | 1024/256 | 31,200/7,800 | 31,200/7,800 | 31,200/7,798 | 0/2 | 0/0 | 0/0 | 0/0 | 8,317.9 | 4.19/121.63 | 1.000/1.000 | 14.17 | 36.8 | 9.73 |
| candidate-screen t1 c3 | native-global | 4 | 1300 | 30 | auto/1000 | 4 | 1 | 1024/256 | 31,200/7,800 | 31,200/7,800 | 31,200/7,797 | 0/3 | 0/0 | 0/0 | 0/0 | 8,316.8 | 3.80/75.50 | 1.000/1.000 | 14.33 | 35.2 | 7.85 |
| candidate-screen t1 c4 | native-global | 8 | 1300 | 30 | auto/100 | 4 | 1 | 1024/256 | 31,200/7,800 | 31,200/7,800 | 31,200/7,798 | 0/2 | 0/0 | 0/0 | 0/0 | 8,317.9 | 6.55/100.66 | 1.000/1.000 | 12.97 | 56.0 | 6.06 |
| candidate-screen t1 c5 | native-global | 8 | 1300 | 30 | auto/1000 | 4 | 1 | 1024/256 | 31,200/7,800 | 31,200/7,800 | 31,200/7,795 | 0/5 | 0/0 | 0/0 | 0/0 | 8,314.7 | 6.29/79.69 | 1.000/1.000 | 12.22 | 53.8 | 4.03 |
| candidate-screen t1 c6 | native-global | 8 | 1300 | 30 | auto/1000 | 4 | 1 | 1024/256 | 31,200/7,800 | 31,200/7,800 | 31,200/7,799 | 0/1 | 0/0 | 0/0 | 0/0 | 8,318.9 | 5.51/62.91 | 1.000/1.000 | 11.50 | 55.2 | 3.95 |
| candidate-screen t1 c7 | native-global | 16 | 1300 | 30 | auto/1000 | 4 | 1 | 1024/256 | 31,200/7,800 | 31,200/7,800 | 31,200/7,753 | 0/1 | 0/0 | 0/0 | 0/46 | 8,269.9 | 6.03/46.14 | 1.000/1.000 | 14.31 | 96.3 | 3.47 |
| candidate-screen t1 c8 | native-global | 16 | 1300 | 30 | auto/1000 | 4 | 1 | 1024/256 | 31,200/7,800 | 31,200/7,800 | 31,200/7,750 | 0/1 | 0/0 | 0/0 | 0/49 | 8,266.7 | 8.13/35.65 | 1.000/1.000 | 10.64 | 105.0 | 4.18 |
| checkpoint-screen t1 c1 | native-global | 4 | 1300 | 30 | auto/1000 | 4 | 1 | 1024/256 | 31,200/7,800 | 31,200/7,800 | 31,200/7,797 | 0/3 | 0/0 | 0/0 | 0/0 | 8,316.8 | 4.98/58.72 | 1.000/1.000 | 12.34 | 35.1 | 6.90 |
| checkpoint-screen t1 c2 | native-global | 4 | 1300 | 30 | auto/1000 | 4 | 1 | 1024/1024 | 31,200/7,800 | 31,200/7,800 | 31,200/7,797 | 0/3 | 0/0 | 0/0 | 0/0 | 8,316.8 | 4.46/52.43 | 1.000/1.000 | 11.37 | 40.0 | 7.18 |
| checkpoint-screen t1 c3 | native-global | 4 | 1300 | 30 | auto/1000 | 4 | 1 | 1024/1024 | 31,200/7,800 | 31,200/7,800 | 31,200/7,799 | 0/1 | 0/0 | 0/0 | 0/0 | 8,318.9 | 5.24/65.01 | 1.000/1.000 | 12.02 | 40.5 | 6.01 |
| checkpoint-screen t1 c4 | native-global | 4 | 1300 | 30 | auto/1000 | 4 | 1 | 1024/256 | 31,200/7,800 | 31,197/7,800 | 31,195/7,699 | 2/101 | 0/0 | 3/0 | 0/0 | 8,212.3 | 5.51/469.76 | 1.000/1.000 | 11.10 | 38.2 | 5.50 |
| checkpoint-screen t1 c5 | native-global | 4 | 1300 | 30 | auto/2000 | 4 | 1 | 1024/1024 | 31,200/7,800 | 31,200/7,701 | 31,200/7,688 | 0/13 | 0/99 | 0/0 | 0/0 | 8,200.5 | 6.55/637.53 | 1.000/1.000 | 10.14 | 159.8 | 7.41 |
| checkpoint-screen t1 c6 | native-global | 4 | 1300 | 30 | auto/2000 | 4 | 1 | 1024/2048 | 31,200/7,800 | 31,200/7,800 | 31,200/7,799 | 0/1 | 0/0 | 0/0 | 0/0 | 8,318.9 | 4.19/35.65 | 1.000/1.000 | 11.71 | 48.4 | 6.68 |
| controls t1 c1 | sqlite-production | 4 | 1300 | 300 | auto/0 | 4 | 1 | 1024/1024 | 312,000/78,000 | 312,000/78,000 | 312,000/78,000 | 0/0 | 0/0 | 0/0 | 0/0 | 8,320.0 | 2.10/13.63 | 1.000/1.000 | 142.43 | 16.8 | 4.72 |
| controls t1 c2 | sqlite-device | 4 | 1300 | 300 | auto/0 | 4 | 1 | 1024/1024 | 312,000/78,000 | 311,991/78,000 | 311,991/77,991 | 0/9 | 9/0 | 0/0 | 0/0 | 8,319.0 | 8.13/109.05 | 1.000/1.000 | 154.70 | 17.7 | 3.23 |
| controls t1 c3 | native-independent | 4 | 1300 | 300 | auto/0 | 4 | 1 | 1024/1024 | 312,000/78,000 | 311,998/77,617 | 311,998/77,609 | 0/8 | 2/383 | 0/0 | 0/0 | 8,278.3 | 6.55/603.98 | 1.000/1.000 | 133.92 | 50.0 | 3.58 |
| dwell-screen t1 c1 | native-global | 4 | 1300 | 90 | auto/1000 | 4 | 1 | 1024/1024 | 93,600/23,400 | 93,600/23,400 | 93,600/23,397 | 0/3 | 0/0 | 0/0 | 0/0 | 8,318.9 | 6.82/121.63 | 1.000/1.000 | 33.40 | 42.7 | 2.99 |
| dwell-screen t1 c2 | native-global | 4 | 1300 | 90 | auto/2000 | 4 | 1 | 1024/1024 | 93,600/23,400 | 93,600/23,400 | 93,600/23,397 | 0/3 | 0/0 | 0/0 | 0/0 | 8,318.9 | 5.24/71.30 | 1.000/1.000 | 32.94 | 42.4 | 6.78 |
| dwell-screen t1 c3 | native-global | 4 | 1300 | 90 | auto/3500 | 4 | 1 | 1024/1024 | 93,600/23,400 | 93,600/23,400 | 93,600/23,399 | 0/1 | 0/0 | 0/0 | 0/0 | 8,319.6 | 7.34/301.99 | 1.000/1.000 | 31.34 | 44.6 | 7.86 |
| dwell-screen t1 c4 | native-global | 4 | 1300 | 90 | auto/5000 | 4 | 1 | 1024/1024 | 93,600/23,400 | 93,600/23,400 | 93,600/23,394 | 0/6 | 0/0 | 0/0 | 0/0 | 8,317.9 | 8.39/56.62 | 1.000/1.000 | 38.66 | 44.7 | 10.71 † |
| initial-tuning t1 c1 | native-global | 4 | 1300 | 20 | auto/1000 | 4 | 1 | 1024/256 | 20,800/5,200 | 20,800/5,200 | 20,800/5,196 | 0/4 | 0/0 | 0/0 | 0/0 | 8,313.6 | 2.88/100.66 | 1.000/1.000 | 6.96 | 39.7 | 9.37 |
| initial-tuning t1 c2 | native-global | 4 | 1300 | 20 | auto/1000 | 4 | 1 | 1024/256 | 20,800/5,200 | 20,800/5,200 | 20,800/5,196 | 0/4 | 0/0 | 0/0 | 0/0 | 8,313.6 | 4.98/104.86 | 1.000/1.000 | 7.20 | 38.8 | 8.87 |
| initial-tuning t1 c3 | native-global | 4 | 1300 | 20 | auto/1000 | 4 | 1 | 1024/256 | 20,800/5,200 | 20,800/5,200 | 20,800/5,198 | 0/2 | 0/0 | 0/0 | 0/0 | 8,316.8 | 3.41/117.44 | 1.000/1.000 | 6.71 | 36.0 | 6.79 |
| initial-tuning t1 c4 | native-global | 4 | 1300 | 20 | auto/1000 | 4 | 1 | 1024/256 | 20,800/5,200 | 20,787/5,200 | 20,787/5,198 | 0/2 | 13/0 | 0/0 | 0/0 | 8,316.8 | 4.98/113.25 | 1.000/1.000 | 7.32 | 36.8 | 6.67 |
| initial-tuning t1 c5 | native-global | 8 | 1300 | 20 | auto/1000 | 4 | 1 | 1024/256 | 20,800/5,200 | 20,800/5,200 | 20,800/5,194 | 0/6 | 0/0 | 0/0 | 0/0 | 8,310.4 | 26.21/469.76 | 1.000/1.000 | 6.86 | 55.1 | 5.74 |
| initial-tuning t1 c6 | native-global | 8 | 1300 | 20 | auto/1000 | 4 | 1 | 1024/256 | 20,800/5,200 | 20,800/5,200 | 20,800/5,198 | 0/2 | 0/0 | 0/0 | 0/0 | 8,316.8 | 5.24/121.63 | 1.000/1.000 | 7.71 | 51.5 | 6.61 |
| initial-tuning t1 c7 | native-global | 8 | 1300 | 20 | auto/1000 | 4 | 1 | 1024/256 | 20,800/5,200 | 20,800/5,200 | 20,800/5,197 | 0/3 | 0/0 | 0/0 | 0/0 | 8,315.2 | 6.29/79.69 | 1.000/1.000 | 7.63 | 50.5 | 6.55 |
| initial-tuning t1 c8 | native-global | 8 | 1300 | 20 | auto/1000 | 4 | 1 | 1024/256 | 20,800/5,200 | 20,800/5,200 | 20,800/5,198 | 0/2 | 0/0 | 0/0 | 0/0 | 8,316.8 | 19.92/60.82 | 1.000/1.000 | 7.34 | 51.5 | 6.48 |
| long-repeat t1 c1 | native-global | 4 | 1300 | 1200 | auto/5000 | 4 | 1 | 1024/1024 | 1,248,000/312,000 | 1,248,000/311,846 | 1,248,000/311,842 | 0/4 | 0/154 | 0/0 | 0/0 | 8,315.8 | 5.24/109.05 | 1.000/1.000 | 510.85 | 409.7 | 5.84 |
| qualification t1 c1 | native-global | 4 | 1300 | 300 | auto/1000 | 4 | 1 | 1024/1024 | 312,000/78,000 | 311,983/78,000 | 311,983/77,997 | 0/3 | 17/0 | 0/0 | 0/0 | 8,319.7 | 3.28/41.94 | 1.000/1.000 | 144.22 | 53.5 | 12.79 † |
| reuse-qualification-1000 t1 c1 | native-global | 4 | 1300 | 300 | auto/1000 | 4 | 1 | 1024/1024 | 312,000/78,000 | 312,000/78,000 | 311,999/77,997 | 1/3 | 0/0 | 0/0 | 0/0 | 8,319.7 | 3.15/44.04 | 1.000/1.000 | 129.34 | 53.9 | 3.83 |
| reuse-qualification-5000 t1 c1 | native-global | 4 | 1300 | 300 | auto/5000 | 4 | 1 | 1024/1024 | 312,000/78,000 | 311,983/77,992 | 311,983/77,988 | 0/4 | 17/8 | 0/0 | 0/0 | 8,318.7 | 5.51/121.63 | 1.000/1.000 | 137.11 | 50.0 | 5.98 |
| reuse-screen t1 c1 | native-global | 4 | 1300 | 120 | auto/1000 | 4 | 1 | 1024/1024 | 124,800/31,200 | 124,800/31,200 | 124,800/31,198 | 0/2 | 0/0 | 0/0 | 0/0 | 8,319.5 | 3.80/39.85 | 1.000/1.000 | 63.53 | 45.6 | 13.90 † |
| reuse-screen t1 c2 | native-global | 4 | 1300 | 120 | auto/2000 | 4 | 1 | 1024/1024 | 124,800/31,200 | 124,800/31,200 | 124,800/31,198 | 0/2 | 0/0 | 0/0 | 0/0 | 8,319.5 | 4.72/192.94 | 1.000/1.000 | 61.33 | 43.7 | 5.19 |
| reuse-screen t1 c3 | native-global | 4 | 1300 | 120 | auto/3500 | 4 | 1 | 1024/1024 | 124,800/31,200 | 124,800/31,200 | 124,800/31,198 | 0/2 | 0/0 | 0/0 | 0/0 | 8,319.5 | 3.41/71.30 | 1.000/1.000 | 59.99 | 47.7 | 3.58 |
| rotation-screen t1 c1 | native-global | 4 | 1300 | 120 | auto/5000 | 4 | 1 | 1024/1024 | 124,800/31,200 | 124,800/31,200 | 124,800/31,196 | 0/4 | 0/0 | 0/0 | 0/0 | 8,318.9 | 6.29/48.23 | 1.000/1.000 | 55.57 | 43.9 | 9.33 |
| rotation-screen t1 c2 | native-global | 4 | 1300 | 120 | auto/5000 | 4 | 1 | 1024/1024 | 124,800/31,200 | 124,800/31,200 | 124,800/31,195 | 0/5 | 0/0 | 0/0 | 0/0 | 8,318.7 | 5.24/83.89 | 1.000/1.000 | 40.75 | 92.1 | 8.57 |
| rotation-screen t1 c3 | native-global | 4 | 1300 | 120 | auto/5000 | 4 | 1 | 1024/2048 | 124,800/31,200 | 124,800/31,161 | 124,800/31,159 | 0/2 | 0/39 | 0/0 | 0/0 | 8,309.1 | 4.98/335.54 | 1.000/1.000 | 46.49 | 130.6 | 9.13 |
| settled-repeat t1 c1 | native-global | 4 | 1300 | 1200 | auto/1000 | 4 | 1 | 1024/1024 | 1,248,000/312,000 | 1,247,971/310,864 | 1,247,971/310,861 | 0/3 | 29/1,136 | 0/0 | 0/0 | 8,289.6 | 4.72/209.72 | 1.000/1.000 | 431.21 | 66.2 | 4.97 |
| steady-repeat t1 c1 | native-global | 4 | 1300 | 1200 | auto/1000 | 4 | 1 | 1024/1024 | 1,248,000/312,000 | 1,247,953/311,139 | 1,247,952/311,135 | 1/4 | 47/861 | 0/0 | 0/0 | 8,296.9 | 3.41/218.10 | 1.000/1.000 | 414.40 | 68.4 | 14.64 † |
| sustained t1 c1 | native-global | 4 | 1300 | 600 | auto/1000 | 4 | 1 | 1024/1024 | 624,000/156,000 | 623,914/155,998 | 623,914/155,996 | 0/2 | 86/2 | 0/0 | 0/0 | 8,319.8 | 3.93/50.33 | 1.000/1.000 | 295.18 | 66.5 | 4.54 |
| sustained t1 c2 | native-global | 4 | 1300 | 1200 | auto/1000 | 4 | 1 | 1024/1024 | 1,248,000/312,000 | 1,247,995/312,000 | 1,247,995/311,998 | 0/2 | 5/0 | 0/0 | 0/0 | 8,319.9 | 3.28/54.53 | 1.000/1.000 | 669.23 | 91.4 | 4.09 |

</details>

<details>
<summary>Physical synchronization</summary>

Physical native calls are data files, WAL or shared segment files, manifests and directories. Shared shard-local WAL VFS syncs represent virtual submissions and can share one physical barrier. The native and SQLite call columns are disjoint. SQLite xSync measurements include any catalog work in the process. FULL, NORMAL and DATAONLY are VFS flags. The SQL synchronous PRAGMA is a separate setting.

| Case | Mode | Native txn | Commit barriers | Txn/barrier | Shards/shared barrier | Physical data/WAL/manifest/dir | Virtual shard WAL calls | Physical native total | Native physical calls/txn | SQLite xSync | SQLite FULL/NORMAL/DATAONLY | SQLite sync ms | SQLite errors |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| background-screen t1 c1 | native-global | 15,600 | 10,063 | 1.55 | 1.41 | 224/10,114/51/142 | 14,227 | 10,531 | 0.675 | 0 | 0/0/0 | 0.00 | 0 |
| background-screen t1 c2 | native-global | 15,600 | 10,316 | 1.51 | 1.40 | 110/10,341/25/70 | 14,409 | 10,546 | 0.676 | 0 | 0/0/0 | 0.00 | 0 |
| background-screen t1 c3 | native-global | 15,600 | 10,416 | 1.50 | 1.39 | 72/10,441/25/66 | 14,439 | 10,604 | 0.680 | 0 | 0/0/0 | 0.00 | 0 |
| background-screen t1 c4 | native-global | 15,600 | 10,581 | 1.47 | 1.37 | 52/10,606/25/61 | 14,496 | 10,744 | 0.689 | 0 | 0/0/0 | 0.00 | 0 |
| candidate-screen t1 c1 | native-global | 7,800 | 4,848 | 1.61 | 1.37 | 106/4,898/83/166 | 6,703 | 5,253 | 0.673 | 0 | 0/0/0 | 0.00 | 0 |
| candidate-screen t1 c2 | native-global | 7,800 | 4,990 | 1.56 | 1.39 | 106/5,015/47/94 | 6,995 | 5,262 | 0.675 | 0 | 0/0/0 | 0.00 | 0 |
| candidate-screen t1 c3 | native-global | 7,800 | 5,271 | 1.48 | 1.37 | 34/5,283/21/42 | 7,229 | 5,380 | 0.690 | 0 | 0/0/0 | 0.00 | 0 |
| candidate-screen t1 c4 | native-global | 7,800 | 5,454 | 1.43 | 1.38 | 48/5,465/16/32 | 7,556 | 5,561 | 0.713 | 0 | 0/0/0 | 0.00 | 0 |
| candidate-screen t1 c5 | native-global | 7,800 | 4,875 | 1.60 | 1.53 | 48/4,886/16/32 | 7,507 | 4,982 | 0.639 | 0 | 0/0/0 | 0.00 | 0 |
| candidate-screen t1 c6 | native-global | 7,800 | 5,414 | 1.44 | 1.40 | 32/5,425/15/30 | 7,601 | 5,502 | 0.705 | 0 | 0/0/0 | 0.00 | 0 |
| candidate-screen t1 c7 | native-global | 7,754 | 5,500 | 1.41 | 1.40 | 54/5,511/12/24 | 7,713 | 5,601 | 0.722 | 0 | 0/0/0 | 0.00 | 0 |
| candidate-screen t1 c8 | native-global | 7,751 | 5,598 | 1.38 | 1.37 | 34/5,609/12/24 | 7,712 | 5,679 | 0.733 | 0 | 0/0/0 | 0.00 | 0 |
| checkpoint-screen t1 c1 | native-global | 7,800 | 5,158 | 1.51 | 1.40 | 24/5,170/18/36 | 7,211 | 5,248 | 0.673 | 0 | 0/0/0 | 0.00 | 0 |
| checkpoint-screen t1 c2 | native-global | 7,800 | 5,272 | 1.48 | 1.37 | 24/5,284/18/36 | 7,245 | 5,362 | 0.687 | 0 | 0/0/0 | 0.00 | 0 |
| checkpoint-screen t1 c3 | native-global | 7,800 | 5,251 | 1.49 | 1.37 | 18/5,263/16/32 | 7,223 | 5,329 | 0.683 | 0 | 0/0/0 | 0.00 | 0 |
| checkpoint-screen t1 c4 | native-global | 7,800 | 5,031 | 1.55 | 1.40 | 16/5,043/16/32 | 7,068 | 5,107 | 0.655 | 0 | 0/0/0 | 0.00 | 0 |
| checkpoint-screen t1 c5 | native-global | 7,701 | 2,770 | 2.78 | 1.86 | 16/2,782/16/32 | 5,158 | 2,846 | 0.370 | 0 | 0/0/0 | 0.00 | 0 |
| checkpoint-screen t1 c6 | native-global | 7,800 | 4,777 | 1.63 | 1.51 | 16/4,789/16/32 | 7,229 | 4,853 | 0.622 | 0 | 0/0/0 | 0.00 | 0 |
| controls t1 c1 | sqlite-production | — | — | — | — | — | — | — | — | 83,253 | 0/83,253/0 | 20,330.00 | 0 |
| controls t1 c2 | sqlite-device | — | — | — | — | — | — | — | — | 61,582 | 61,582/0/0 | 866,333.14 | 0 |
| controls t1 c3 | native-independent | 77,617 | 56,149 | 1.38 | — | 1,216/56,757/0/0 | — | 57,973 | 0.747 | 0 | 0/0/0 | 0.00 | 0 |
| dwell-screen t1 c1 | native-global | 23,400 | 14,542 | 1.61 | 1.42 | 112/14,581/39/105 | 20,651 | 14,837 | 0.634 | 0 | 0/0/0 | 0.00 | 0 |
| dwell-screen t1 c2 | native-global | 23,400 | 13,195 | 1.77 | 1.56 | 112/13,234/39/105 | 20,630 | 13,490 | 0.576 | 0 | 0/0/0 | 0.00 | 0 |
| dwell-screen t1 c3 | native-global | 23,400 | 10,904 | 2.15 | 1.85 | 112/10,943/39/106 | 20,216 | 11,200 | 0.479 | 0 | 0/0/0 | 0.00 | 0 |
| dwell-screen t1 c4 | native-global | 23,400 | 8,557 | 2.73 | 2.30 | 112/8,596/39/106 | 19,719 | 8,853 | 0.378 | 0 | 0/0/0 | 0.00 | 0 |
| initial-tuning t1 c1 | native-global | 5,200 | 3,191 | 1.63 | 1.42 | 74/3,226/55/110 | 4,560 | 3,465 | 0.666 | 0 | 0/0/0 | 0.00 | 0 |
| initial-tuning t1 c2 | native-global | 5,200 | 3,344 | 1.56 | 1.38 | 74/3,361/32/64 | 4,668 | 3,531 | 0.679 | 0 | 0/0/0 | 0.00 | 0 |
| initial-tuning t1 c3 | native-global | 5,200 | 3,470 | 1.50 | 1.37 | 34/3,478/15/30 | 4,757 | 3,557 | 0.684 | 0 | 0/0/0 | 0.00 | 0 |
| initial-tuning t1 c4 | native-global | 5,200 | 3,543 | 1.47 | 1.35 | 22/3,551/13/26 | 4,781 | 3,612 | 0.695 | 0 | 0/0/0 | 0.00 | 0 |
| initial-tuning t1 c5 | native-global | 5,200 | 2,022 | 2.57 | 2.04 | 60/2,052/41/82 | 4,159 | 2,235 | 0.430 | 0 | 0/0/0 | 0.00 | 0 |
| initial-tuning t1 c6 | native-global | 5,200 | 3,318 | 1.57 | 1.50 | 60/3,333/23/46 | 5,009 | 3,462 | 0.666 | 0 | 0/0/0 | 0.00 | 0 |
| initial-tuning t1 c7 | native-global | 5,200 | 3,403 | 1.53 | 1.47 | 28/3,410/8/16 | 5,012 | 3,462 | 0.666 | 0 | 0/0/0 | 0.00 | 0 |
| initial-tuning t1 c8 | native-global | 5,200 | 3,494 | 1.49 | 1.44 | 16/3,501/8/16 | 5,050 | 3,541 | 0.681 | 0 | 0/0/0 | 0.00 | 0 |
| long-repeat t1 c1 | native-global | 311,846 | 115,636 | 2.70 | 2.28 | 1,592/116,176/540/1,464 | 263,663 | 119,772 | 0.384 | 0 | 0/0/0 | 0.00 | 0 |
| qualification t1 c1 | native-global | 78,000 | 52,081 | 1.50 | 1.39 | 388/52,213/132/360 | 72,192 | 53,093 | 0.681 | 0 | 0/0/0 | 0.00 | 0 |
| reuse-qualification-1000 t1 c1 | native-global | 78,000 | 53,309 | 1.46 | 1.36 | 388/53,441/132/358 | 72,286 | 54,319 | 0.696 | 0 | 0/0/0 | 0.00 | 0 |
| reuse-qualification-5000 t1 c1 | native-global | 77,992 | 39,100 | 1.99 | 1.81 | 388/39,232/132/359 | 70,650 | 40,111 | 0.514 | 0 | 0/0/0 | 0.00 | 0 |
| reuse-screen t1 c1 | native-global | 31,200 | 20,594 | 1.52 | 1.39 | 150/20,646/52/139 | 28,571 | 20,987 | 0.673 | 0 | 0/0/0 | 0.00 | 0 |
| reuse-screen t1 c2 | native-global | 31,200 | 19,636 | 1.59 | 1.45 | 150/19,688/52/139 | 28,558 | 20,029 | 0.642 | 0 | 0/0/0 | 0.00 | 0 |
| reuse-screen t1 c3 | native-global | 31,200 | 17,378 | 1.80 | 1.63 | 150/17,430/52/138 | 28,326 | 17,770 | 0.570 | 0 | 0/0/0 | 0.00 | 0 |
| rotation-screen t1 c1 | native-global | 31,200 | 11,597 | 2.69 | 2.29 | 150/11,649/52/140 | 26,547 | 11,991 | 0.384 | 0 | 0/0/0 | 0.00 | 0 |
| rotation-screen t1 c2 | native-global | 31,200 | 11,795 | 2.65 | 2.25 | 150/11,821/26/71 | 26,583 | 12,068 | 0.387 | 0 | 0/0/0 | 0.00 | 0 |
| rotation-screen t1 c3 | native-global | 31,161 | 11,686 | 2.67 | 2.27 | 150/11,712/26/70 | 26,566 | 11,958 | 0.384 | 0 | 0/0/0 | 0.00 | 0 |
| settled-repeat t1 c1 | native-global | 310,864 | 197,572 | 1.57 | 1.39 | 1,586/198,110/537/1,463 | 275,489 | 201,696 | 0.649 | 0 | 0/0/0 | 0.00 | 0 |
| steady-repeat t1 c1 | native-global | 311,139 | 200,170 | 1.55 | 1.39 | 1,588/200,709/539/1,463 | 278,681 | 204,299 | 0.657 | 0 | 0/0/0 | 0.00 | 0 |
| sustained t1 c1 | native-global | 155,998 | 102,366 | 1.52 | 1.40 | 784/102,632/266/722 | 143,266 | 104,404 | 0.669 | 0 | 0/0/0 | 0.00 | 0 |
| sustained t1 c2 | native-global | 312,000 | 196,116 | 1.59 | 1.43 | 1,594/196,655/539/1,473 | 280,801 | 200,261 | 0.642 | 0 | 0/0/0 | 0.00 | 0 |

</details>

<details>
<summary>Native append and write amplification</summary>

The numerator measures data-file write bytes and WAL record append bytes over the window and drain. Shared envelope sizes are included in physical record appends. Separate segment initialization and manifest writes fall outside this byte estimate. The denominator is the harness logical payload of completed writes. Document counters report persisted value bytes by record role on the available builds. A zero secondary-index counter in the basic fixture reflects its collection definitions. WAL byte categories describe the physical page format. WAL checksum bytes are already included in the frame metadata column.

| Case | Mode | Harness payload MiB | Data file MiB | WAL append MiB | Write amplification | Leaf/internal/overflow image MiB | Frame metadata MiB | Checksum MiB | Shared envelopes MiB | Data reads/writes/resizes | WAL append calls | WAL append ms | Document record MiB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| background-screen t1 c1 | native-global | 198.5 | 1,108.1 | 1,639.3 | 13.84 | 1,140.1/482.4/0.0 | 16.5 | 1.6 | 0.4 | 223,449/220,980/0 | 10,063 | 1,834.72 | event_outbox=186.2 / idempotency=1.3 / primary=221.8 / revision=0.5 / secondary_index=0.0 |
| background-screen t1 c2 | native-global | 198.5 | 1,184.6 | 1,639.3 | 14.23 | 1,140.1/482.4/0.0 | 16.5 | 1.6 | 0.4 | 220,124/244,055/0 | 10,316 | 1,949.61 | event_outbox=186.2 / idempotency=1.3 / primary=221.8 / revision=0.5 / secondary_index=0.0 |
| background-screen t1 c3 | native-global | 198.5 | 1,218.5 | 1,639.3 | 14.40 | 1,140.1/482.4/0.0 | 16.5 | 1.6 | 0.4 | 219,323/255,004/0 | 10,416 | 1,690.08 | event_outbox=186.2 / idempotency=1.3 / primary=221.8 / revision=0.5 / secondary_index=0.0 |
| background-screen t1 c4 | native-global | 198.5 | 1,089.7 | 1,639.3 | 13.75 | 1,140.1/482.4/0.0 | 16.5 | 1.6 | 0.4 | 204,505/214,439/0 | 10,581 | 1,817.34 | event_outbox=186.2 / idempotency=1.3 / primary=221.8 / revision=0.5 / secondary_index=0.0 |
| candidate-screen t1 c1 | native-global | 99.2 | 634.1 | 792.3 | 14.37 | 560.8/223.4/0.0 | 7.9 | 0.8 | 0.2 | 103,643/120,911/0 | 4,848 | 836.68 | event_outbox=91.5 / idempotency=0.7 / primary=110.9 / revision=0.2 / secondary_index=0.0 |
| candidate-screen t1 c2 | native-global | 99.2 | 633.0 | 792.3 | 14.36 | 560.8/223.4/0.0 | 7.9 | 0.8 | 0.2 | 103,638/120,992/0 | 4,990 | 841.08 | event_outbox=91.5 / idempotency=0.7 / primary=110.9 / revision=0.2 / secondary_index=0.0 |
| candidate-screen t1 c3 | native-global | 99.2 | 639.9 | 792.3 | 14.43 | 560.8/223.4/0.0 | 7.9 | 0.8 | 0.2 | 103,114/124,134/0 | 5,271 | 822.03 | event_outbox=91.5 / idempotency=0.7 / primary=110.9 / revision=0.2 / secondary_index=0.0 |
| candidate-screen t1 c4 | native-global | 99.2 | 548.9 | 741.5 | 13.00 | 542.7/191.2/0.0 | 7.4 | 0.7 | 0.2 | 84,750/87,024/0 | 5,454 | 771.63 | event_outbox=88.5 / idempotency=0.7 / primary=110.9 / revision=0.2 / secondary_index=0.0 |
| candidate-screen t1 c5 | native-global | 99.2 | 550.7 | 741.5 | 13.02 | 542.7/191.2/0.0 | 7.4 | 0.7 | 0.2 | 84,704/87,089/0 | 4,875 | 749.96 | event_outbox=88.5 / idempotency=0.7 / primary=110.9 / revision=0.2 / secondary_index=0.0 |
| candidate-screen t1 c6 | native-global | 99.2 | 547.8 | 741.5 | 12.99 | 542.7/191.2/0.0 | 7.4 | 0.7 | 0.2 | 84,724/86,759/0 | 5,414 | 688.53 | event_outbox=88.5 / idempotency=0.7 / primary=110.9 / revision=0.2 / secondary_index=0.0 |
| candidate-screen t1 c7 | native-global | 98.7 | 505.7 | 716.7 | 12.39 | 538.9/170.5/0.0 | 7.1 | 0.7 | 0.2 | 77,261/70,964/0 | 5,500 | 727.15 | event_outbox=86.6 / idempotency=0.7 / primary=110.3 / revision=0.2 / secondary_index=0.0 |
| candidate-screen t1 c8 | native-global | 98.6 | 505.1 | 716.5 | 12.39 | 538.7/170.4/0.0 | 7.1 | 0.7 | 0.2 | 77,215/70,903/0 | 5,598 | 814.29 | event_outbox=86.6 / idempotency=0.7 / primary=110.3 / revision=0.2 / secondary_index=0.0 |
| checkpoint-screen t1 c1 | native-global | 99.2 | 640.9 | 792.3 | 14.44 | 560.8/223.4/0.0 | 7.9 | 0.8 | 0.2 | 103,034/124,655/0 | 5,158 | 845.98 | event_outbox=91.5 / idempotency=0.7 / primary=110.9 / revision=0.2 / secondary_index=0.0 |
| checkpoint-screen t1 c2 | native-global | 99.2 | 577.7 | 792.3 | 13.80 | 560.8/223.4/0.0 | 7.9 | 0.8 | 0.2 | 98,219/107,171/0 | 5,272 | 801.53 | event_outbox=91.5 / idempotency=0.7 / primary=110.9 / revision=0.2 / secondary_index=0.0 |
| checkpoint-screen t1 c3 | native-global | 99.2 | 583.3 | 792.3 | 13.86 | 560.8/223.4/0.0 | 7.9 | 0.8 | 0.2 | 98,273/108,904/0 | 5,251 | 872.03 | event_outbox=91.5 / idempotency=0.7 / primary=110.9 / revision=0.2 / secondary_index=0.0 |
| checkpoint-screen t1 c4 | native-global | 99.2 | 637.4 | 792.3 | 14.41 | 560.8/223.4/0.0 | 7.9 | 0.8 | 0.2 | 103,001/123,696/0 | 5,031 | 1,026.99 | event_outbox=91.5 / idempotency=0.7 / primary=110.9 / revision=0.2 / secondary_index=0.0 |
| checkpoint-screen t1 c5 | native-global | 98.0 | 546.2 | 781.4 | 13.55 | 553.4/220.0/0.0 | 7.8 | 0.8 | 0.1 | 95,020/97,577/0 | 2,770 | 2,847.21 | event_outbox=90.3 / idempotency=0.6 / primary=109.5 / revision=0.2 / secondary_index=0.0 |
| checkpoint-screen t1 c6 | native-global | 99.2 | 519.0 | 792.3 | 13.21 | 560.8/223.4/0.0 | 7.9 | 0.8 | 0.2 | 92,672/90,284/0 | 4,777 | 761.94 | event_outbox=91.5 / idempotency=0.7 / primary=110.9 / revision=0.2 / secondary_index=0.0 |
| controls t1 c3 | native-independent | 987.5 | 5,669.0 | 8,459.2 | 14.31 | 5,745.1/2,628.9/0.0 | 85.2 | 8.5 | — | 1,210,699/1,302,987/0 | 56,149 | 204,195.22 | event_outbox=939.3 / idempotency=6.6 / primary=1,103.6 / revision=2.3 / secondary_index=0.0 |
| dwell-screen t1 c1 | native-global | 297.7 | 1,864.2 | 2,488.9 | 14.62 | 1,719.0/744.3/0.0 | 25.0 | 2.5 | 0.6 | 339,973/409,884/0 | 14,542 | 1,927.06 | event_outbox=280.9 / idempotency=2.0 / primary=332.7 / revision=0.7 / secondary_index=0.0 |
| dwell-screen t1 c2 | native-global | 297.7 | 1,866.3 | 2,488.9 | 14.63 | 1,719.0/744.3/0.0 | 25.0 | 2.5 | 0.6 | 340,213/410,564/0 | 13,195 | 1,818.34 | event_outbox=280.9 / idempotency=2.0 / primary=332.7 / revision=0.7 / secondary_index=0.0 |
| dwell-screen t1 c3 | native-global | 297.7 | 1,863.0 | 2,488.9 | 14.62 | 1,719.0/744.3/0.0 | 25.0 | 2.5 | 0.5 | 339,359/409,105/0 | 10,904 | 2,185.35 | event_outbox=280.9 / idempotency=2.0 / primary=332.7 / revision=0.7 / secondary_index=0.0 |
| dwell-screen t1 c4 | native-global | 297.7 | 1,863.2 | 2,488.9 | 14.62 | 1,719.0/744.3/0.0 | 25.0 | 2.5 | 0.5 | 340,486/409,506/0 | 8,557 | 2,192.04 | event_outbox=280.9 / idempotency=2.0 / primary=332.7 / revision=0.7 / secondary_index=0.0 |
| initial-tuning t1 c1 | native-global | 66.2 | 452.0 | 559.4 | 15.29 | 415.2/138.6/0.0 | 5.5 | 0.6 | 0.1 | 63,856/69,697/0 | 3,191 | 352.49 | event_outbox=60.0 / idempotency=0.4 / primary=73.9 / revision=0.2 / secondary_index=0.0 |
| initial-tuning t1 c2 | native-global | 66.2 | 451.2 | 559.4 | 15.28 | 415.2/138.6/0.0 | 5.5 | 0.6 | 0.1 | 63,900/69,846/0 | 3,344 | 377.68 | event_outbox=60.0 / idempotency=0.4 / primary=73.9 / revision=0.2 / secondary_index=0.0 |
| initial-tuning t1 c3 | native-global | 66.2 | 451.0 | 559.4 | 15.27 | 415.2/138.6/0.0 | 5.5 | 0.6 | 0.1 | 63,940/70,054/0 | 3,470 | 343.01 | event_outbox=60.0 / idempotency=0.4 / primary=73.9 / revision=0.2 / secondary_index=0.0 |
| initial-tuning t1 c4 | native-global | 66.2 | 450.2 | 559.4 | 15.26 | 415.2/138.6/0.0 | 5.5 | 0.6 | 0.1 | 63,890/70,273/0 | 3,543 | 357.04 | event_outbox=60.0 / idempotency=0.4 / primary=73.9 / revision=0.2 / secondary_index=0.0 |
| initial-tuning t1 c5 | native-global | 66.2 | 364.6 | 477.5 | 12.73 | 355.9/116.7/0.0 | 4.7 | 0.5 | 0.1 | 50,464/52,384/0 | 2,022 | 1,087.21 | event_outbox=57.9 / idempotency=0.4 / primary=73.9 / revision=0.2 / secondary_index=0.0 |
| initial-tuning t1 c6 | native-global | 66.2 | 358.2 | 477.5 | 12.63 | 355.9/116.7/0.0 | 4.7 | 0.5 | 0.1 | 50,798/51,638/0 | 3,318 | 450.74 | event_outbox=57.9 / idempotency=0.4 / primary=73.9 / revision=0.2 / secondary_index=0.0 |
| initial-tuning t1 c7 | native-global | 66.2 | 356.5 | 477.5 | 12.61 | 355.9/116.7/0.0 | 4.7 | 0.5 | 0.1 | 50,802/51,512/0 | 3,403 | 546.92 | event_outbox=57.9 / idempotency=0.4 / primary=73.9 / revision=0.2 / secondary_index=0.0 |
| initial-tuning t1 c8 | native-global | 66.2 | 354.9 | 477.5 | 12.58 | 355.9/116.7/0.0 | 4.7 | 0.5 | 0.1 | 50,833/51,453/0 | 3,494 | 510.82 | event_outbox=57.9 / idempotency=0.4 / primary=73.9 / revision=0.2 / secondary_index=0.0 |
| long-repeat t1 c1 | native-global | 3,967.7 | 26,241.0 | 34,475.1 | 15.30 | 23,138.2/10,982.5/0.0 | 347.3 | 34.5 | 7.0 | 4,813,398/6,341,226/0 | 115,636 | 23,339.60 | event_outbox=3,790.2 / idempotency=26.6 / primary=4,434.0 / revision=9.2 / secondary_index=0.0 |
| qualification t1 c1 | native-global | 992.4 | 6,478.9 | 8,457.7 | 15.05 | 5,773.4/2,597.1/0.0 | 85.2 | 8.5 | 1.9 | 1,186,915/1,530,169/0 | 52,081 | 9,915.29 | event_outbox=944.0 / idempotency=6.6 / primary=1,109.1 / revision=2.3 / secondary_index=0.0 |
| reuse-qualification-1000 t1 c1 | native-global | 992.4 | 6,471.2 | 8,457.6 | 15.04 | 5,773.4/2,597.0/0.0 | 85.2 | 8.5 | 1.9 | 1,186,386/1,528,152/0 | 53,309 | 7,630.42 | event_outbox=944.0 / idempotency=6.6 / primary=1,109.1 / revision=2.3 / secondary_index=0.0 |
| reuse-qualification-5000 t1 c1 | native-global | 992.3 | 6,451.0 | 8,456.7 | 15.02 | 5,772.8/2,596.8/0.0 | 85.2 | 8.5 | 1.9 | 1,186,239/1,522,446/0 | 39,100 | 7,522.76 | event_outbox=943.9 / idempotency=6.6 / primary=1,108.9 / revision=2.3 / secondary_index=0.0 |
| reuse-screen t1 c1 | native-global | 397.0 | 2,527.1 | 3,339.0 | 14.78 | 2,298.3/1,006.3/0.0 | 33.6 | 3.3 | 0.8 | 461,480/571,038/0 | 20,594 | 3,770.06 | event_outbox=375.6 / idempotency=2.6 / primary=443.6 / revision=0.9 / secondary_index=0.0 |
| reuse-screen t1 c2 | native-global | 397.0 | 2,531.2 | 3,342.4 | 14.80 | 2,301.8/1,006.2/0.0 | 33.6 | 3.3 | 0.8 | 461,642/572,185/0 | 19,636 | 3,363.88 | event_outbox=375.6 / idempotency=2.6 / primary=443.6 / revision=0.9 / secondary_index=0.0 |
| reuse-screen t1 c3 | native-global | 397.0 | 2,520.7 | 3,339.0 | 14.76 | 2,298.3/1,006.3/0.0 | 33.6 | 3.3 | 0.8 | 461,270/568,892/0 | 17,378 | 3,187.91 | event_outbox=375.6 / idempotency=2.6 / primary=443.6 / revision=0.9 / secondary_index=0.0 |
| rotation-screen t1 c1 | native-global | 397.0 | 2,512.1 | 3,338.9 | 14.74 | 2,298.3/1,006.3/0.0 | 33.6 | 3.3 | 0.7 | 461,567/566,221/0 | 11,597 | 2,926.01 | event_outbox=375.6 / idempotency=2.6 / primary=443.6 / revision=0.9 / secondary_index=0.0 |
| rotation-screen t1 c2 | native-global | 397.0 | 2,515.5 | 3,338.9 | 14.75 | 2,298.3/1,006.3/0.0 | 33.6 | 3.3 | 0.7 | 461,373/567,372/0 | 11,795 | 1,549.73 | event_outbox=375.6 / idempotency=2.6 / primary=443.6 / revision=0.9 / secondary_index=0.0 |
| rotation-screen t1 c3 | native-global | 396.5 | 2,168.1 | 3,334.6 | 13.88 | 2,295.4/1,005.0/0.0 | 33.6 | 3.3 | 0.7 | 433,218/453,143/0 | 11,686 | 2,153.65 | event_outbox=375.2 / idempotency=2.6 / primary=443.1 / revision=0.9 / secondary_index=0.0 |
| settled-repeat t1 c1 | native-global | 3,955.2 | 26,270.6 | 34,364.6 | 15.33 | 23,065.3/10,945.7/0.0 | 346.2 | 34.4 | 7.4 | 4,798,147/6,350,813/0 | 197,572 | 23,894.02 | event_outbox=3,778.3 / idempotency=26.5 / primary=4,420.0 / revision=9.2 / secondary_index=0.0 |
| steady-repeat t1 c1 | native-global | 3,958.7 | 26,350.7 | 34,435.8 | 15.36 | 23,085.7/10,995.7/0.0 | 346.9 | 34.5 | 7.4 | 4,802,783/6,370,379/0 | 200,170 | 21,949.44 | event_outbox=3,781.6 / idempotency=26.5 / primary=4,423.9 / revision=9.2 / secondary_index=0.0 |
| sustained t1 c1 | native-global | 1,984.8 | 13,085.7 | 17,040.9 | 15.18 | 11,565.5/5,299.8/0.0 | 171.7 | 17.1 | 3.8 | 2,397,018/3,137,186/0 | 102,366 | 20,046.97 | event_outbox=1,892.9 / idempotency=13.2 / primary=2,218.1 / revision=4.6 / secondary_index=0.0 |
| sustained t1 c2 | native-global | 3,969.7 | 26,416.2 | 34,493.0 | 15.34 | 23,149.5/10,988.4/0.0 | 347.5 | 34.5 | 7.5 | 4,815,995/6,388,593/0 | 196,116 | 40,638.28 | event_outbox=3,792.1 / idempotency=26.6 / primary=4,436.2 / revision=9.2 / secondary_index=0.0 |

</details>

<details>
<summary>Shared grouping and dwell</summary>

A domain can coalesce independent per-shard submissions into one physical WAL sync. Group widths count successful barriers. Measured dwell bucket upper bounds in µs are 0, 25, 50, 100, 250, 500, 1,000 and 2,000, then overflow. Dwell and queue metrics record attempts, including rejected groups. Time summed across domains and submissions can exceed wall time.

| Case | Mode | Req/s | Configured dwell µs | Barriers | Observed width:barriers | Mean dwell µs | Dwell buckets | Queue ms | Framing ms | Sync ms | Rejected | Failed |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| background-screen t1 c1 | native-global | 1300 | 1000 | 10,063 | 1:6139/2:3686/3:236/4:2 | 298.7 | 0/7181/23/32/82/147/507/2077/14 | 39,179.63 | 1,218.77 | 49,676.68 | 0 | 0 |
| background-screen t1 c2 | native-global | 1300 | 1000 | 10,316 | 1:6458/2:3629/3:223/4:6 | 323.2 | 0/7110/21/34/84/160/589/2300/18 | 35,312.64 | 1,306.55 | 49,142.94 | 0 | 0 |
| background-screen t1 c3 | native-global | 1300 | 1000 | 10,416 | 1:6583/2:3646/3:184/4:3 | 303.3 | 0/7393/30/28/70/159/484/2238/14 | 36,773.24 | 1,192.66 | 50,265.18 | 0 | 0 |
| background-screen t1 c4 | native-global | 1300 | 1000 | 10,581 | 1:6820/2:3609/3:150/4:2 | 316.5 | 0/7359/31/33/83/172/592/2286/25 | 35,282.25 | 1,275.18 | 49,803.49 | 0 | 0 |
| candidate-screen t1 c1 | native-global | 1300 | 100 | 4,848 | 1:3228/2:1438/3:182 | 20.4 | 0/4106/15/136/563/20/8/0/0 | 23,637.77 | 635.78 | 25,648.50 | 0 | 0 |
| candidate-screen t1 c2 | native-global | 1300 | 1000 | 4,990 | 1:3151/2:1726/3:113 | 275.7 | 0/3683/7/15/32/56/218/970/9 | 19,853.91 | 661.66 | 24,895.62 | 0 | 0 |
| candidate-screen t1 c3 | native-global | 1300 | 1000 | 5,271 | 1:3419/2:1764/3:87/4:1 | 323.0 | 0/3662/6/13/28/88/258/1208/8 | 17,676.63 | 709.44 | 24,785.25 | 0 | 0 |
| candidate-screen t1 c4 | native-global | 1300 | 100 | 5,454 | 1:3635/2:1601/3:190/4:17/5:9/6:2 | 17.9 | 0/4815/13/95/496/15/16/3/1 | 22,356.21 | 661.21 | 27,308.42 | 0 | 0 |
| candidate-screen t1 c5 | native-global | 1300 | 1000 | 4,875 | 1:2694/2:1815/3:313/4:47/5:4/6:2 | 189.5 | 0/3957/10/19/23/74/160/627/5 | 24,072.95 | 644.16 | 26,422.91 | 0 | 0 |
| candidate-screen t1 c6 | native-global | 1300 | 1000 | 5,414 | 1:3445/2:1803/3:144/4:12/5:6/6:4 | 204.7 | 0/4282/13/13/42/102/208/747/7 | 21,186.22 | 536.05 | 26,583.80 | 0 | 0 |
| candidate-screen t1 c7 | native-global | 1300 | 1000 | 5,500 | 1:3562/2:1737/3:164/4:29/5:6/6:2 | 163.2 | 0/4596/7/11/49/102/186/577/7 | 22,436.94 | 505.99 | 26,913.24 | 35 | 0 |
| candidate-screen t1 c8 | native-global | 1300 | 1000 | 5,598 | 1:3724/2:1711/3:123/4:24/5:13/6:2/7:1 | 160.7 | 0/4680/7/8/37/104/193/566/10 | 21,650.76 | 470.64 | 26,901.54 | 7 | 0 |
| checkpoint-screen t1 c1 | native-global | 1300 | 1000 | 5,158 | 1:3235/2:1808/3:112/4:3 | 338.3 | 0/3496/9/15/49/77/302/1196/14 | 17,612.58 | 583.52 | 24,690.07 | 0 | 0 |
| checkpoint-screen t1 c2 | native-global | 1300 | 1000 | 5,272 | 1:3418/2:1751/3:99/4:4 | 334.0 | 0/3596/10/17/33/86/266/1259/5 | 17,979.19 | 515.54 | 25,007.32 | 0 | 0 |
| checkpoint-screen t1 c3 | native-global | 1300 | 1000 | 5,251 | 1:3371/2:1798/3:81/4:1 | 330.3 | 0/3601/14/15/29/97/301/1182/12 | 17,623.23 | 579.69 | 24,862.81 | 0 | 0 |
| checkpoint-screen t1 c4 | native-global | 1300 | 1000 | 5,031 | 1:3146/2:1745/3:136/4:4 | 302.7 | 0/3573/9/13/40/96/255/1031/14 | 21,251.05 | 515.58 | 25,960.50 | 0 | 0 |
| checkpoint-screen t1 c5 | native-global | 1300 | 2000 | 2,770 | 1:1155/2:924/3:617/4:74 | 413.3 | 0/2103/14/8/19/43/91/124/368 | 34,529.87 | 560.66 | 24,064.00 | 0 | 0 |
| checkpoint-screen t1 c6 | native-global | 1300 | 2000 | 4,777 | 1:2515/2:2084/3:174/4:4 | 842.1 | 0/2652/15/19/50/84/165/435/1357 | 18,924.86 | 550.85 | 22,569.69 | 0 | 0 |
| dwell-screen t1 c1 | native-global | 1300 | 1000 | 14,542 | 1:8925/2:5135/3:472/4:10 | 333.0 | 0/10125/10/16/58/226/445/3625/37 | 60,846.66 | 1,472.46 | 75,730.71 | 0 | 0 |
| dwell-screen t1 c2 | native-global | 1300 | 2000 | 13,195 | 1:6727/2:5536/3:897/4:35 | 765.1 | 0/8358/14/25/66/83/184/643/3822 | 63,827.41 | 1,507.82 | 70,263.52 | 0 | 0 |
| dwell-screen t1 c3 | native-global | 1300 | 3500 | 10,904 | 1:3958/2:4763/3:2000/4:183 | 1,870.9 | 0/4296/51/58/159/284/619/695/4742 | 76,767.54 | 1,858.31 | 58,453.26 | 0 | 0 |
| dwell-screen t1 c4 | native-global | 1300 | 5000 | 8,557 | 1:1503/2:3501/3:2998/4:555 | 3,588.5 | 0/972/8/30/77/166/559/965/5780 | 86,084.91 | 2,038.65 | 46,543.47 | 0 | 0 |
| initial-tuning t1 c1 | native-global | 1300 | 1000 | 3,191 | 1:1978/2:1096/3:115/4:2 | 271.8 | 0/2379/3/6/19/52/67/661/4 | 15,637.84 | 208.68 | 16,985.51 | 0 | 0 |
| initial-tuning t1 c2 | native-global | 1300 | 1000 | 3,344 | 1:2136/2:1129/3:79 | 306.7 | 0/2391/3/8/23/45/96/774/4 | 14,026.97 | 288.60 | 16,936.05 | 0 | 0 |
| initial-tuning t1 c3 | native-global | 1300 | 1000 | 3,470 | 1:2265/2:1140/3:65 | 303.1 | 0/2483/4/7/15/62/106/791/2 | 13,312.43 | 272.67 | 17,307.43 | 0 | 0 |
| initial-tuning t1 c4 | native-global | 1300 | 1000 | 3,543 | 1:2368/2:1123/3:52 | 333.2 | 0/2429/3/5/17/75/131/880/3 | 12,337.76 | 316.30 | 17,051.85 | 0 | 0 |
| initial-tuning t1 c5 | native-global | 1300 | 1000 | 2,022 | 1:821/2:698/3:266/4:139/5:41/6:46/7:11 | 117.4 | 0/1801/6/2/10/12/36/152/3 | 34,701.85 | 253.48 | 16,342.61 | 0 | 0 |
| initial-tuning t1 c6 | native-global | 1300 | 1000 | 3,318 | 1:1904/2:1218/3:156/4:32/5:6/6:1/7:1 | 190.9 | 0/2677/6/10/22/62/121/415/5 | 16,289.88 | 352.14 | 17,508.46 | 0 | 0 |
| initial-tuning t1 c7 | native-global | 1300 | 1000 | 3,403 | 1:2056/2:1146/3:164/4:28/5:8/6:1 | 189.6 | 0/2752/8/10/19/67/102/443/2 | 15,877.51 | 300.56 | 17,870.77 | 0 | 0 |
| initial-tuning t1 c8 | native-global | 1300 | 1000 | 3,494 | 1:2121/2:1235/3:109/4:24/5:2/6:3 | 184.2 | 0/2880/1/7/20/52/94/432/8 | 15,042.67 | 295.35 | 17,885.10 | 0 | 0 |
| long-repeat t1 c1 | native-global | 1300 | 5000 | 115,636 | 1:20651/2:47833/3:41262/4:5890 | 3,545.6 | 0/12654/155/342/1065/2398/7106/13864/78052 | 1,142,390.04 | 23,423.59 | 632,202.49 | 0 | 0 |
| qualification t1 c1 | native-global | 1300 | 1000 | 52,081 | 1:32872/2:18311/3:894/4:4 | 303.9 | 0/36921/94/178/327/742/3079/10624/116 | 173,844.14 | 7,100.80 | 245,930.23 | 0 | 0 |
| reuse-qualification-1000 t1 c1 | native-global | 1300 | 1000 | 53,309 | 1:35049/2:17544/3:715/4:1 | 224.7 | 0/38617/308/515/1351/2424/3375/6659/60 | 184,108.59 | 5,481.73 | 258,753.27 | 0 | 0 |
| reuse-qualification-5000 t1 c1 | native-global | 1300 | 5000 | 39,100 | 1:8164/2:30322/3:614 | 1,637.7 | 0/7336/276/480/1335/2834/5845/8273/12721 | 164,137.69 | 6,375.59 | 197,625.14 | 0 | 0 |
| reuse-screen t1 c1 | native-global | 1300 | 1000 | 20,594 | 1:12935/2:7342/3:316/4:1 | 209.7 | 0/15239/107/195/463/828/1511/2221/30 | 72,497.83 | 2,940.00 | 101,372.70 | 0 | 0 |
| reuse-screen t1 c2 | native-global | 1300 | 2000 | 19,636 | 1:11024/2:8302/3:310 | 449.5 | 0/12119/112/210/520/1004/1953/2058/1660 | 70,411.01 | 2,789.28 | 97,085.04 | 0 | 0 |
| reuse-screen t1 c3 | native-global | 1300 | 3500 | 17,378 | 1:6724/2:10360/3:294 | 1,050.8 | 0/6448/81/198/528/1041/2344/3024/3714 | 72,177.60 | 2,746.16 | 87,785.98 | 0 | 0 |
| rotation-screen t1 c1 | native-global | 1300 | 5000 | 11,597 | 1:2003/2:4809/3:4214/4:571 | 3,569.1 | 0/1234/14/32/95/186/659/1314/8063 | 114,277.39 | 2,830.43 | 61,748.02 | 0 | 0 |
| rotation-screen t1 c2 | native-global | 1300 | 5000 | 11,795 | 1:2143/2:5063/3:4042/4:547 | 3,610.5 | 0/1239/14/34/93/240/746/1382/8047 | 112,122.48 | 1,654.94 | 64,484.22 | 0 | 0 |
| rotation-screen t1 c3 | native-global | 1300 | 5000 | 11,686 | 1:2048/2:4950/3:4134/4:554 | 3,599.3 | 0/1194/10/39/138/255/695/1390/7965 | 114,006.32 | 2,153.28 | 63,828.50 | 0 | 0 |
| settled-repeat t1 c1 | native-global | 1300 | 1000 | 197,572 | 1:123605/2:70018/3:3948/4:1 | 229.8 | 0/141074/1031/1874/5552/9784/13428/24593/236 | 802,094.84 | 17,279.79 | 1,038,410.39 | 0 | 0 |
| steady-repeat t1 c1 | native-global | 1300 | 1000 | 200,170 | 1:125174/2:71481/3:3515 | 241.9 | 0/142171/1075/1932/5611/9690/13898/25604/189 | 799,151.80 | 16,885.53 | 1,039,371.97 | 0 | 0 |
| sustained t1 c1 | native-global | 1300 | 1000 | 102,366 | 1:63641/2:36578/3:2119/4:28 | 299.2 | 0/73351/161/290/667/1368/5649/20636/244 | 362,189.09 | 13,874.91 | 493,423.16 | 0 | 0 |
| sustained t1 c2 | native-global | 1300 | 1000 | 196,116 | 1:116715/2:74161/3:5196/4:44 | 262.9 | 0/147270/232/397/984/2096/8163/36738/236 | 799,079.88 | 27,585.47 | 1,000,155.23 | 0 | 0 |

</details>

<details>
<summary>Checkpoint work and segment retention</summary>

The sync totals describe individual data, metadata and WAL reset stages. Idle writeback emits unsynchronized data writes and leaves WAL retention intact. For grouped and global durability, local WAL bytes can be covered by a shard checkpoint while physical segments remain retained until peer frontiers advance. The shared retained column is the maximum sampled aggregate over the process phase observations.

| Case | Mode | Schedule | Completed | Failed | Forced | WAL pressure refusals | Idle pages | Pressure pages | Final dirty pages | Pinned IDs | Freelist pages | Checkpoint mean ms | Cumulative deferral ms | Allocator lock ms | Sync ms data/meta/reset | Covered local WAL MiB | Local WAL at drain/after checkpoint MiB | Sampled peak shared retained MiB | Rotated/reclaimed segments |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| background-screen t1 c1 | native-global | 1 | 112 | 0 | 0 | 0 | 225,120 | 0 | 58,215 | 0 | 112 | 68.18 | 8.10 | 0.04 | 5,451.49/931.70/0.11 | 1,619.1 | 19.8/0.0 | 95.0 | 51/49 |
| background-screen t1 c2 | native-global | 1 | 55 | 0 | 0 | 0 | 274,368 | 0 | 28,712 | 0 | 55 | 69.04 | 0.00 | 0.02 | 2,799.67/460.40/0.06 | 1,587.3 | 51.7/0.0 | 188.9 | 25/23 |
| background-screen t1 c3 | native-global | 1 | 36 | 0 | 0 | 0 | 293,024 | 0 | 18,801 | 0 | 36 | 78.06 | 10.00 | 0.02 | 2,001.98/293.05/0.07 | 1,557.5 | 81.5/0.0 | 252.7 | 25/22 |
| background-screen t1 c4 | native-global | 1 | 26 | 0 | 0 | 0 | 252,032 | 0 | 26,841 | 0 | 26 | 78.67 | 0.00 | 0.01 | 1,570.12/208.73/0.02 | 1,498.1 | 140.8/0.0 | 328.1 | 25/21 |
| candidate-screen t1 c1 | native-global | 1 | 53 | 0 | 0 | 0 | 154,496 | 192 | 7,472 | 0 | 53 | 108.93 | 0.00 | 0.02 | 4,045.01/459.40/1,102.02 | 765.7 | 26.4/0.0 | 72.8 | 50/48 |
| candidate-screen t1 c2 | native-global | 1 | 53 | 0 | 0 | 0 | 154,464 | 0 | 7,428 | 0 | 53 | 91.38 | 7.12 | 0.02 | 3,335.11/441.29/912.65 | 765.8 | 26.3/0.0 | 88.8 | 25/24 |
| candidate-screen t1 c3 | native-global | 1 | 17 | 0 | 0 | 0 | 161,408 | 0 | 2,366 | 0 | 17 | 106.63 | 0.00 | 0.01 | 1,312.46/126.74/321.30 | 733.7 | 58.4/0.0 | 200.3 | 12/11 |
| candidate-screen t1 c4 | native-global | 1 | 24 | 0 | 0 | 0 | 137,248 | 0 | 3,192 | 0 | 24 | 143.10 | 0.00 | 0.02 | 2,746.77/240.29/372.53 | 674.3 | 67.0/0.0 | 289.8 | 11/9 |
| candidate-screen t1 c5 | native-global | 1 | 24 | 0 | 0 | 0 | 137,760 | 0 | 3,139 | 0 | 24 | 123.68 | 0.00 | 0.01 | 2,285.37/237.29/348.37 | 674.4 | 66.9/0.0 | 290.1 | 11/9 |
| candidate-screen t1 c6 | native-global | 1 | 16 | 0 | 0 | 0 | 138,080 | 0 | 2,101 | 0 | 16 | 137.92 | 0.00 | 0.01 | 1,794.63/144.49/239.68 | 673.8 | 67.5/0.0 | 359.3 | 11/9 |
| candidate-screen t1 c7 | native-global | 1 | 27 | 0 | 17 | 46 | 126,400 | 0 | 2,966 | 0 | 27 | 118.25 | 0.00 | 0.01 | 2,664.55/311.73/169.21 | 463.2 | 253.3/0.0 | 512.0 | 11/7 |
| candidate-screen t1 c8 | native-global | 1 | 17 | 0 | 17 | 49 | 127,360 | 0 | 1,887 | 0 | 17 | 197.96 | 0.00 | 0.00 | 3,011.20/287.08/40.81 | 466.5 | 249.8/0.0 | 512.0 | 11/8 |
| checkpoint-screen t1 c1 | native-global | 1 | 12 | 0 | 0 | 0 | 162,336 | 0 | 1,691 | 0 | 12 | 114.48 | 0.00 | 0.01 | 1,030.10/98.86/221.95 | 695.1 | 97.0/0.0 | 248.3 | 12/9 |
| checkpoint-screen t1 c2 | native-global | 1 | 12 | 0 | 0 | 0 | 141,568 | 0 | 6,276 | 0 | 12 | 116.82 | 0.00 | 0.02 | 1,051.87/87.70/213.16 | 695.2 | 96.9/0.0 | 248.3 | 12/9 |
| checkpoint-screen t1 c3 | native-global | 1 | 9 | 0 | 0 | 0 | 144,512 | 0 | 4,786 | 0 | 9 | 109.57 | 0.00 | 0.00 | 663.74/82.34/166.15 | 642.8 | 149.3/0.0 | 264.4 | 12/9 |
| checkpoint-screen t1 c4 | native-global | 1 | 8 | 0 | 0 | 0 | 161,248 | 800 | 1,114 | 0 | 8 | 76.47 | 0.00 | 0.00 | 374.53/69.79/149.67 | 695.1 | 97.0/0.0 | 380.2 | 12/9 |
| checkpoint-screen t1 c5 | native-global | 1 | 8 | 0 | 0 | 0 | 130,080 | 3,648 | 6,071 | 0 | 8 | 147.63 | 0.00 | 0.00 | 549.84/72.32/283.86 | 695.6 | 85.6/0.0 | 380.3 | 12/9 |
| checkpoint-screen t1 c6 | native-global | 1 | 8 | 0 | 0 | 0 | 124,544 | 0 | 8,306 | 0 | 8 | 69.23 | 0.00 | 0.00 | 288.30/55.72/146.76 | 695.1 | 97.0/0.0 | 380.3 | 12/9 |
| controls t1 c3 | native-independent | 1 | 608 | 0 | 0 | 0 | 1,113,696 | 0 | 335,733 | 0 | 608 | 91.15 | 311.37 | 0.25 | 28,614.72/6,254.19/15,300.33 | 8,430.2 | 29.0/0.0 | — | —/— |
| dwell-screen t1 c1 | native-global | 1 | 56 | 0 | 0 | 0 | 447,328 | 0 | 29,730 | 0 | 56 | 72.44 | 0.00 | 0.02 | 2,649.83/480.62/0.05 | 2,417.8 | 70.6/0.0 | 253.6 | 39/37 |
| dwell-screen t1 c2 | native-global | 1 | 56 | 0 | 0 | 0 | 447,744 | 0 | 29,856 | 0 | 56 | 66.14 | 0.00 | 0.01 | 2,264.98/530.36/0.10 | 2,417.9 | 70.4/0.0 | 253.1 | 39/37 |
| dwell-screen t1 c3 | native-global | 1 | 56 | 0 | 0 | 0 | 446,592 | 96 | 30,081 | 0 | 56 | 52.54 | 0.00 | 0.01 | 1,870.76/442.95/0.07 | 2,418.2 | 70.1/0.0 | 253.9 | 39/37 |
| dwell-screen t1 c4 | native-global | 1 | 56 | 0 | 0 | 0 | 446,592 | 0 | 30,207 | 0 | 56 | 58.10 | 25.23 | 0.02 | 2,296.64/407.03/0.14 | 2,418.6 | 69.8/0.0 | 254.3 | 39/37 |
| initial-tuning t1 c1 | native-global | 1 | 37 | 0 | 0 | 0 | 108,416 | 1,430 | 5,760 | 0 | 37 | 92.59 | 0.00 | 0.01 | 2,366.20/316.94/714.68 | 533.4 | 25.9/0.0 | 73.2 | 35/32 |
| initial-tuning t1 c2 | native-global | 1 | 37 | 0 | 0 | 0 | 108,960 | 755 | 5,686 | 0 | 37 | 93.43 | 0.00 | 0.01 | 2,513.94/320.00/569.78 | 533.4 | 25.9/0.0 | 88.7 | 17/16 |
| initial-tuning t1 c3 | native-global | 1 | 17 | 0 | 0 | 0 | 112,320 | 464 | 2,616 | 0 | 17 | 118.54 | 0.00 | 0.00 | 1,526.90/149.48/320.42 | 489.6 | 69.7/0.0 | 142.0 | 8/7 |
| initial-tuning t1 c4 | native-global | 1 | 11 | 0 | 0 | 0 | 113,056 | 583 | 1,582 | 0 | 11 | 140.27 | 0.00 | 0.01 | 1,252.44/90.99/182.65 | 476.1 | 83.2/0.0 | 187.4 | 8/6 |
| initial-tuning t1 c5 | native-global | 1 | 30 | 0 | 0 | 0 | 88,064 | 672 | 4,513 | 0 | 30 | 196.67 | 0.00 | 0.01 | 3,937.85/383.26/1,155.83 | 419.8 | 57.5/0.0 | 122.7 | 30/23 |
| initial-tuning t1 c6 | native-global | 1 | 30 | 0 | 0 | 0 | 87,616 | 0 | 3,984 | 0 | 30 | 143.52 | 0.00 | 0.02 | 3,480.12/261.08/468.02 | 419.3 | 58.0/0.0 | 141.2 | 15/11 |
| initial-tuning t1 c7 | native-global | 1 | 14 | 0 | 0 | 0 | 89,408 | 0 | 1,825 | 0 | 14 | 151.45 | 10.62 | 0.01 | 1,737.61/159.66/194.06 | 387.8 | 89.5/0.0 | 292.6 | 7/3 |
| initial-tuning t1 c8 | native-global | 1 | 8 | 0 | 0 | 0 | 89,760 | 0 | 1,062 | 0 | 8 | 89.54 | 0.00 | 0.00 | 530.35/72.61/108.92 | 336.9 | 140.5/0.0 | 359.4 | 7/4 |
| long-repeat t1 c1 | native-global | 1 | 796 | 0 | 0 | 0 | 6,279,616 | 2,560 | 433,128 | 0 | 796 | 55.73 | 82.60 | 0.25 | 28,497.48/6,117.39/1.74 | 34,384.7 | 83.4/0.0 | 299.5 | 540/537 |
| qualification t1 c1 | native-global | 1 | 194 | 0 | 0 | 0 | 1,556,000 | 0 | 102,014 | 0 | 194 | 52.31 | 10.49 | 0.07 | 6,566.58/1,587.75/0.16 | 8,378.2 | 77.5/0.0 | 253.1 | 132/129 |
| reuse-qualification-1000 t1 c1 | native-global | 1 | 194 | 0 | 0 | 0 | 1,553,568 | 0 | 102,483 | 0 | 194 | 57.32 | 26.07 | 0.10 | 7,292.32/1,752.67/0.14 | 8,377.3 | 78.3/0.0 | 253.2 | 132/129 |
| reuse-qualification-5000 t1 c1 | native-global | 1 | 194 | 0 | 0 | 0 | 1,547,648 | 480 | 102,756 | 0 | 194 | 55.60 | 6.75 | 0.08 | 7,195.02/1,553.82/0.28 | 8,378.2 | 76.6/0.0 | 269.6 | 132/129 |
| reuse-screen t1 c1 | native-global | 1 | 75 | 0 | 0 | 0 | 607,328 | 0 | 39,392 | 0 | 75 | 70.75 | 17.94 | 0.05 | 3,610.13/718.16/0.11 | 3,242.1 | 96.1/0.0 | 252.9 | 52/49 |
| reuse-screen t1 c2 | native-global | 1 | 75 | 0 | 0 | 0 | 608,576 | 0 | 39,182 | 0 | 75 | 66.33 | 0.00 | 0.07 | 3,485.59/691.88/0.05 | 3,241.7 | 99.9/0.0 | 272.1 | 52/49 |
| reuse-screen t1 c3 | native-global | 1 | 75 | 0 | 0 | 0 | 604,352 | 96 | 40,619 | 0 | 75 | 67.82 | 0.00 | 0.05 | 3,526.04/690.30/0.09 | 3,241.8 | 96.4/0.0 | 253.3 | 52/49 |
| rotation-screen t1 c1 | native-global | 1 | 75 | 0 | 0 | 0 | 602,560 | 0 | 40,307 | 0 | 75 | 53.80 | 25.46 | 0.02 | 2,696.38/574.70/0.18 | 3,242.9 | 95.3/0.0 | 271.2 | 52/49 |
| rotation-screen t1 c2 | native-global | 1 | 75 | 0 | 0 | 0 | 603,616 | 0 | 40,133 | 0 | 75 | 55.90 | 16.66 | 0.02 | 2,374.67/569.05/0.20 | 3,242.4 | 95.9/0.0 | 382.0 | 26/24 |
| rotation-screen t1 c3 | native-global | 1 | 75 | 0 | 0 | 0 | 476,544 | 0 | 78,269 | 0 | 75 | 61.67 | 0.00 | 0.03 | 2,755.64/639.04/0.17 | 3,242.7 | 91.2/0.0 | 379.7 | 26/24 |
| settled-repeat t1 c1 | native-global | 1 | 793 | 0 | 0 | 0 | 6,291,776 | 3,488 | 427,635 | 0 | 793 | 64.63 | 98.44 | 0.33 | 29,060.81/7,424.24/0.66 | 34,255.2 | 102.0/0.0 | 309.1 | 537/535 |
| steady-repeat t1 c1 | native-global | 1 | 794 | 0 | 0 | 0 | 6,315,008 | 3,575 | 424,810 | 0 | 794 | 61.16 | 9.43 | 0.35 | 28,004.64/7,432.56/0.53 | 34,297.3 | 131.0/0.0 | 308.4 | 539/536 |
| sustained t1 c1 | native-global | 1 | 392 | 0 | 0 | 0 | 3,140,512 | 256 | 207,989 | 0 | 392 | 56.52 | 61.49 | 0.17 | 14,393.90/3,334.40/0.36 | 16,928.1 | 109.0/0.0 | 309.0 | 266/263 |
| sustained t1 c2 | native-global | 1 | 797 | 0 | 0 | 0 | 6,336,960 | 643 | 422,542 | 0 | 797 | 63.38 | 167.33 | 0.48 | 33,142.34/7,492.55/0.50 | 34,426.5 | 59.0/0.0 | 310.0 | 539/536 |

</details>

<details>
<summary>Runtime memory</summary>

RSS is reported by the operating system. Malloc zone live bytes and zone-allocated bytes measure different allocator states and can be smaller or larger than sampled resident pages. Native budget peaks are reservation bounds. Cache pages, retired page IDs, staged WAL bytes and checkpoint buffers can overlap. Process RSS samples use the parent clock. Stage samples use the child clock and report their own phase tags. The stage sheet has no OS page-cache measurement. Compare allocator growth, outstanding work and WAL retention over longer captures before attributing residual RSS to a component.

| Case | Mode | RSS samples | Sampled peak RSS MiB | Process peak RSS MiB | Measuring samples | Allocator live MiB startup/window/drain/checkpoint | Allocator live first/last quarter MiB | Peak sampled allocator capacity MiB | Native peak reservation MiB | Peak sampled pages internal/leaf/overflow/dirty/retired/staged | Peak staged WAL MiB | Peak checkpoint scratch MiB | Peak local WAL MiB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| background-screen t1 c1 | native-global | 62 | 46.2 | 48.4 | 12 | 0.0/0.4/25.3/18.7 | 24.1/25.9 | 72.0 | 45.6 | 828/3,072/0/2,000/0/109 | 0.4 | 0.0 | 51.1 |
| background-screen t1 c2 | native-global | 59 | 45.6 | 46.9 | 12 | 0.0/0.4/26.0/18.8 | 24.0/26.4 | 68.0 | 45.0 | 826/3,072/0/2,021/0/162 | 0.6 | 0.0 | 95.6 |
| background-screen t1 c3 | native-global | 59 | 44.0 | 46.5 | 12 | 0.0/0.4/26.5/18.7 | 24.4/26.9 | 68.0 | 45.7 | 825/3,072/0/2,016/0/108 | 0.4 | 0.0 | 132.0 |
| background-screen t1 c4 | native-global | 59 | 58.0 | 59.2 | 12 | 0.0/0.4/34.6/18.7 | 31.4/35.0 | 84.0 | 61.9 | 847/3,072/0/4,054/0/82 | 0.3 | 0.0 | 186.0 |
| candidate-screen t1 c1 | native-global | 33 | 35.1 | 36.9 | 6 | 0.0/0.4/20.2/18.5 | 17.7/20.0 | 60.0 | 33.1 | 811/3,072/0/475/0/135 | 0.5 | 0.0 | 49.5 |
| candidate-screen t1 c2 | native-global | 30 | 35.6 | 36.8 | 6 | 0.0/0.4/19.9/18.2 | 17.7/20.2 | 60.0 | 32.0 | 808/3,072/0/458/0/105 | 0.4 | 0.0 | 49.6 |
| candidate-screen t1 c3 | native-global | 30 | 33.0 | 35.2 | 6 | 0.0/0.4/20.0/18.2 | 17.9/20.2 | 60.0 | 32.0 | 819/3,072/0/514/0/82 | 0.3 | 0.1 | 122.4 |
| candidate-screen t1 c4 | native-global | 30 | 52.6 | 56.0 | 6 | 0.0/0.6/37.8/34.3 | 33.5/38.5 | 80.0 | 55.3 | 1,460/6,144/0/922/0/74 | 0.3 | 0.0 | 154.2 |
| candidate-screen t1 c5 | native-global | 30 | 50.3 | 53.8 | 6 | 0.0/0.6/37.7/34.3 | 33.8/39.0 | 80.0 | 55.8 | 1,474/6,144/0/939/0/161 | 0.6 | 0.1 | 153.8 |
| candidate-screen t1 c6 | native-global | 30 | 51.4 | 55.2 | 6 | 0.0/0.6/37.6/34.2 | 33.1/38.0 | 80.0 | 55.7 | 1,451/6,144/0/915/0/71 | 0.3 | 0.0 | 266.7 |
| candidate-screen t1 c7 | native-global | 59 | 94.2 | 96.3 | 6 | 0.0/0.9/68.3/62.4 | 64.5/68.6 | 124.0 | 100.1 | 1,866/12,288/0/1,904/0/95 | 0.4 | 0.1 | 348.8 |
| candidate-screen t1 c8 | native-global | 30 | 99.3 | 105.0 | 6 | 0.0/0.9/68.5/62.6 | 64.4/69.1 | 128.0 | 105.9 | 1,867/12,288/0/1,824/0/71 | 0.3 | 0.1 | 466.4 |
| checkpoint-screen t1 c1 | native-global | 33 | 33.0 | 35.1 | 6 | 0.0/0.4/19.9/18.3 | 17.6/20.5 | 60.0 | 32.1 | 814/3,072/0/481/0/83 | 0.3 | 0.0 | 185.9 |
| checkpoint-screen t1 c2 | native-global | 30 | 37.8 | 40.0 | 6 | 0.0/0.4/26.0/18.1 | 23.5/26.2 | 64.0 | 43.8 | 798/3,072/0/2,029/0/134 | 0.5 | 0.0 | 185.9 |
| checkpoint-screen t1 c3 | native-global | 30 | 39.0 | 40.5 | 6 | 0.0/0.4/25.7/18.1 | 23.5/26.4 | 68.0 | 44.6 | 802/3,072/0/2,028/0/85 | 0.3 | 0.1 | 237.1 |
| checkpoint-screen t1 c4 | native-global | 31 | 37.9 | 38.2 | 6 | 0.0/0.4/21.2/18.3 | 17.8/22.8 | 60.0 | 33.0 | 815/3,072/0/763/0/162 | 0.6 | 0.0 | 237.0 |
| checkpoint-screen t1 c5 | native-global | 30 | 158.2 | 159.8 | 6 | 0.0/0.4/29.3/18.6 | 24.1/30.4 | 196.0 | 46.6 | 797/3,072/0/3,755/0/211 | 0.8 | 0.1 | 235.7 |
| checkpoint-screen t1 c6 | native-global | 30 | 46.6 | 48.4 | 6 | 0.0/0.4/34.0/18.1 | 31.1/34.3 | 76.0 | 61.0 | 798/3,072/0/4,029/0/82 | 0.3 | 0.1 | 237.0 |
| controls t1 c1 | sqlite-production | 146 | 16.2 | 16.8 | 59 | 0.0/0.2/6.3/— | 5.7/5.9 | 56.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| controls t1 c2 | sqlite-device | 146 | 17.4 | 17.7 | 59 | 0.0/0.2/6.4/— | 6.0/6.2 | 52.0 | — | 0/0/0/0/0/0 | 0.0 | 0.0 | 0.0 |
| controls t1 c3 | native-independent | 146 | 42.2 | 50.0 | 59 | 0.0/0.4/29.5/21.4 | 25.2/28.5 | 76.0 | 44.3 | 891/3,072/0/2,135/0/247 | 1.0 | 0.1 | 48.0 |
| dwell-screen t1 c1 | native-global | 45 | 42.1 | 42.7 | 18 | 0.0/0.4/26.0/18.2 | 24.1/26.7 | 72.0 | 46.7 | 836/3,072/0/2,092/0/110 | 0.4 | 0.3 | 132.5 |
| dwell-screen t1 c2 | native-global | 44 | 42.3 | 42.4 | 18 | 0.0/0.4/26.2/18.4 | 24.7/26.4 | 72.0 | 45.4 | 850/3,072/0/2,036/0/134 | 0.5 | 0.0 | 132.0 |
| dwell-screen t1 c3 | native-global | 44 | 44.1 | 44.6 | 18 | 0.0/0.4/26.2/18.3 | 24.7/26.5 | 76.0 | 46.0 | 846/3,072/0/2,304/0/108 | 0.4 | 0.1 | 132.4 |
| dwell-screen t1 c4 | native-global | 44 | 42.8 | 44.7 | 17 | 0.0/0.4/26.3/18.5 | 24.9/26.8 | 76.0 | 46.0 | 837/3,072/0/2,077/0/139 | 0.5 | 0.1 | 132.1 |
| initial-tuning t1 c1 | native-global | 28 | 38.5 | 39.7 | 4 | 0.0/0.4/20.6/18.6 | 17.4/22.0 | 68.0 | 36.6 | 981/3,072/0/631/0/131 | 0.5 | 0.0 | 49.5 |
| initial-tuning t1 c2 | native-global | 20 | 37.7 | 38.8 | 4 | 0.0/0.4/20.3/18.4 | 17.8/21.1 | 64.0 | 35.2 | 981/3,072/0/611/0/95 | 0.4 | 0.0 | 49.6 |
| initial-tuning t1 c3 | native-global | 20 | 34.8 | 36.0 | 4 | 0.0/0.4/20.2/18.4 | 17.5/20.5 | 64.0 | 34.3 | 982/3,072/0/651/0/49 | 0.2 | 0.0 | 95.4 |
| initial-tuning t1 c4 | native-global | 20 | 35.5 | 36.8 | 4 | 0.0/0.4/21.0/18.5 | 17.5/21.4 | 64.0 | 33.5 | 982/3,072/0/684/0/74 | 0.3 | 0.0 | 114.1 |
| initial-tuning t1 c5 | native-global | 21 | 54.3 | 55.1 | 4 | 0.0/0.5/36.5/33.2 | 34.0/37.6 | 84.0 | 65.1 | 1,140/6,142/0/963/0/229 | 0.9 | 0.1 | 93.3 |
| initial-tuning t1 c6 | native-global | 20 | 49.3 | 51.5 | 4 | 0.0/0.5/35.3/32.2 | 33.9/35.8 | 80.0 | 57.3 | 1,125/6,142/0/926/0/137 | 0.5 | 0.0 | 82.5 |
| initial-tuning t1 c7 | native-global | 20 | 48.2 | 50.5 | 4 | 0.0/0.5/34.8/32.0 | 33.5/35.6 | 80.0 | 55.6 | 1,123/6,144/0/947/0/73 | 0.3 | 0.0 | 128.0 |
| initial-tuning t1 c8 | native-global | 20 | 49.6 | 51.5 | 4 | 0.0/0.5/35.3/32.2 | 32.9/36.1 | 80.0 | 57.4 | 1,130/6,144/0/946/0/163 | 0.6 | 0.0 | 230.1 |
| long-repeat t1 c1 | native-global | 582 | 407.3 | 409.7 | 239 | 0.0/0.4/28.7/20.7 | 26.8/28.3 | 756.0 | 47.7 | 977/3,072/0/3,543/0/252 | 1.0 | 0.4 | 159.8 |
| qualification t1 c1 | native-global | 147 | 44.9 | 53.5 | 59 | 0.0/0.4/30.3/22.7 | 26.2/29.9 | 72.0 | 46.2 | 895/3,072/0/2,035/0/109 | 0.4 | 0.1 | 132.9 |
| reuse-qualification-1000 t1 c1 | native-global | 146 | 47.4 | 53.9 | 59 | 0.0/0.4/31.1/23.4 | 26.5/30.5 | 76.0 | 46.8 | 918/3,072/0/2,508/0/167 | 0.7 | 0.3 | 133.2 |
| reuse-qualification-5000 t1 c1 | native-global | 146 | 48.8 | 50.0 | 59 | 0.0/0.4/31.3/23.6 | 26.5/30.1 | 80.0 | 47.2 | 903/3,072/0/3,192/0/250 | 1.0 | 0.1 | 138.1 |
| reuse-screen t1 c1 | native-global | 59 | 45.6 | 45.6 | 24 | 0.0/0.4/26.4/18.7 | 25.3/26.6 | 72.0 | 46.6 | 860/3,072/0/2,024/0/95 | 0.4 | 0.0 | 131.9 |
| reuse-screen t1 c2 | native-global | 59 | 43.7 | 43.7 | 24 | 0.0/0.4/26.5/18.7 | 25.4/26.4 | 72.0 | 46.6 | 857/3,072/0/2,032/0/81 | 0.3 | 0.1 | 123.2 |
| reuse-screen t1 c3 | native-global | 59 | 46.1 | 47.7 | 24 | 0.0/0.4/26.4/18.8 | 25.3/26.6 | 76.0 | 46.5 | 844/3,072/0/2,066/0/108 | 0.4 | 0.4 | 131.9 |
| rotation-screen t1 c1 | native-global | 60 | 43.9 | 43.9 | 24 | 0.0/0.4/26.3/18.5 | 25.8/26.6 | 72.0 | 45.5 | 844/3,072/0/2,099/0/137 | 0.5 | 0.3 | 132.4 |
| rotation-screen t1 c2 | native-global | 59 | 88.2 | 92.1 | 23 | 0.0/0.4/26.4/18.6 | 24.6/26.9 | 316.0 | 46.5 | 868/3,072/0/2,066/0/165 | 0.7 | 0.4 | 131.9 |
| rotation-screen t1 c3 | native-global | 59 | 127.5 | 130.6 | 24 | 0.0/0.4/33.0/18.5 | 32.9/32.9 | 240.0 | 62.7 | 832/3,072/0/4,093/0/144 | 0.6 | 0.1 | 127.0 |
| settled-repeat t1 c1 | native-global | 583 | 66.0 | 66.2 | 239 | 0.0/0.4/28.7/20.9 | 26.6/27.8 | 468.0 | 47.7 | 988/3,072/0/3,253/0/222 | 0.7 | 0.3 | 154.0 |
| steady-repeat t1 c1 | native-global | 583 | 68.3 | 68.4 | 239 | 0.0/0.4/28.9/20.9 | 26.6/27.8 | 184.0 | 47.9 | 972/3,072/0/3,606/0/219 | 0.9 | 0.3 | 151.9 |
| sustained t1 c1 | native-global | 291 | 49.1 | 66.5 | 119 | 0.0/0.4/35.5/27.7 | 27.1/34.1 | 88.0 | 46.6 | 963/3,072/0/2,352/0/225 | 0.9 | 0.1 | 134.7 |
| sustained t1 c2 | native-global | 580 | 81.2 | 91.4 | 239 | 0.0/0.4/45.0/36.9 | 28.5/41.8 | 156.0 | 48.1 | 972/3,072/0/3,602/0/323 | 1.3 | 0.3 | 166.9 |

</details>

<details>
<summary>Shard writer stages</summary>

Preparation, append, sync and publication report cumulative writer measurements divided by scheduler groups. Shared WAL waits observed by individual shard workers can overlap and differ from the domain's actual physical sync time. Wall time includes the remaining runtime and storage work. These stage means describe a different interval from offered-to-completion percentiles.

| Case | Mode | Scheduler groups | Requests/group | Wall ms/group | Prepare ms/group | Append ms/group | Sync ms/group | Data sync ms/group | Publish ms/group | Preparation rejections | Ambiguous groups |
|---|---|---|---|---|---|---|---|---|---|---|---|
| background-screen t1 c1 | native-global | 14,227 | 1.10 | 9.479 | 0.235 | 0.000 | 8.387 | 0.381 | 0.025 | 0 | 0 |
| background-screen t1 c2 | native-global | 14,409 | 1.08 | 9.033 | 0.256 | 0.000 | 7.833 | 0.206 | 0.025 | 0 | 0 |
| background-screen t1 c3 | native-global | 14,439 | 1.08 | 9.036 | 0.228 | 0.000 | 7.951 | 0.133 | 0.022 | 0 | 0 |
| background-screen t1 c4 | native-global | 14,496 | 1.08 | 8.801 | 0.244 | 0.000 | 7.706 | 0.080 | 0.028 | 0 | 0 |
| candidate-screen t1 c1 | native-global | 6,650 | 1.17 | 11.645 | 0.243 | 0.000 | 9.602 | 0.659 | 0.014 | 0 | 0 |
| candidate-screen t1 c2 | native-global | 6,942 | 1.12 | 10.215 | 0.250 | 0.000 | 8.393 | 0.534 | 0.013 | 0 | 0 |
| candidate-screen t1 c3 | native-global | 7,212 | 1.08 | 9.038 | 0.259 | 0.000 | 7.632 | 0.200 | 0.013 | 0 | 0 |
| candidate-screen t1 c4 | native-global | 7,532 | 1.04 | 10.231 | 0.216 | 0.000 | 8.565 | 0.397 | 0.013 | 0 | 0 |
| candidate-screen t1 c5 | native-global | 7,483 | 1.04 | 10.989 | 0.213 | 0.000 | 9.397 | 0.337 | 0.018 | 0 | 0 |
| candidate-screen t1 c6 | native-global | 7,585 | 1.03 | 9.509 | 0.184 | 0.000 | 8.209 | 0.256 | 0.014 | 0 | 0 |
| candidate-screen t1 c7 | native-global | 7,725 | 1.01 | 9.678 | 0.155 | 0.000 | 8.288 | 0.329 | 0.015 | 0 | 0 |
| candidate-screen t1 c8 | native-global | 7,727 | 1.01 | 9.630 | 0.163 | 0.000 | 8.119 | 0.375 | 0.017 | 0 | 0 |
| checkpoint-screen t1 c1 | native-global | 7,199 | 1.08 | 9.126 | 0.232 | 0.000 | 7.781 | 0.157 | 0.018 | 0 | 0 |
| checkpoint-screen t1 c2 | native-global | 7,233 | 1.08 | 8.892 | 0.212 | 0.000 | 7.687 | 0.154 | 0.019 | 0 | 0 |
| checkpoint-screen t1 c3 | native-global | 7,214 | 1.08 | 8.963 | 0.228 | 0.000 | 7.693 | 0.103 | 0.020 | 0 | 0 |
| checkpoint-screen t1 c4 | native-global | 7,060 | 1.10 | 10.041 | 0.210 | 0.000 | 8.862 | 0.063 | 0.017 | 0 | 0 |
| checkpoint-screen t1 c5 | native-global | 5,150 | 1.50 | 19.929 | 0.271 | 0.000 | 17.907 | 0.121 | 0.024 | 0 | 0 |
| checkpoint-screen t1 c6 | native-global | 7,221 | 1.08 | 9.011 | 0.235 | 0.000 | 7.869 | 0.048 | 0.025 | 0 | 0 |
| controls t1 c3 | native-independent | 56,149 | 1.38 | 17.429 | 0.285 | 3.637 | 11.384 | 0.614 | 0.034 | 0 | 0 |
| dwell-screen t1 c1 | native-global | 20,651 | 1.13 | 10.431 | 0.193 | 0.000 | 8.628 | 0.134 | 0.015 | 0 | 0 |
| dwell-screen t1 c2 | native-global | 20,630 | 1.13 | 10.664 | 0.194 | 0.000 | 8.928 | 0.123 | 0.015 | 0 | 0 |
| dwell-screen t1 c3 | native-global | 20,216 | 1.16 | 11.373 | 0.219 | 0.000 | 9.885 | 0.094 | 0.018 | 0 | 0 |
| dwell-screen t1 c4 | native-global | 19,719 | 1.19 | 12.271 | 0.280 | 0.000 | 10.733 | 0.095 | 0.025 | 0 | 0 |
| initial-tuning t1 c1 | native-global | 4,523 | 1.15 | 10.672 | 0.167 | 0.000 | 9.269 | 0.593 | 0.007 | 0 | 0 |
| initial-tuning t1 c2 | native-global | 4,631 | 1.12 | 10.101 | 0.222 | 0.000 | 8.493 | 0.612 | 0.008 | 0 | 0 |
| initial-tuning t1 c3 | native-global | 4,740 | 1.10 | 9.330 | 0.199 | 0.000 | 8.105 | 0.354 | 0.008 | 0 | 0 |
| initial-tuning t1 c4 | native-global | 4,770 | 1.09 | 9.019 | 0.227 | 0.000 | 7.739 | 0.282 | 0.008 | 0 | 0 |
| initial-tuning t1 c5 | native-global | 4,129 | 1.26 | 24.217 | 0.268 | 0.000 | 20.261 | 1.047 | 0.023 | 0 | 0 |
| initial-tuning t1 c6 | native-global | 4,979 | 1.04 | 11.058 | 0.238 | 0.000 | 9.197 | 0.751 | 0.014 | 0 | 0 |
| initial-tuning t1 c7 | native-global | 4,998 | 1.04 | 10.498 | 0.229 | 0.000 | 9.100 | 0.380 | 0.013 | 0 | 0 |
| initial-tuning t1 c8 | native-global | 5,042 | 1.03 | 9.908 | 0.214 | 0.000 | 8.674 | 0.102 | 0.010 | 0 | 0 |
| long-repeat t1 c1 | native-global | 263,663 | 1.18 | 12.185 | 0.239 | 0.000 | 10.524 | 0.111 | 0.018 | 0 | 0 |
| qualification t1 c1 | native-global | 72,192 | 1.08 | 9.025 | 0.259 | 0.000 | 7.779 | 0.084 | 0.025 | 0 | 0 |
| reuse-qualification-1000 t1 c1 | native-global | 72,286 | 1.08 | 8.812 | 0.203 | 0.000 | 7.865 | 0.102 | 0.014 | 0 | 0 |
| reuse-qualification-5000 t1 c1 | native-global | 70,650 | 1.10 | 9.252 | 0.249 | 0.000 | 7.920 | 0.098 | 0.015 | 0 | 0 |
| reuse-screen t1 c1 | native-global | 28,571 | 1.09 | 9.347 | 0.268 | 0.000 | 8.053 | 0.132 | 0.017 | 0 | 0 |
| reuse-screen t1 c2 | native-global | 28,558 | 1.09 | 9.244 | 0.256 | 0.000 | 7.952 | 0.118 | 0.016 | 0 | 0 |
| reuse-screen t1 c3 | native-global | 28,326 | 1.10 | 9.370 | 0.252 | 0.000 | 8.158 | 0.131 | 0.015 | 0 | 0 |
| rotation-screen t1 c1 | native-global | 26,547 | 1.18 | 11.968 | 0.284 | 0.000 | 10.481 | 0.106 | 0.020 | 0 | 0 |
| rotation-screen t1 c2 | native-global | 26,583 | 1.17 | 11.882 | 0.171 | 0.000 | 10.098 | 0.099 | 0.012 | 0 | 0 |
| rotation-screen t1 c3 | native-global | 26,566 | 1.17 | 11.941 | 0.228 | 0.000 | 10.319 | 0.111 | 0.022 | 0 | 0 |
| settled-repeat t1 c1 | native-global | 275,489 | 1.13 | 10.415 | 0.168 | 0.000 | 8.589 | 0.118 | 0.012 | 0 | 0 |
| steady-repeat t1 c1 | native-global | 278,681 | 1.12 | 10.105 | 0.156 | 0.000 | 8.441 | 0.112 | 0.010 | 0 | 0 |
| sustained t1 c1 | native-global | 143,266 | 1.09 | 9.274 | 0.268 | 0.000 | 8.002 | 0.103 | 0.025 | 0 | 0 |
| sustained t1 c2 | native-global | 280,801 | 1.11 | 10.021 | 0.276 | 0.000 | 8.605 | 0.116 | 0.021 | 0 | 0 |

</details>

<details>
<summary>Waiting and outstanding requests</summary>

First and last quarter values are medians of end-of-second queued and executing requests. Harness queue and service p99 cover reads and writes. Writer p50/p95/p99 wait and acknowledgement use runtime histogram bounds after excluding setup. Differences between early and late backlog can coexist with temporary spikes.

| Case | Mode | First-quarter backlog R/W | Last-quarter R/W | Max backlog R/W | End-window R/W | Runtime writer wait p50/95/99 ms | Ack p50/95/99 ms | Harness queue p99 R/W ms | Service p99 R/W ms | Generator lag p99 ms | Voluntary switches | Involuntary switches |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| background-screen t1 c1 | native-global | 0.0/2.0 | 0.0/3.0 | 1.0/9.0 | 0/2 | 0.250/50.000/50.000 | 50.000/50.000/50.000 | 1.51/2.36 | 1.70/44.04 | 1.51 | 100,696 | 481,842 |
| background-screen t1 c2 | native-global | 0.0/2.0 | 0.0/2.0 | 6.0/7.0 | 0/1 | 0.250/10.000/50.000 | 10.000/50.000/50.000 | 1.51/1.51 | 1.64/37.75 | 1.64 | 65,367 | 496,970 |
| background-screen t1 c3 | native-global | 0.0/2.0 | 0.0/2.0 | 3.0/9.0 | 0/2 | 0.100/10.000/50.000 | 10.000/50.000/50.000 | 1.44/1.18 | 1.57/35.65 | 1.70 | 55,677 | 469,167 |
| background-screen t1 c4 | native-global | 0.0/2.0 | 0.0/2.0 | 2.0/8.0 | 0/3 | 0.100/10.000/50.000 | 10.000/50.000/50.000 | 1.44/1.18 | 1.51/33.55 | 1.64 | 49,707 | 479,631 |
| candidate-screen t1 c1 | native-global | 0.0/3.0 | 0.0/2.0 | 3.0/22.0 | 0/2 | 2.000/50.000/250.000 | 50.000/50.000/250.000 | 4.06/113.25 | 3.41/109.05 | 2.62 | 48,524 | 237,551 |
| candidate-screen t1 c2 | native-global | 0.0/3.0 | 0.0/2.0 | 3.0/15.0 | 0/2 | 0.500/50.000/250.000 | 50.000/50.000/250.000 | 1.44/75.50 | 2.23/92.27 | 1.18 | 48,029 | 226,943 |
| candidate-screen t1 c3 | native-global | 0.0/2.0 | 0.0/2.0 | 1.0/8.0 | 0/3 | 0.100/10.000/50.000 | 10.000/50.000/50.000 | 1.31/16.78 | 1.64/37.75 | 1.18 | 30,090 | 229,924 |
| candidate-screen t1 c4 | native-global | 0.0/2.0 | 0.0/3.0 | 11.0/8.0 | 0/2 | 0.025/10.000/50.000 | 10.000/50.000/250.000 | 2.49/2.75 | 3.54/83.89 | 1.64 | 38,556 | 230,327 |
| candidate-screen t1 c5 | native-global | 0.0/3.0 | 0.0/4.0 | 4.0/15.0 | 0/5 | 0.025/10.000/50.000 | 50.000/50.000/250.000 | 2.03/1.70 | 3.01/65.01 | 2.49 | 36,964 | 243,903 |
| candidate-screen t1 c6 | native-global | 0.0/2.0 | 0.0/2.0 | 6.0/14.0 | 0/1 | 0.010/10.000/50.000 | 10.000/50.000/50.000 | 1.64/1.18 | 2.36/48.23 | 1.64 | 36,492 | 230,103 |
| candidate-screen t1 c7 | native-global | 0.0/2.0 | 0.0/2.0 | 6.0/16.0 | 0/1 | 0.010/5.000/50.000 | 10.000/50.000/50.000 | 1.84/1.31 | 2.36/39.85 | 2.36 | 63,321 | 276,260 |
| candidate-screen t1 c8 | native-global | 0.0/2.0 | 0.0/1.0 | 5.0/12.0 | 0/1 | 0.010/5.000/50.000 | 10.000/50.000/50.000 | 2.36/1.31 | 2.23/31.46 | 2.75 | 46,120 | 243,302 |
| checkpoint-screen t1 c1 | native-global | 0.0/2.0 | 0.0/2.0 | 1.0/13.0 | 0/3 | 0.100/10.000/50.000 | 10.000/50.000/50.000 | 1.90/3.67 | 2.03/35.65 | 1.84 | 27,528 | 243,252 |
| checkpoint-screen t1 c2 | native-global | 0.0/2.0 | 0.0/2.0 | 2.0/13.0 | 0/3 | 0.050/10.000/50.000 | 10.000/50.000/50.000 | 1.51/3.15 | 1.70/37.75 | 1.51 | 28,296 | 232,939 |
| checkpoint-screen t1 c3 | native-global | 0.0/3.0 | 0.0/1.0 | 3.0/4.0 | 0/1 | 0.100/10.000/50.000 | 10.000/50.000/50.000 | 1.97/5.51 | 1.90/35.65 | 1.97 | 25,961 | 239,023 |
| checkpoint-screen t1 c4 | native-global | 0.0/2.0 | 0.0/3.0 | 3.0/101.0 | 2/101 | 0.500/50.000/250.000 | 50.000/50.000/250.000 | 2.49/369.10 | 2.23/117.44 | 2.23 | 26,221 | 234,105 |
| checkpoint-screen t1 c5 | native-global | 0.0/6.0 | 0.0/89.0 | 4.0/125.0 | 0/13 | 50.000/50.000/250.000 | 50.000/250.000/250.000 | 3.41/603.98 | 3.54/125.83 | 2.49 | 24,366 | 206,699 |
| checkpoint-screen t1 c6 | native-global | 0.0/2.0 | 0.0/2.0 | 1.0/5.0 | 0/1 | 0.100/10.000/50.000 | 50.000/50.000/50.000 | 1.57/1.51 | 1.64/32.51 | 1.84 | 23,608 | 237,719 |
| controls t1 c1 | sqlite-production | 0.0/0.0 | 0.0/0.0 | 22.0/16.0 | 0/0 | 0.010/0.025/5.000 | 1.000/5.000/50.000 | 0.46/0.12 | 0.56/13.11 | 0.98 | 367,750 | 1,765,036 |
| controls t1 c2 | sqlite-device | 0.0/7.0 | 0.0/7.0 | 34.0/72.0 | 0/9 | 10.000/50.000/50.000 | 50.000/250.000/250.000 | 5.24/56.62 | 6.29/83.89 | 1.84 | 655,935 | 2,331,260 |
| controls t1 c3 | native-independent | 0.0/7.0 | 0.0/6.0 | 11.0/140.0 | 0/8 | 10.000/50.000/250.000 | 50.000/250.000/250.000 | 2.62/520.09 | 1.97/117.44 | 2.49 | 826,228 | 2,072,465 |
| dwell-screen t1 c1 | native-global | 0.0/2.0 | 0.0/2.5 | 9.0/34.0 | 0/3 | 1.000/50.000/50.000 | 50.000/50.000/250.000 | 2.36/62.91 | 1.97/56.62 | 2.88 | 165,684 | 717,486 |
| dwell-screen t1 c2 | native-global | 0.0/2.0 | 0.0/3.0 | 3.0/10.0 | 0/3 | 2.000/50.000/50.000 | 50.000/50.000/50.000 | 1.77/18.87 | 1.77/50.33 | 2.49 | 169,426 | 690,606 |
| dwell-screen t1 c3 | native-global | 0.0/3.5 | 0.0/3.0 | 18.0/76.0 | 0/1 | 2.000/50.000/50.000 | 50.000/50.000/250.000 | 2.88/234.88 | 2.23/67.11 | 4.46 | 103,014 | 664,425 |
| dwell-screen t1 c4 | native-global | 0.0/4.0 | 0.0/3.0 | 6.0/19.0 | 0/6 | 5.000/50.000/50.000 | 50.000/50.000/50.000 | 3.28/11.53 | 2.23/50.33 | 5.24 | 75,047 | 665,567 |
| initial-tuning t1 c1 | native-global | 0.0/4.0 | 0.0/2.0 | 0.0/27.0 | 0/4 | 1.000/50.000/250.000 | 50.000/50.000/250.000 | 0.69/48.23 | 1.64/96.47 | 0.34 | 40,451 | 145,764 |
| initial-tuning t1 c2 | native-global | 0.0/3.0 | 0.0/3.0 | 1.0/13.0 | 0/4 | 0.500/50.000/250.000 | 50.000/50.000/250.000 | 2.03/52.43 | 2.49/96.47 | 0.98 | 35,026 | 139,139 |
| initial-tuning t1 c3 | native-global | 0.0/2.0 | 0.0/2.0 | 0.0/12.0 | 0/2 | 0.025/10.000/50.000 | 10.000/50.000/250.000 | 1.11/62.91 | 2.23/88.08 | 0.82 | 27,463 | 137,637 |
| initial-tuning t1 c4 | native-global | 0.0/2.0 | 0.0/2.0 | 2.0/12.0 | 0/2 | 0.025/10.000/50.000 | 10.000/50.000/250.000 | 2.36/46.14 | 1.90/79.69 | 0.92 | 24,158 | 141,767 |
| initial-tuning t1 c5 | native-global | 0.0/2.0 | 0.0/11.0 | 3.0/87.0 | 0/6 | 5.000/250.000/250.000 | 50.000/250.000/1,000.000 | 15.20/352.32 | 6.29/268.44 | 7.08 | 39,610 | 184,899 |
| initial-tuning t1 c6 | native-global | 0.0/3.0 | 0.0/4.0 | 1.0/10.0 | 0/2 | 0.010/50.000/250.000 | 50.000/50.000/250.000 | 1.77/6.29 | 3.54/113.25 | 1.64 | 32,311 | 158,246 |
| initial-tuning t1 c7 | native-global | 0.0/2.0 | 0.0/3.0 | 1.0/12.0 | 0/3 | 0.025/10.000/50.000 | 10.000/50.000/250.000 | 1.97/1.84 | 2.49/65.01 | 2.62 | 26,869 | 151,289 |
| initial-tuning t1 c8 | native-global | 0.0/2.0 | 0.0/2.0 | 6.0/5.0 | 0/2 | 0.010/10.000/50.000 | 10.000/50.000/250.000 | 12.06/4.46 | 6.29/54.53 | 3.15 | 26,562 | 135,820 |
| long-repeat t1 c1 | native-global | 0.0/4.0 | 0.0/4.0 | 66.0/139.0 | 0/4 | 5.000/50.000/50.000 | 50.000/50.000/250.000 | 1.90/50.33 | 1.70/58.72 | 2.88 | 1,608,985 | 8,694,178 |
| qualification t1 c1 | native-global | 0.0/2.0 | 0.0/2.0 | 4.0/17.0 | 0/3 | 0.100/10.000/50.000 | 10.000/50.000/50.000 | 1.38/1.51 | 1.38/39.85 | 1.64 | 250,644 | 2,498,693 |
| reuse-qualification-1000 t1 c1 | native-global | 0.0/2.0 | 0.0/2.0 | 2.0/20.0 | 1/3 | 0.025/10.000/50.000 | 10.000/50.000/50.000 | 1.02/1.51 | 1.05/41.94 | 1.57 | 294,079 | 2,114,547 |
| reuse-qualification-5000 t1 c1 | native-global | 0.0/2.0 | 0.0/2.0 | 18.0/84.0 | 0/4 | 0.100/50.000/50.000 | 50.000/50.000/250.000 | 1.97/65.01 | 1.57/52.43 | 2.75 | 283,914 | 2,289,912 |
| reuse-screen t1 c1 | native-global | 0.0/2.5 | 0.0/2.0 | 3.0/14.0 | 0/2 | 0.250/10.000/50.000 | 50.000/50.000/50.000 | 1.44/1.57 | 1.38/37.75 | 1.77 | 111,041 | 893,867 |
| reuse-screen t1 c2 | native-global | 0.0/2.0 | 0.0/2.0 | 4.0/80.0 | 0/2 | 0.100/10.000/50.000 | 50.000/50.000/250.000 | 1.90/117.44 | 1.64/54.53 | 1.44 | 108,957 | 875,003 |
| reuse-screen t1 c3 | native-global | 0.0/2.0 | 0.0/2.5 | 3.0/23.0 | 0/2 | 0.100/50.000/50.000 | 50.000/50.000/250.000 | 1.25/16.78 | 1.25/52.43 | 1.44 | 103,640 | 861,259 |
| rotation-screen t1 c1 | native-global | 0.0/3.0 | 0.0/4.0 | 3.0/14.0 | 0/4 | 5.000/50.000/50.000 | 50.000/50.000/50.000 | 2.23/7.60 | 1.77/46.14 | 3.54 | 98,761 | 913,557 |
| rotation-screen t1 c2 | native-global | 0.0/3.5 | 0.0/4.0 | 95.0/42.0 | 0/5 | 5.000/50.000/50.000 | 50.000/50.000/250.000 | 1.51/29.36 | 1.70/52.43 | 1.84 | 240,410 | 915,890 |
| rotation-screen t1 c3 | native-global | 0.0/3.0 | 0.0/3.0 | 4.0/128.0 | 0/2 | 5.000/50.000/50.000 | 50.000/50.000/250.000 | 1.70/285.21 | 1.64/71.30 | 2.62 | 153,927 | 855,171 |
| settled-repeat t1 c1 | native-global | 0.0/2.0 | 0.0/2.0 | 38.0/144.0 | 0/3 | 1.000/50.000/50.000 | 50.000/50.000/250.000 | 1.57/150.99 | 1.70/71.30 | 1.57 | 2,434,649 | 9,294,101 |
| steady-repeat t1 c1 | native-global | 0.0/3.0 | 0.0/2.0 | 15.0/142.0 | 1/4 | 1.000/50.000/50.000 | 50.000/50.000/250.000 | 1.02/159.38 | 1.64/62.91 | 1.31 | 2,452,968 | 8,494,628 |
| sustained t1 c1 | native-global | 0.0/2.0 | 0.0/3.0 | 13.0/37.0 | 0/2 | 0.250/10.000/50.000 | 50.000/50.000/50.000 | 1.51/5.51 | 1.38/44.04 | 1.97 | 527,461 | 4,836,215 |
| sustained t1 c2 | native-global | 0.0/3.0 | 0.0/3.0 | 28.0/53.0 | 0/2 | 1.000/50.000/50.000 | 50.000/50.000/50.000 | 1.25/7.60 | 1.25/48.23 | 1.70 | 1,285,185 | 8,755,225 |

</details>

Separate measurements and tests are available in [verification](verification).

Regenerate the report with `python3 scripts/report_phase83.py` from the repository root.
