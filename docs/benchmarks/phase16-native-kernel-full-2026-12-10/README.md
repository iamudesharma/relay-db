# Full Native kernel diagnostic, December 10

## Workload and verified outcome

The frozen Iteration 34 executable ran locally for **1,200 seconds at 1,300 requests/s** with tenant rate policy disabled. The driver offered 1,560,000 requests, with 80% point reads, 20% writes of 32 records, 32 tenant partitions and four physical shards. Compact shared WAL, adaptive grouping and background checkpoints were enabled.

| Outcome | Count or latency |
| --- | ---: |
| Successful during load | 1,555,174 |
| Successful during drain | 9 |
| Generator scheduling misses | 4,555 |
| Driver queue drops | 203 |
| HTTP overloads | 59, including 35 reads and 24 writes |
| Overall write p99 | 37.690 ms |
| Ten-second windows under 50 ms | 102 of 120 |
| Earliest miss | 40–50 s at 193.816 ms |
| Worst miss | 120–130 s at 593.329 ms |
| Receipt replay | 32 of 32 |

Every failed window had an independently verified live certificate, based on the number of completed slow writes required by the nearest-rank formula. All 35 read 503s with timing showed a reader admission refusal and zero reader calls. The clocks qualified. Host VM samples bracketing the run registered 303,292 swap-outs, with bursts around the worst window. There were zero new swap-outs between the samples that bracketed 40–50 s. Treat the timings as diagnostic results from an instrumented shared host. [All windows](window-check.csv) · [P99 audit and certificates](p99-audit.json)

## What stalled first

The first missed window contained 125 successful writes at or above 50 ms. Seven were offered around 41.973–42.004 s. The driver went **19.725 ms between offers**, from 41.965576 to 41.985301 s. The kernel trace shows an urgent preemption handoff at **41.972951625 s** and the driver's next dispatch at **41.984747833 s**, an **11.796 ms** off-CPU interval. The first slow write, request 54565, was due at 41.973076 s during that interval. It was issued 12.890 ms late, began on a client worker at 41.993494 s, and completed after 70.699 ms end to end. The next client kqueue poll lasted 6.744 ms. The trace does not retain its waker, leaving the division between wakeup and dispatch delay for that poll unresolved. [Exact kernel rows and first request](first-stall-evidence.json) · [XNU preemption flags](https://github.com/apple-oss-distributions/xnu/blob/main/osfmk/kern/ast.h)

A later burst accounted for **117 of the window's 125 slow writes**. Shard 4 began a background checkpoint at **45.793119 s**, before the first offers of that burst. It began data-file sync at **45.801688 s** and spent **106.658 ms** in that measured phase. A shard 3 commit began at 45.804837 s and spent 36.470 ms in shared WAL submission. The first driver issue gap longer than 20 ms began at 45.812436 s. Write p99 measured from client worker start still reached **187.526 ms**. The 50 ms miss was already guaranteed by 45.986845 s, before retained staging phases above 100 ms appeared on several Native shards. The checkpoint and WAL timings establish order and overlap. This capture does not resolve the kernel wait under the checkpoint sync or provide a request-to-barrier join. [Aligned observations](first-stall-evidence.json) · [Request and phase timestamps](first-miss-requests.json)

## Kernel coverage and cross-check

The first uncompressed kernel recording covered just over two minutes and saved a real 20–30 s miss before its disk use made a full recording impractical. That recording retained the fixture's kernel syscall rows. It shows a 26.433 ms WAL full-sync whose thread spent 19.832 ms runnable before it dispatched. Later in the same missed window, successive WAL full-sync calls spent tens of milliseconds blocked before wakeup, with wake-to-run delays of 9–32 µs. Write completions clustered immediately after those calls returned. This supplies direct Native evidence for two different sources of elapsed sync time in the earlier recording. [Earlier kernel slice](partial-first-window.json)

The continuous compressed kernel stream for the full run preserved events in all 1,200 load seconds and contained no explicit trace-loss markers. The recorder was given both PIDs, but the saved stream contains **driver kernel rows only**. Native phase timings in the full-run diagnosis come from the frozen fixture's own trace. The earlier direct kernel syscall evidence belongs to a separate recording. [Coverage audit](kernel-coverage.json)

The full stream is retained locally at [kernel.txt.gz](../../../target/phase16-native-kernel-full-2026-12-10/full/kernel.txt.gz). The uncompressed initial kernel capture is retained at [kernel.atrc](../../../target/phase16-native-kernel-full-2026-12-10/initial/kernel.atrc). Their [recording hashes](raw-sha256.txt), the [frozen binary hash](inputs/candidate.sha256), and the [capture and analysis inputs](inputs/) are included. No Native source was changed.
