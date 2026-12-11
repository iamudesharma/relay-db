# Iteration 34 write-window trace

The local candidate completed a 20-minute run at 1,300 requests/s with 116 of 120 ten-second write windows below 50 ms. Overall write p99 was 25.410 ms from scheduled offer and 25.096 ms from client worker start. All five Iteration 33 misses passed in this run. The 450–460 s window fell from 56.126 to 23.003 ms with all 13,000 offers succeeding. [Full window check](sustained/window-check.csv) · [Run summary](sustained/compact.json)

| Window | Offer p99 | Worker-start p99 | Writes ≥50 ms from offer / worker | Scheduling misses, all offers | Longest write from offer / worker |
| --- | ---: | ---: | ---: | ---: | ---: |
| 10–20 s | 99.824 ms | 91.000 ms | 108 / 79 | 137 | 196.822 / 186.590 ms |
| 410–420 s | 51.188 ms | 49.732 ms | 28 / 26 | 0 | 77.957 / 77.826 ms |
| 440–450 s | 61.768 ms | 56.397 ms | 35 / 29 | 92 | 161.017 / 141.178 ms |
| 1040–1050 s | 101.791 ms | 84.670 ms | 118 / 94 | 107 | 164.380 / 153.241 ms |

The table uses successful writes completed within the load interval and bins each request by its scheduled offer. Compute nearest-rank p99 over `done_us - due_us` and `done_us - sent_us` in the raw observations. `sent_us` is client worker start and includes subsequent client encoding, transport and response handling. Tail counts use latency at or above 50,000 µs. Native offsets use the fixture’s common `start_active_ns`. [HTTP observations](sustained/compact.csv.gz) · [Window report](sustained/window-report.json)

## 10–20 s

Seventy-four of 108 tail writes were offered at 16.204–16.731 s across all four shards. Seventy-five scheduled offers missed their timing at 16 s, and the largest gap between successful issues was 41.771 ms at 16.544–16.586 s. The longest write, 21300, waited 10.232 ms from offer to client worker start and another 186.590 ms to response.

In that burst, a shard 4 group spent 30.764 ms staging and 57.739 ms in WAL submission. A shard 2 group spent 33.390 ms staging, 17.901 ms preparing and 18.155 ms in WAL submission. Barrier 3262 synced for 25.585 ms. Barrier 3264 spent 14.763 ms from receipt to formation and 12.456 ms in physical sync. The 15.938–16.937 s counter bracket shows no rotation or directory sync. Two background checkpoints began later in the burst, at 16.603 and 16.659 s, after request 21300 had received its response at 16.581 s.

The coarse 10.358–20.366 s host sample recorded 46,592 page-ins and 1,304 swap-ins. The database process recorded zero page-ins in the overlapping 15.960–16.974 s sample. The longer generator gaps and slow Native groups were both observed. The host samples have insufficient resolution to assign those delays to paging or identify the activity that delayed the threads. [Native trace](sustained/compact.native-trace.jsonl.gz) · [Native counters](sustained/compact.timeline.jsonl) · [Host samples](sustained/host-samples.jsonl)

## 410–420 s

The first burst contributed seven tail writes around 412.804–412.838 s. Consecutive WAL barriers 56747 and 56748 took 26.956 and 20.920 ms in physical sync, and barrier 56748 also took 12.058 ms from append start to sync start. A shard 1 singleton spent 62.199 ms in WAL submission. The longest write was behind that group, with 0.131 ms from offer to client worker start and at least 14.195 ms of its worker-to-response interval outside physical WAL sync. A shard 3 checkpoint overlapped this burst and took 43.209 ms syncing data and 11.217 ms syncing metadata. The counter bracket around this burst had zero rotations.

Four more tail writes were offered at 413.254–413.285 s, when barrier 56781 spent 20.846 ms rotating and 13.917 ms physically syncing. The rotation included 19.275 ms of manifest work, supported by the one-rotation counter interval. Other clusters had consecutive physical syncs and overlapping checkpoints. The window passed when measured from worker start, with no scheduling misses. The coarse host bracket had 259 page-ins, eight swap-ins and zero swap-outs. [Native trace](sustained/compact.native-trace.jsonl.gz) · [Native counters](sustained/compact.timeline.jsonl) · [Host samples](sustained/host-samples.jsonl)

## 440–450 s

Twenty-eight tail writes were offered at 443.527–443.696 s, and 83 offers missed scheduling near the same burst. One issue gap in the burst lasted 24.990 ms and its longest completion gap lasted 32.752 ms. The longest write spent 19.839 ms from offer to worker start and 141.178 ms afterward.

Barrier 60635 spent 8.295 ms from receipt to formation, 11.383 ms from append start to sync start and 49.832 ms in physical sync. It was the longest physical sync in the run, following 22.076 and 17.484 ms retained syncs. Two shard groups waited 79.402 and 74.899 ms on WAL submission. The longest request overlapped 67.316 ms of retained sync and at least 29.930 ms of elapsed time outside all physical sync. There was no rotation or directory sync in the 442.938–443.938 s bracket, and barrier 60635’s physical sync had no recorded checkpoint or prepared-successor overlap. The host bracket had 378 page-ins, zero swap-ins and zero swap-outs. [Native trace](sustained/compact.native-trace.jsonl.gz) · [WAL stall reduction](sustained/compact.wal-stalls.json) · [Host samples](sustained/host-samples.jsonl)

## 1040–1050 s

Seventy tail writes were offered around two separate bursts at 1043.115–1043.250 s and 1043.496–1043.700 s. The second contained 40 tail writes and 77 scheduling misses. The longest issue gap was 45.040 ms, and the longest completion gap was 45.789 ms. The longest write, 1356560, spent 11.139 ms from offer to worker start and 153.241 ms afterward. A shard 1 commit group spent 60.844 ms in WAL submission, and a shard 2 singleton spent 79.772 ms staging before its 16.986 ms WAL submission. Those are elapsed phase timings. The staging timer does not identify CPU time, I/O wait or descheduling. Barrier 139107 recorded a 20.087 ms physical sync. The 1042.938–1043.938 s counter bracket had zero rotations and directory syncs.

Later, 13 tail writes were offered at 1044.888–1044.938 s. Three consecutive barriers took 18.786, 41.408 and 24.616 ms to sync. This cluster overlapped a shard 1 checkpoint whose data and metadata syncs took 83.396 and 49.915 ms. The largest of the three WAL syncs started during checkpoint data sync and ended during checkpoint metadata sync. It had no rotation. The two read 503s in the first part of this window reported shard 3 reader admission timeouts before any reader call. The refusal intervals had no retained physical WAL sync or recorded checkpoint overlap. The full host bracket had 265 page-ins, zero swap-ins and zero swap-outs. [Native trace](sustained/compact.native-trace.jsonl.gz) · [Read audit](sustained/iteration34-audit.json) · [Host samples](sustained/host-samples.jsonl)

## Qualification and comparison

The clock and quiet-host audits passed. The generator-only control completed 39,000 of 39,000 offers. During the timed run there were 608 generator scheduling misses and two point-read 503s, with zero queue drops, tenant rate refusals or write 503s. Preflight measured at least 87.18% CPU idle. The scoped APFS capture contained zero lifecycle events, and the host recorded zero new swap-outs over the bracket. It recorded 188,667 page-ins and 4,676 swap-ins. The host audit covers these counters in roughly ten-second samples and cannot resolve subsecond scheduling or device behavior. [Host audit](sustained/host-audit.json) · [Outcomes and receipt replay](sustained/iteration34-audit.json)

The candidate counted 295 rotations, 295 manifest file syncs, 296 successor segment syncs and 591 directory syncs. This reconciles to one directory sync per manifest and successor, with no extra cleanup directory sync in the timed counter delta. Among isolated rotations with one reclamation, median rotation time fell from 17.414 to 11.910 ms and the largest measured rotation fell from 69.364 to 27.899 ms. The baseline had new swap-outs, which limits attribution of the window-p99 difference across runs. A 20.846 ms rotation still overlapped a small tail cluster at 413 s. The dominant clusters in the other three missed windows had no rotation overlap in the trace. The Native collector dropped zero records and keeps physical syncs over 16 ms, every 64th barrier and barriers with rotation or reclamation. Short unsampled barriers limit per-request attribution. The fixture replayed 32 of 32 sampled acknowledged receipts after reopen. [Rotation comparison](rotation-comparison.json) · [WAL stall reduction](sustained/compact.wal-stalls.json)
