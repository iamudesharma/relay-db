# Same-volume WAL allocation control

The 35-second control ran four serial arms in A/B/B/A order on the
checkout volume. A grew a new segment through positioned writes. B used
`F_PREALLOCATE` with `F_ALLOCATEALL` and `F_PEOFPOSMODE` before closing
and reopening the new segment. Both arms used the same 1,792 payload
sizes per repeat, selected from the first 1,792 systematic-control WAL
records from the Iteration 23 sustained trace. Payloads ranged from 9,277
to 94,747 bytes, with a mean of 26,644.5 bytes. Every append issued
`F_FULLFSYNC`. All twelve segment opens started at a 40-byte logical EOF.

| Metric | Growing file | Preallocated file |
| --- | ---: | ---: |
| Physical sync samples | 3,584 | 3,584 |
| Physical sync p99 | 8.206 ms | 8.110 ms |
| Maximum physical sync | 13.060 ms | 16.453 ms |
| Physical syncs above 16 ms | 0 | 1 |
| Physical syncs above 50 ms | 0 | 0 |
| Combined positioned write and physical sync p99 | 8.489 ms | 8.205 ms |
| First-MiB physical sync p99 | 8.749 ms | 7.226 ms |

In B, all six allocations added 16 MiB. Each measured eight allocated
512-byte blocks before the allocation call and 32,776 after it. Those
blocks remained allocated after synchronization and reopening. Each
segment's logical EOF advanced only through positioned writes. Closing
checks verified exact EOF and the final appended byte. The program
unlinked each disposable segment after checking it.

The isolated file test found a modest improvement in the early-file
sample and little change in whole-arm physical sync p99. Neither arm
reproduced a sync above 50 ms. The control leaves the 407.828 ms
application stall unattributed to file growth.
[Exact samples](samples.csv) · [Segment checks](segments.csv) · [Reduction](summary.json)
