# Frozen Native read pressure

The 75-second diagnostic offered 292,500 requests at 3,900 requests/s to the frozen Iteration 31 binary, with four physical shards, 32 tenants, compact shared WAL, adaptive grouping, background checkpoints, and no tenant rate policy. The driver timed every returned point read and all 58,314 acknowledged writes. It recorded 291,530 successful responses, 943 generator scheduling misses, and 27 point-read 503s. Receipt replay passed 32/32 after reopening. The offered rate was three times the matched sustained workload.

All 27 failures had one reader refusal, zero reader calls, and zero catalog refusals. Admission waits ranged from 10.332 to 32.637 ms. Iteration 33's 1,300 requests/s run used the same frozen binary and recorded the same counters for all 13 read 503s.

| Seconds from start | Read 503s | Evidence from successful reads on the same shards |
| --- | --- | --- |
| 22.024–22.035 | 1 on shard 4 | Four reads waited 18.279–18.800 ms before 0.005–0.041 ms of service and began within about 0.06 ms of each other. All 39 offers due at 22.020–22.030 s missed the generator's scheduling deadline. |
| 61.147–61.179 | 1 on shard 2 | Two reads occupied both shard 2 workers for 45.969 and 47.166 ms. Four waiting reads then ran in 0.005–0.022 ms after 46.323–46.427 ms of queue time. The shard 1 checkpoint and four lengthy Native commit groups overlapped this incident. The 390 offers due at 61.150–61.250 s all missed the generator's scheduling deadline. |
| 61.379–61.410 | 25 across shards 1, 3 and 4 | Selected successful reads queued for 14.490–32.367 ms, then took 0.003–0.032 ms of service. No retained physical WAL sync, checkpoint, or client garbage collection overlapped the estimated burst. Three same-shard commit groups spent 11.651–22.244 ms between WAL submission and acknowledgement. |

The shard 2 timing proves simultaneous reader service for requests 238441 and 238449. For each request, its service began by the time the client received its response minus the service duration. Its service continued until at least server arrival plus the measured queue and service durations. Using rounding allowances for the three-decimal millisecond durations, both service intervals necessarily covered 61.184333–61.192276 s, an overlap of at least 7.942 ms. The phase-based estimate is 45.969 ms and overlaps the refusal.

The large burst verifies delayed reader queue progress followed by inexpensive service. The trace leaves the source of that delay unresolved. It does not observe reader dequeue or wake events, operating system thread scheduling, or successful reads with less than 5 ms of wire time. Sparse WAL retention also omits some shorter barriers.

The driver and server shared the qualified macOS active clock, with no detected discontinuities. Adding each response's arrival offset to the server's timing origin and subtracting benchmark start locates the exact server arrival. Other phase boundaries in the table are estimates from summed Server-Timing durations. [Frozen pressure evidence](frozen-pressure-evidence.json)
