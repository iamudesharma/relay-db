# Native scheduler and syscall diagnosis

## First captured stall

The six-minute local run offered 468,000 requests at 1,300 requests/s, with tenant rate policy disabled. It used the frozen Iteration 34 executable, compact shared WAL, adaptive grouping, background checkpoints, and four physical shards. The driver recorded 467,899 successful offers, including three drain responses, and 101 scheduling misses. There were zero HTTP 503s or write p99 misses across 36 ten-second windows. Worst window p99 was 44.777 ms at 220–230 s. Receipt replay passed 32 of 32. The localized 271.54 s pause is the event the live detector captured. [Run summary](native/arm.json) · [All windows](native/windows.json)

| Run offset | Evidence |
| --- | --- |
| 271.538923 s | Shared WAL barrier 37692 entered its durability sync phase. At 271.539048 s the WAL thread was sampled in uninterruptible wait. |
| 271.539037 s | Last independent observer tick before a 34.636 ms gap. It normally ticked every 1.912 ms around this event. |
| 271.539691 s | The driver recorded another completed read after WAL sync entered. Native also returned a positioned read and sent a socket response after that sync began. |
| 271.540125 s | Client began sending point read 353002. Its socket write returned after about 0.010 ms. |
| 271.540245 s | Client entered a `kqueue` poll requesting 0.610 ms. The call took 33.486 ms and used 0.045 ms of thread CPU. Server `recv` entered within 2 µs and took 33.189 ms on the likely matching connection. |
| 271.573436–271.573730 s | Server `recv`, independent observer and client poll resumed, in that order. The read entered its HTTP handler 0.034 ms after the receive returned, then spent 0.037 ms in reader queueing and 0.033 ms in reader service. |
| 271.581624 s | Shared WAL sync returned, 42.701 ms after entering and 7.893 ms after client poll returned. |

The first traced operation in this sequence was the WAL sync. The first demonstrably overdue deadlines belonged to the independent observer and the client poll while the sync was still under 2 ms old. The median physical WAL sync in 755 evenly sampled, nonrotation barriers during this run was 4.335 ms. The delayed client poll, socket receive and independent observer support a shared wakeup or scheduling interruption. Reader queueing and execution account for little of read 353002's latency. The trace does not resolve whether a timer, runnable thread scheduling, or a kernel dependency initiated the interruption. The independent observer collected no snapshots inside the largest gap. [Aligned first stall](native/first-stall.json) · [Raw request outcomes](native/arm.csv.gz)

The receive correlation uses one 311-byte client send and server receive, a matching 1,080-byte response on the same two local file descriptors, and the handler timestamp immediately after receive. The trace records process-local descriptors and byte counts. It does not record packet identifiers or payloads. [Native call ring](native/arm.server-syscalls.bin.gz) · [Client call ring](native/arm.client-calls.bin.gz)

## Capture method and coverage

Instruments failed to connect to DTServiceHub. The local kernel tracing tools required root and noninteractive administrator authorization was unavailable. The fallback sampled thread states and CPU counters with libproc and timed selected functions at their boundaries. The Native recorder used a process-scoped interposer. The driver recorder timed CPython's kqueue and socket calls. The independent sampler kept a rolling ring and froze the evidence after the first qualifying event. Native, HTTP and observer timestamps share the qualified macOS active clock. [Instruments probe](probes/xctrace-probe.log) · [ktrace probe](probes/ktrace-probe.log) · [Thread snapshots](native/arm.observer.tsv.gz)

The first capture measured WAL sync in Native's application trace. The frozen binary's disassembly shows that Rust uses `fcntl(F_FULLFSYNC)` for that call. A separate 20-second check at the same 1,300 requests/s used an expanded interposer to record that primitive directly. All 48 retained WAL barriers in the check matched an `F_FULLFSYNC` call. Entry timestamps agreed within 1.021 µs and exit timestamps within 3.021 µs. This validates what the Native WAL timer encloses. It does not provide kernel wake or device completion timestamps for the earlier stall. [Frozen disassembly](native/fullsync-disassembly.txt) · [Direct syscall check](fullsync-check/fullsync-check.json)

## Evidence reproduction

The frozen executable hash is in [candidate.sha256](inputs/candidate.sha256). The [instrumentation and analysis scripts](inputs/) use the packed Iteration 34 driver. Run the analyzer on a scratch copy of the capture with the binary rings and observer TSV decompressed. The optional `--pthread-offset 224` joins the pthread token to the libproc handle on this host. The offset was checked independently on the main thread and a worker. [Handle probe](probes/proc-token-probe.log) · [Archive checksums](captures.sha256)
