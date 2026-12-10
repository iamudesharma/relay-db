# Checkpoint and WAL stalls under adaptive grouping

## Trace

The reference and candidate probes use the 1,300 requests/s authenticated
workload for 90 seconds. Each arm opens a fresh root with four Native
shards, 32 tenants, 80% point reads and 20% durable 32-record writes. The
fixture uses compact global WAL, adaptive grouping and the background
checkpoint profile. The Iteration 20 traced executable provided a pilot
before both profiles were built with the additional checkpoint clocks.

The added checkpoint events distinguish the committer's preparation,
dirty-page writes, allocator and freelist work, physical data and metadata
barriers, worker completion, and publication of the captured prefix. The
reducer compares request writer spans, same-shard preparation and earlier
domain sync on the same monotonic clock. Each overlap is measured
independently. WAL sync cohorts use checkpoint phases active at the start
of the physical sync. [Trace reducer](../../../scripts/phase16/analyze_native_checkpoint_wal_i21.py)

The enhanced reference captured 153 background checkpoints. Foreground
preparation reached 184.060 ms p99, with dirty-page flush at 184.038 ms
and positioned writes at 181.606 ms. Physical WAL sync occupied 84.6% of
the window. At sync start, WAL sync p99 was 13.213 ms with no measured
checkpoint phase active, 19.116 ms during preparation alone, 19.572 ms
during data sync alone and 27.625 ms during metadata sync alone. These are
timing associations in a shared-host run.

The median writer queue among the slowest one percent of reference writes
was 77.265 ms. Its median overlap with physical domain sync was 65.272
ms and with same-shard checkpoint preparation was 16.166 ms. The earlier
pilot measured 15.870 ms median own-group sync and 15.920 ms of median
WAL queue overlap with earlier syncs in its slowest one percent. It also
observed 1,653 eligible arrivals within one millisecond after 4,460
singleton dispatches.

## Adaptive WAL change

An active adaptive singleton in zero-fixed-dwell mode now sets its wait
deadline two milliseconds from coordinator observation. The previous
window was one millisecond. The pressure hysteresis gates the wait and collection
stops blocking when a second eligible group member arrives. Initial voice
or checkpoint work bypasses the adaptive wait. Acknowledgements follow
the durable WAL barrier.
[Coordinator deadline](../../../crates/relay-storage-native/src/shared_wal/domain.rs)

## Traced comparison

| 90-second metric | One millisecond | Two milliseconds |
| --- | ---: | ---: |
| HTTP write p99 | 103.575 ms | 47.070 ms |
| Commit barriers | 12,146 | 12,138 |
| One-shard WAL groups formed in window | 4,313 | 3,093 |
| Two-shard WAL groups formed in window | 7,670 | 8,977 |
| Window occupied by physical WAL sync | 84.629% | 78.829% |
| Window in WAL group formation | 9.649% | 15.809% |
| Top-1% median writer queue | 77.265 ms | 24.174 ms |
| Foreground checkpoint preparation p99 | 184.060 ms | 56.567 ms |
| Generator scheduling misses | 163 | 2 |
| Server overloads | 12 | 0 |
| Sampled receipts replayed | 32 / 32 | 32 / 32 |

Both clocks qualified and both traces recorded zero drops. Sixteen HTTP
writes in the enhanced reference had ambiguous group matches. All 23,398
eligible writes matched in the candidate. The earlier pilot reached
55.566 ms with the one-millisecond wait and had 57 scheduling misses.
The profile comparison shows grouping and occupancy, with absolute
latency and checkpoint time sensitive to the shared host.

## Sustained workload

The 20-minute fixture uses the same workload at 1,300 requests/s on four
shards, with adaptive grouping, background checkpoints and zero fixed
dwell. The locked fixture build excludes the bounded pressure-writeback
feature and detailed tracing. The 30-second control uses the same
generator and payload mix.

The strict target is below 50 ms. Write p99 is the nearest rank of
scheduled-offer to successful-response latency for writes completed within
1,200 active-clock seconds. Late successful drain, scheduling misses,
driver drops and server outcomes are counted separately. The fixture
reopens the disposable database, verifies the sampled record versions and
event heads, and reissues the original keys to check receipt replay.

| 20-minute metric | Iteration 20 | Iteration 21 |
| --- | ---: | ---: |
| HTTP write p99 | 51.032 ms | **47.809 ms** |
| HTTP read p99 | 4.535 ms | 3.024 ms |
| Ten-second windows at or above 50 ms | 23 / 120 | 29 / 120 |
| Worst ten-second write p99 | 1,132.225 ms | 265.826 ms |
| Successful writes at or above 50 ms | 3,272 | 2,650 |
| Physical WAL commit barriers | 170,622 | 158,765 |
| Single-shard WAL commit barriers | 63,182 | 38,223 |
| Physical WAL sync time divided by 1,200 s | 83.39% | 78.96% |
| Foreground pressure writeback | 0 ms | 0 ms |
| Successful in-window responses | 1,557,649 | 1,558,497 |
| Successful responses during drain | 27 | 6 |
| Generator scheduling misses | 1,580 | 1,481 |
| Client queue drops | 534 | 0 |
| Server overload responses | 210 | 16 |
| Sampled receipts replayed | 32 / 32 | 32 / 32 |

The new profile cleared the full-run p99 target by 2.191 ms and used 6.9%
fewer barriers across these two shared-host runs. The qualified clock
captured 1,200 in-window server samples without a discontinuity. The
timing audit reconciled all 1,560,000 offers, including 312,000 writes.
The write p99 sample contains 311,688 in-window successes. All four
checkpoint frontiers advanced across 2,126 completed checkpoints. The
generator-only control completed all 39,000 offers, with one success
finishing during drain.
[Sustained comparison](sustained-comparison.json) · [Raw captures](sustained/)

## Remaining tail

The worst window was 600–610 s. One physical WAL sync exceeded 256 ms at
607.939–608.939 s, when the writer recorded 71 acknowledgements above
50 ms and 93 queue waits above 10 ms. Four shard groups spent 287.577 to
321.878 ms in shared-WAL submission, which spans coordinator queueing,
grouping, and durable append. Seventy-nine of the window's 83 slow writes
were offered during second 608, along with 11 overloads. The other five
overloads occurred in the 220–230 s window, where shard submissions took
242.960 to 249.598 ms and a physical sync fell in the 128–256 ms bucket.
Window telemetry gives the duration and timing of these stalls. The
detailed checkpoint phase clocks were enabled in the 90-second probes.
[Window-by-window trace](sustained-report.json)

## Reproduction

Run the control and the sustained arm serially from the repository root.

```sh
cargo build --locked --release -p relay-server --example phase16_capacity \
  --features benchmark-rate-policy,native-shared-wal,native-background-checkpoints
out=$(mktemp -d "${TMPDIR:-/tmp}/relaydb-i21.XXXXXX")
fixture=target/release/examples/phase16_capacity
python3 -B scripts/phase16/capacity.py "$out/generator" generator 1300 30 --records 32
python3 -B scripts/phase16/capacity.py "$out/compact" native 1300 1200 \
  --records 32 --binary "$fixture" --policy 100 --shards 4 \
  --group-us 0 --adaptive-groups --wal-mode compact --timeline --verify-reopen
python3 -B scripts/phase16/analyze_native_sustained_i19.py "$out/compact"
```

For a traced probe, add `benchmark-native-trace` to the fixture build,
use 90 seconds with `--trace-writes`, and run the checkpoint and WAL
reducer on its capture prefix. The reference probe uses the preceding
one-millisecond singleton deadline. Both probe versions use the new
checkpoint trace clocks. The pilot uses the frozen Iteration 20 trace
binary with its original checkpoint events.
[Frozen inputs](inputs/sustained-inputs.sha256) ·
[Fixture features](inputs/fixture-features.txt) ·
[Pilot](probes/pilot/main.checkpoint-wal.json) ·
[Reference](probes/reference/main.checkpoint-wal.json) ·
[Candidate](probes/candidate/main.checkpoint-wal.json)

## Verification

Both probe reducers reproduced all six reports from the archived traces.
The sustained reducer reproduced the complete window report independently
from the archived offers and server samples. The three reducer tests and
76 targeted Native tests passed, including adaptive deadlines, exact-prefix
checkpoints and process exits at both background checkpoint barriers.

Formatting, strict workspace Clippy with both feature sets and the locked
workspace release build passed. The default workspace suite passed 264
tests with three ignored. The initial all-feature run failed a Native
voice test that measures the total memory budget during reply delivery.
That test passed in isolation and in the full retry, which passed 516
tests with ten ignored. The first result is consistent with startup
staging reservations being released between the test's two measurements.
[Capture checks](verification/capture-checks.log) ·
[Verification status](verification/status.txt) ·
[Archive hashes](captures.sha256)
