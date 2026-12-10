# Native write latency and shared WAL grouping

## Workload and clocks

The main workload offers 1,300 authenticated HTTP commands/s to 32 tenants
on four Native shards. It runs 80% point reads and 20% 32-record writes with
compact global WAL. The matched arms each run for 20 seconds. A 400/s
one-record control runs for 15 seconds. The fixture ran on an Apple M1 Pro
with internal APFS storage. The driver uses 64 connections, a queue of 256
and the standard 100 requests/s per-tenant limit. It uses disposable roots
and checks sampled receipt replay after reopening each one.
[Runner](../../../scripts/phase16/run_native_write_trace_i16.sh)

macOS uses `CLOCK_UPTIME_RAW` and Linux uses `CLOCK_MONOTONIC` as the common
active clock. The fixture maps its Rust `Instant` readings into that clock
with a bracketed anchor. The driver also samples a suspend-aware clock and
wall time. A detected suspend of at least 100 ms disqualifies the run while
retaining its capture. Wall-clock steps leave relative placement intact.
The frozen Iteration 14 short-run timeline reproduced byte for byte.
[Clock helper and tests](../../../scripts/phase16/capacity_clock.py)

The benchmark build emits a write's writer enqueue and service timestamps
through the local timing header. The driver caps its write trace at 100,000
rows. The Native fixture collects up to 65,536 commit, maintenance and
domain records and writes them after service stops. Both count drops.
The analyzer matches a write to a unique
commit on the same shard inside its writer service interval, then matches
the commit to a unique shared WAL submission. It reports missing and
ambiguous joins separately. Queue overlap columns represent independent
interval unions. They can overlap one another and cannot be summed.
[Trace reduction](../../../scripts/phase16/analyze_native_writes_i16.py)

## Baseline attribution

The two zero-delay initial runs matched all 5,186 and 5,175 successful
in-window writes to both Native layers, with zero dropped records and no
clock discontinuities. Physical WAL sync occupied 93.1% and 94.2% of the
20-second windows. The median top-1% write in each run spent 86.563 and
12.823 ms in the writer queue. Its own group's inclusive WAL call had
median durations of 15.370 and 9.683 ms. Median WAL queue time was
4.844 and 3.696 ms, of which 4.831 and 3.599 ms overlapped earlier domain
syncs. Median physical sync for a tail write's own group took 8.462 and
5.002 ms. The systematic 1-in-64 control had median writer queues of
0.607 and 0.020 ms. One 303 ms request spent 234 ms in pre-WAL page
writeback, and the matched rerun captured a 146 ms writeback in an off
arm. The barrier load recurred across both initial runs.

The initial fixed 1 ms probe recorded 3,713 barriers, against 3,915 in
the quieter zero-delay run. Its write p99 was 55.802 ms against 53.714 ms.
This was one probe of the existing enqueue-relative setting. It motivated
a matched test of the pressure-gated policy under the normal zero-delay
configuration.
[Baseline captures](baseline/) · [Fixed dwell probe](fixed-probe/)

## Grouping change

The opt-in adaptive policy previously returned immediately whenever the
fixed dwell was zero, which is the ordinary global-WAL configuration. It
now offers an already-observed singleton up to one millisecond to meet a
second shard after the existing high-sync-occupancy gate activates.
Positive fixed dwell retains its enqueue-relative calculation and bound.
Initial voice and checkpoint work bypass the adaptive wait. The coordinator
stops blocking once a second fitting submission joins. It uses the same durable
append and sync before releasing acknowledgements.
[Coordinator implementation](../../../crates/relay-storage-native/src/shared_wal/domain.rs)

## Matched rerun

The six main arms used the same frozen executable and driver, with zero
fixed dwell throughout. Only the adaptive flag changed. Runs were serial
in off/on, on/off, and off/on order. Every arm was clock-qualified. The
barrier counters include the brief drain of in-flight work after offers stop.
Latency runs from scheduled arrival to response for successful in-window
commands.

| Pair | Write p99 off → on (ms) | Read p99 off → on (ms) | Barriers off → on | Window in commit sync off → on | Top-1% median writer queue off → on (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| A | 76.050 → 64.747 | 5.328 → 4.782 | 3,868 → 3,324 | 94.0% → 79.3% | 61.798 → 40.065 |
| B | 73.660 → 52.124 | 3.352 → 4.627 | 3,906 → 3,296 | 93.1% → 79.0% | 54.183 → 26.270 |
| C | 95.045 → 44.435 | 12.815 → 5.119 | 3,739 → 3,239 | 92.6% → 79.8% | 47.964 → 16.167 |

Across the three comparable offer windows per variant, the adaptive
policy reduced physical commit barriers by 14.4%. The off arms recorded
346 generator misses and one database overload. The on arms recorded
183 generator misses and one database overload. The replay and join checks
covered every arm. All 31,079 successful main in-window writes matched both
Native layers, and the trace dropped no events.

At 400 one-record offers/s both variants completed 6,000 offers and issued
1,200 barriers. The adaptive arm added zero waits during the measured
workload. Write p99 was 15.802 ms off and 16.674 ms on. All eight matched
arms recovered all 32 sampled receipts. One of the three main adaptive arms
met the 50 ms target. The gate still needs a sustained and dedicated-host
rerun.
[Paired captures](paired/) · [Capture-time input hashes](paired/inputs.sha256)

## Reproduction

Run a fresh off/on pair from the repository root with the preserved fixture.
Run the two arms serially.

```sh
run_dir=$(mktemp -d "${TMPDIR:-/tmp}/relaydb-i16.XXXXXX")
fixture=target/phase16-iteration16/capacity-candidate
bash scripts/phase16/run_native_write_trace_i16.sh "$run_dir/off" \
  "$fixture" 1300 20 32 --group-us 0
bash scripts/phase16/run_native_write_trace_i16.sh "$run_dir/on" \
  "$fixture" 1300 20 32 --group-us 0 --adaptive-groups
```

Each arm includes the driver result, request CSV, server timeline, raw
HTTP and Native trace, and derived attribution. The `.jsonl.gz` files can
be read directly by the attribution script. The reducer gained separate
checkpoint and idle writeback totals after capture. Its final version
reproduced all 12 archived attribution files from the compressed traces.
[Reduction replay log](verification/archive-replay.log) ·
[Final reducer hash](verification/analysis-source.sha256)

Replay a paired arm from the repository root.

```sh
PYTHONDONTWRITEBYTECODE=1 python3 scripts/phase16/analyze_native_writes_i16.py \
  docs/benchmarks/phase16-parallel-iteration16/paired/main-on-a
```

## Verification

| Check | Result |
| --- | --- |
| Formatting | Passed |
| Strict workspace Clippy, default and all features | Passed |
| Default workspace tests | 263 passed, 3 ignored |
| All-feature workspace tests | 515 passed, 10 ignored |
| Native library, recovery and power-model tests | 75 passed |
| Clock and attribution tests | 8 passed |
| Locked workspace release build | Passed |
| Archived captures | 12 reductions reproduced and all offers accounted for |

[Verification logs](verification/) · [Source hashes](verification/source.sha256) ·
[Archive hashes](captures.sha256)
