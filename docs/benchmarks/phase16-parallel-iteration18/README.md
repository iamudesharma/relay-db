# Five-minute Native WAL comparison

## Workload

One frozen release fixture ran a reference arm and a compact arm serially
against fresh, identically seeded databases. Each 300-second arm scheduled
390,000 authenticated HTTP commands at 1,300/s. The mix was 80% point reads
and 20% 32-record durable writes across 32 tenants and four Native shards.
The driver used 64 connections, a queue of 256 and the standard 100 requests/s
per-tenant limit. The host was an Apple M1 Pro with internal APFS storage.
A 30-second generator-only control delivered all 39,000 offers.

Both arms used global WAL, adaptive grouping and zero fixed dwell. The
fixture's Cargo feature tree excludes bounded writeback. Reference mode
writes full-page frames. Compact mode enables page encoding without
producer-side preparation. One-second server samples and the generator
use the shared monotonic clock.
[Fixture source](../../../crates/relay-server/examples/phase16_capacity.rs) ·
[Capacity driver](../../../scripts/phase16/capacity.py)

## Qualification checks

Write p99 is the nearest rank of elapsed time from scheduled offer to
response for successful writes completed within the 300-second window.
The strict target is below 50 ms. Successful responses after the window,
generator misses, client queue drops and server refusals are counted
separately. Ten-second bins describe when offers were scheduled and apply
the same end-of-run completion cutoff.

After each measured arm, the fixture closes and reopens the database.
It checks stored versions and event heads for 32 sampled acknowledged
writes, then resubmits the original keyed transactions and checks that
event heads stay at the same positions.

## Matched results

| Metric | Reference | Compact |
| --- | ---: | ---: |
| Write p50 | 10.107 ms | 9.230 ms |
| Write p95 | 36.041 ms | 21.075 ms |
| Write p99 | 78.080 ms | **47.869 ms** |
| Strict sub-50 ms write target | Missed | Met |
| Read p99 | 1.010 ms | 0.893 ms |
| Successful writes used for latency | 77,983 | 77,973 |
| Successful completions within 300 s | 389,922 | 389,892 |
| Successful completions after 300 s | 2 | 7 |
| Generator scheduling misses | 76 | 101 |
| Client queue drops | 0 | 0 |
| Server refusals or other errors | 0 | 0 |
| Sampled receipt replay | 32 / 32 | 32 / 32 |

Each arm accounted for all 390,000 offers and captured 300 in-window server
samples. Both clocks qualified with no discontinuities. Compact reduced
five-minute write p99 by 38.7%. Its ten-second write p99s ranged from
33.894 to 97.402 ms, with 27 of 30 below 50 ms. Reference ranged from
49.001 to 239.694 ms, with one of 30 below 50 ms. The compact result
meets the aggregate target on this host with 2.131 ms of margin.
[Per-offer captures](captures/) · [Independent reconciliation](reconciled.json) ·
[Ten-second windows](timeline-10s.json)

## WAL counters

| Metric | Reference | Compact |
| --- | ---: | ---: |
| Encoded append bytes | 8,810,310,628 | 1,194,056,701 |
| Segment rotations | 529 | 71 |
| Commit sync barriers | 44,661 | 50,196 |
| Mean commit sync | 5.230 ms | 4.644 ms |
| Adaptive grouping waits | 38,440 | 45,993 |
| Compact submissions | 0 | 73,146 |

The sums include successful drain and exclude seeding and replay. Compact
appended 86.4% fewer encoded bytes and rotated 458 fewer times. It issued
12.4% more commit sync barriers, with roughly 233 seconds of cumulative
physical sync time in both arms. The positive adaptive wait deltas confirm
that the adaptive policy operated in both profiles.

## Reproduction

Run the profiles serially from the repository root. The locked fixture
build uses `benchmark-rate-policy,native-shared-wal`.

```sh
out=$(mktemp -d "${TMPDIR:-/tmp}/relaydb-i18.XXXXXX")
fixture=target/phase16-iteration18/capacity
python3 -B scripts/phase16/capacity.py "$out/generator" generator 1300 30 --records 32
for mode in default compact; do
  python3 -B scripts/phase16/capacity.py "$out/$mode" native 1300 300 \
    --records 32 --binary "$fixture" --policy 100 --shards 4 \
    --group-us 0 --adaptive-groups --wal-mode "$mode" --timeline --verify-reopen
done
python3 -B scripts/phase16/summarize_wal_timeline_i14.py "$out"
```

[Frozen executable hash](inputs/inputs.sha256) ·
[Fixture feature tree](inputs/fixture-features.txt)

## Verification

Both reductions reproduced from the archived capture. Formatting, strict
workspace Clippy in both feature sets and the locked workspace release
build passed. The default workspace suite passed 264 tests with three
ignored. The all-feature suite passed 516 tests with ten ignored.
[Reduction replay](verification/replay-reductions.log) ·
[Build and test status](verification/status.txt) · [Archive hashes](captures.sha256)
