# Native foreground page writeback

## Workload

The fixture offers 1,300 authenticated HTTP commands/s for 20 seconds to
32 tenants on four Native shards. It runs 80% point reads and 20% 32-record
writes, with compact global WAL, zero fixed dwell and adaptive grouping
enabled. The driver uses 64 connections, a queue of 256 and the standard
100 requests/s per-tenant limit. Each arm opens a disposable root and
checks 32 sampled receipts after reopening it. The fixture ran on an
Apple M1 Pro with internal APFS storage.
[Iteration 16 workload and clock alignment](../phase16-parallel-iteration16/README.md)

## Attribution

The benchmark trace divides the pre-WAL interval into flushing older dirty
pages and writing newly staged pages directly. It records dirty slots
required, page count, positioned `Vfs::write_at` calls and cache-lock hold
and wait time. A positioned call can include retries. The trace measures
elapsed time in that call from the application, including host scheduling.
The reducer joins HTTP writer spans to Native commits on the shared
monotonic clock and reports queue and checkpoint overlap.
[Reducer](../../../scripts/phase16/analyze_native_writeback_i17.py)

The baseline reproduced the pressure-writeback pattern with adaptive
grouping enabled. Its slowest pre-WAL interval was 14.307 ms. The group
needed five dirty slots and flushed 1,005 pages in 433 positioned calls.
Positioned writes took 12.285 ms, cache-lock hold took 1.321 ms and
cache-lock wait took 0.004 ms. No checkpoint overlapped that interval.
Across 65 dirty flushes the median batch was 1,006 pages. The pilot
recorded 430.812 ms of dirty flushing, including 332.556 ms in positioned
writes, and zero direct writes of staged pages. All 26,000 offers completed.
The first paired reference later reproduced a 182.360 ms pre-WAL stall.
It flushed 1,004 old pages to free eight slots and spent 180.222 ms in 656
positioned calls. It overlapped no checkpoint. The group started in the
offer window and had zero successful HTTP joins in that window.
[Pilot capture](pilot/) · [Paired reference reduction](paired/baseline-a.writeback.json)

## Exact-deficit probe

Flushing only the exact slot deficit reduced foreground pages from
195,617 to 146,138 over three matched arms per policy. That increased
flushes from 195 to 8,743, positioned writes from 91,807 to 100,031, and
aggregate positioned-write time from 824 to 2,164 ms. Write p99 worsened
in two pairs. The other reference arm reached 276.9 ms p99 during a
separate WAL sync stall and recorded six overloads and 16 ambiguous joins.
The exact-deficit experiment motivated a minimum batch to amortize I/O.
[Exact-deficit captures](minimum-slot-probe/)

## Bounded pressure writeback

The experimental Cargo feature `native-bounded-writeback` applies a minimum
batch to pressure flushes when idle writeback is disabled. A fitting group
frees the required slots or one eighth of the dirty cache capped at 128
pages, whichever is larger. A configured idle slice supplies its own
minimum. On the fixture, 128 pages is eight times the exact-deficit
median and about one eighth of a reference flush. The remaining dirty
pages retain their WAL protection. Oversized groups drain the dirty
cache before write-through. Checkpoints flush the remaining pages before
advancing their durable frontier.
[Commit path](../../../crates/relay-storage-native/src/engine.rs)

For a cache limit `L`, current occupancy `D`, and a fitting group of `P`
new pages, the deficit is `max(0, D + P - L)`. The pressure target is at
least that deficit. Snapshot release can lower occupancy while pages are
being written. The shard's single committer installs the new dirty pages
after WAL sync, so no other writer can fill the slots it freed.

The simulated-power-loss regression pins an old snapshot and fills caches
of four and 32 pages before making one more fitting commit. It checks a
one-page and four-page flush respectively, the cache bound, both snapshot
values and replay of the last acknowledgement after a failed checkpoint
data sync. The reference four-page case flushes all four pages and fails
the one-page assertion for the experimental policy.
[Power-model regression](../../../crates/relay-storage-native/tests/power_model.rs)

## Matched rerun

Three local reference/bounded pairs used identical fixture settings with
adaptive grouping enabled. Each arm started with fresh data. The matched
pre-WAL statistics cover Native groups that entered the writeback phase
in the offer window. HTTP p99 measures successful responses received
before the window closed.

| Pair | Pre-WAL p99 (ms) | Pre-WAL max (ms) | Groups ≥5 ms | HTTP write p99 (ms) | HTTP read p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| A | 3.807 → 1.355 | 182.360 → 6.950 | 31 → 3 | 41.020 → 56.679 | 2.247 → 8.708 |
| B | 2.837 → 2.748 | 20.587 → 15.087 | 29 → 13 | 35.327 → 46.298 | 1.190 → 3.191 |
| C | 4.082 → 1.364 | 11.645 → 18.976 | 40 → 4 | 38.003 → 42.688 | 1.014 → 5.884 |

Across the three pairs, groups spending at least 5 ms pre-WAL fell from
100 to 20. Foreground pressure wrote 195,016 → 143,232 pages in 91,356 →
88,879 positioned calls. That work occupied 1,002 → 1,053 cumulative shard
milliseconds inside the calls. Total data-file writes, including checkpoints,
were 941.4 → 895.3 MiB. There were 71 → 90 generator scheduling misses
and zero database refusals. All 31,143 successful in-window writes joined
both Native layers, the trace dropped no events and all 192 sampled
receipts replayed. The increase in end-to-end read and write p99 is why
the bounded policy requires an explicit Cargo feature.
[Paired captures](paired/)

The final feature-gated executable also passed a confirmation pair. The
pre-WAL p99 fell from 8.564 to 4.289 ms, the maximum fell from 57.206 to
12.072 ms, and the count at or above 5 ms fell from 59 to 25. HTTP write
p99 was 66.351 → 61.914 ms among successful in-window responses. The
candidate recorded 139 generator misses and four overloads, against eight
misses and zero overloads in the reference, so the lower successful-write
p99 is insufficient evidence of an end-to-end improvement. The observed
foreground batch stayed within 128 pages and all 64 sampled receipts
replayed.
[Feature-gated confirmation](feature-check/)

## Reproduction

Run a fresh reference and bounded pair serially from the repository root
with the frozen executables.

```sh
run_dir=$(mktemp -d "${TMPDIR:-/tmp}/relaydb-i17.XXXXXX")
fixture_dir=target/phase16-iteration17
bash scripts/phase16/run_native_write_trace_i16.sh "$run_dir/reference" \
  "$fixture_dir/capacity-baseline" 1300 20 32 --group-us 0 --adaptive-groups
bash scripts/phase16/run_native_write_trace_i16.sh "$run_dir/bounded" \
  "$fixture_dir/capacity-opt-in" 1300 20 32 --group-us 0 --adaptive-groups
PYTHONDONTWRITEBYTECODE=1 python3 scripts/phase16/analyze_native_writeback_i17.py \
  "$run_dir/bounded"
```

Build the opt-in fixture with `cargo build --locked --release -p relay-server
--features benchmark-native-trace,native-shared-wal,native-bounded-writeback
--example phase16_capacity`. The reducer also accepts archive prefixes
with `.jsonl.gz` traces.
[Frozen executable and build input hashes](inputs/)

## Verification

Both reducers reproduced all 15 archived summaries byte for byte. Every
arm accounted for all offers, stayed clock-qualified, replayed 32 sampled
receipts and advanced the checkpoint frontier on all four shards.
[Capture checks](verification/capture-checks.log) ·
[Reduction replay](verification/archive-replay.log)

| Check | Result |
| --- | --- |
| Formatting | Passed |
| Strict workspace Clippy, default and all features | Passed |
| Default workspace tests | 264 passed, 3 ignored |
| All-feature workspace tests | 516 passed, 10 ignored |
| Native library, power-model and recovery tests | 76 passed |
| Clock and attribution tests | 8 passed |
| Locked workspace release build | Passed |

[Verification status](verification/status.txt) ·
[Final source hashes](verification/source.sha256) ·
[Archive hashes](captures.sha256)
