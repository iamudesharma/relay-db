# Native benchmarks

[Phase 7.2 baseline](../benchmarks/phase8-native/phase72-baseline.json) identifies
the optimized SQLite runtime targets and hashes the historical evidence.
The earlier [native capture](../benchmarks/phase8-native-m1.jsonl) is preserved.
It had a cheaper redb root-publication mode and differing read
materialization. Treat its figures as historical experiments.

The current native harness uses 384-byte values, an 8 MiB cache target and
one ordered key/value table. Point reads materialize values, and range
reads materialize up to 100 key/value pairs. SQLite uses WAL/FULL with
fullfsync and checkpoint fullfsync enabled. redb uses immediate two-phase
commit. Native groups independent transactions under one `sync_all`.
These are matched raw operations with distinct engine flush algorithms.
The production Phase 7.2 SQLite workload has a different durable event,
receipt and application execution surface.

```sh
cargo build --locked --release --manifest-path experiments/native-storage/Cargo.toml --example native_lab
lab=experiments/native-storage/target/release/examples/native_lab
TMPDIR=/private/tmp "$lab" compare 100000 512
TMPDIR=/private/tmp "$lab" group native 8 96 8
TMPDIR=/private/tmp "$lab" recover native 1000
```

## Matched 100,000-row experiment

Two trials used a fresh database per engine, 512 random point hits, 512
single-record durable writes, 16 batches of 32 inserted rows, and eight
100-row ordered pages. Read timing includes ownership of the returned
payloads. Cache targets match at 8 MiB, while cache replacement and OS
cache participation differ. The working set exceeds that configured
cache target and fits in host RAM. Eight range samples are insufficient
for a reliable range-tail estimate.

| Engine | Durable batch rows/s | Point p95 range | Footprint / seeded key-value bytes |
| --- | ---: | ---: | ---: |
| SQLite | 8,394–9,318 | 21.5–1,874 µs | 1.24× |
| redb | 3,778–4,009 | 2,097–2,145 µs | 1.76× |
| Native | 5,851–6,244 | 65–2,108 µs | 2.16× |

Read variability was large, including a native point p95 of 65 µs in one
trial and 2.11 ms in the other. The host's page-cache state was not
controlled. SQLite led sequential durable batch throughput and used the
least space. Native copies tree paths and records full WAL images. These
results motivate measuring cache misses and page-image amplification
before optimizing the flush path further.

## Independent transactions per barrier

Each group trial used eight closed-loop submitters and 768 independent
single-row transactions. The group-wait window was zero. Run-level
statistics count successful WAL commit barriers only. They exclude data-file
and checkpoint flushes.

| Configured cap | Transactions/s | Transactions per sync | Acknowledgment p99 |
| ---: | ---: | ---: | ---: |
| 1 | 93–232 | 1.00 | 59.5–234.1 ms |
| 2 | 444–472 | 2.00 | 24.4–26.2 ms |
| 4 | 822–864 | 3.98 | 13.0–26.5 ms |
| 8 | 928–947 | 4.44–4.52 | 14.0–14.1 ms |
| 16 | 923–1,015 | 4.41–4.68 | 11.8–26.5 ms |
| 32 | 924–944 | 4.36–4.47 | 12.8–14.1 ms |
| 64 | 954–981 | 4.49–4.63 | 12.1–12.8 ms |
| 128 | 901–947 | 4.44–4.47 | 13.6–42.9 ms |

At cap eight, mean barrier time was 3.83–3.92 ms, and mean WAL append
time was approximately 0.09 ms. More than eight configured entries offered
little additional grouping with eight submitters. A separate soak and an
open-loop runtime comparison are needed for service-level conclusions.

## Physical shard and recovery experiments

The native shard probe used four closed-loop submitters per shard, 32
single-row transactions each, and fresh databases. The short probe includes
shard startup and increases total concurrency as shards are added.

| Physical shards | Transactions/s | Acknowledgment p99 |
| ---: | ---: | ---: |
| 1 | 423–469 | 12.7–14.9 ms |
| 2 | 476–511 | 21.1–23.0 ms |
| 4 | 505–553 | 44.4–51.1 ms |
| 8 | 541–626 | 83.9–102.9 ms |
| 16 | 734–758 | 132.9–138.7 ms |
| 32 | 711–828 | 195.9–312.2 ms |

One shard was the only observed count below 20 ms p99 in both trials of
this particular closed-loop probe. The recovery probe terminated a writer
after 1,000 acknowledged rows and checked every value after reopening.
Native reopen and verification took 16.4–64.2 ms, SQLite 3.9–5.1 ms and
redb 18.7–28.7 ms.

The [raw comparison and group cases](../benchmarks/phase8-native/kernel-m1.jsonl)
and [raw shard cases](../benchmarks/phase8-native/shards-m1.jsonl) use the
kernel before the CRC library substitution. Source and binary fingerprints
are in the environment rows. Each benchmark can be reproduced from the
recorded command, or the comparison and group suites can be run serially
using `scripts/benchmark_phase8_native.py`.

## Coverage still needed

A full native runtime and sustained voice comparison requires support for
the same catalog, admission, model and event operations that Phase 7.2
runs. The open items also include 10 million rows, controlled beyond-RAM
runs, nonzero group windows, platform-specific I/O comparison and long
sustained benchmarks. Neither the raw rows/s nor the native aggregate
shard figures substitute for those comparisons.

## Final checksum-library build

On the final build, cap one completed 255–261 independent transactions/s
and cap eight completed 914–1,084 transactions/s. Cap eight shared
4.54–4.71 transactions per sync. Acknowledgment p99 varied from 11.0 to
48.3 ms at cap eight. The matching 1,000-row process-kill and reopen runs
verified all rows in 15.4–16.1 ms.

The native-only scale case seeded **1,000,000** 384-byte values with an
8 MiB pager budget. The measured 512 point hits had p95 **1.89 ms**. The
32-row durable insert stage sustained **6,393 rows/s**. The footprint was
846,293,272 bytes including WAL and data, about 2.08× seeded key/value
bytes. This is a seeded scale and sampled lookup result. It contains no
full-scan throughput measurement. The dataset fits in this host's RAM.

[Final-build measurements and fingerprints](../benchmarks/phase8-native/kernel-final-m1.jsonl).

## Phase 8.1 native results

The [Phase 8 binary replay](../benchmarks/phase8-1-native/phase8-replay.jsonl)
used the exact previously recorded Phase 8 binary hash. The new
[profiling and paced capture](../benchmarks/phase8-1-native/pager-m1.jsonl),
[overflow and embedded-runtime capture](../benchmarks/phase8-1-native/final-m1.jsonl),
and [optimized capture](../benchmarks/phase8-1-native/optimized-m1.jsonl)
name their own binary and source digests. Host development activity and
OS cache state were uncontrolled. Keep results tied to their captures.

| 100,000-row raw result | Phase 8 binary replay | Right-edge splits and sliced CRC |
| --- | ---: | ---: |
| Footprint / seeded logical bytes | 2.16× | 1.47× |
| Durable rows/s, 32-record batches | 6,014 | 6,809–6,919 |

The optimized raw footprint was 59,798,236 bytes. Initial profiling at
8 MiB produced uniform p95 14.9–24.6 µs over five fresh runs. The optimized
8 MiB runs recorded 4.5–9.8 µs, with materialized 100-record range p95
59.3–105.3 µs. Whole-run per-page validation and decode time fell from
1.18–1.44 seconds to 0.17–0.43 seconds. These are separately built trials,
with checksum and page-density changes both present. The 8–512 MiB
configured cache sweep used a fixed 100,000-row fixture and ran once
per budget on the pre-split build.

Native raw fixed-rate shard sweeps used 320 operations/s, 80% reads and
eight rows per write. The measured window began after creating, seeding
and warming every shard. Each short 1–32 shard cell served the offered
rate with no errors or queue refusals. On four shards, the 60-second
write p99 was 59.9 ms and the 300-second write p99 was 28.5 ms, with zero
refusals in both. The 20 ms p99 objective remains unmet under this fixture.

### Embedded document comparison

The 60-second document comparison used the Phase 7.2-style 80/20
fixture, four shards, 1,300 offered requests/s, 32 mutations per write,
and a shared runtime entry point. Each engine uses its own existing cache
configuration. The Phase 8.1 adapter serialized members of a scheduler group.

| Engine | Read QPS | Written rows/s | Write refusals | Write p99 |
| --- | ---: | ---: | ---: | ---: |
| SQLite | 1,038.8 | 8,320 | 0 | 121.6 ms |
| Native | 1,036.4 | 4,562 | 6,916 | 2,282 ms |

The original Phase 7.2 five-minute SQLite result at the same offered rate
was 8,320 rows/s, zero write refusals and 14.7 ms write p99. Concurrent
development makes the local latency comparison noisy. This run still
exhibits substantial native admission loss. Retain the existing
production backend.

### Group and shared-log screening

Eight native submitters with zero dwell averaged 4.04 transactions per
barrier in the pre-split build. Its 50 µs and 250 µs single screening
cases reached about 1,408 and 1,406 transactions/s, with 10.1 and 9.9 ms
acknowledgment p99. Those short cases do not establish a supported
sustained setting. File totals include metadata and WAL reset syncs.

For eight synthetic streams of 4 KiB records, the independent log case
completed 211–222 transactions/s with 256 barriers. Four logs with two
shards each completed 382–459 transactions/s with 128 barriers. The shared
log completed 1,147–1,372 transactions/s with 32 barriers. The benchmark
issues groups from a single caller and verifies every frame on reopen.
It excludes live shard execution, publication and checkpointing.

```sh
cargo build --locked --release --manifest-path experiments/native-storage/Cargo.toml --example native_lab --example storage_lab
lab=experiments/native-storage/target/release/examples/native_lab
runtime=experiments/native-storage/target/release/examples/storage_lab
"$lab" profile81 100000 100000 10000 2048
"$lab" paced81 4 300 320
"$lab" closed81 4 fixed-total 2
"$lab" group native 8 48 8 50
"$lab" shared81 8 8 32
"$lab" multimodel81
"$runtime" mixed runtime native 4 60 0 1300 80 uniform 32 7204
```

### Fixed-concurrency probes and optimized runtime follow-up

The optimized build separates one second of warm-up, a two-second measured
window, and drain. The fixed-total case used 32 total clients. The
fixed-per-shard case used two clients per shard. Both use the same 80/20
read/write mix and one row per transaction. These are short screens.

| Physical shards | Fixed total write TPS | Fixed total write p99 | Two clients/shard write TPS | Two clients/shard write p99 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 2,688 | 34.0 ms | 243 | 13.0 ms |
| 2 | 1,663 | 49.7 ms | 251 | 24.7 ms |
| 4 | 951 | 96.9 ms | 302 | 40.0 ms |
| 8 | 740 | 70.6 ms | 428 | 58.6 ms |
| 16 | 462 | 112.6 ms | 535 | 161.3 ms |
| 32 | 612 | 118.0 ms | 953 | 130.1 ms |

In a 20-second optimized follow-up of the embedded 1,300-request/s
document fixture, native completed 6,742 rows/s with 858 write refusals
and 1.41 s write p99. SQLite completed 8,320 rows/s with zero refusals and
20.97 ms write p99. Native still misses its runtime acceptance gate. Each
capture reports per-lane completion, drain, scheduler expiry and errors.

### Dataset larger than host RAM

A separate external-drive run stored 140,000 independent 64 KiB values.
Logical payload was 9,175,040,000 bytes, more than the M1's 8 GiB of
physical RAM. The checkpointed data file was 9,752,813,568 bytes on APFS
over an SM2322XT USB device. The 8 MiB pager reopened the file and then
materialized and verified every byte of every value in a bounded scan.
Seeding and checkpointing took 70.79 seconds. The scan took 78.65 seconds
and issued 9.77 GB of positioned reads. Peak child RSS across the case
was 22,446,080 bytes. This was one run. The irregular OS cache state
precludes a device-only latency claim.

To reproduce, set `TMPDIR` to a writable directory on a volume with at
least 14 GiB free and run `native_lab beyond81 140000`. The fixture uses
temporary files removed on normal completion.
[Raw beyond-RAM evidence](../benchmarks/phase8-1-native/beyond-ram-m1.json).

The [latest adapter capture](../benchmarks/phase8-1-native/runtime-current-m1.jsonl)
repeated the 20-second fixture after the request-order and delete-event fixes.
Native completed **7,779 written rows/s**, with **223 write refusals** and
**671 ms write p99**. SQLite completed **8,320 written rows/s**, with zero
refusals and **10.49 ms write p99**. Treat the different native captures as
separate builds and trials. This latest result still leaves the runtime
latency and acceptance gates open.

## Phase 8.2 embedded runtime group commit

The Apple M1 runs use the embedded API, authenticated requests, eight
logical partitions per physical shard, uniform seeded access, 80% point
reads, and 32 mutations per durable idempotent write. The exact replay has
one writer submitter per shard. The grouping arm has four independent
submitters per shard. The table uses in-window rows and scheduled-to-
completion p99 for successful requests, with refusals shown separately.

| Build and workload | Engine | Rows/s | Write refusals | Read p99 | Write p99 | Transactions / WAL barriers |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Phase 8.1 rerun, one submitter, 20 s | SQLite | 8,320 | 0 | 0.205 ms | 12.06 ms | — |
| Phase 8.1 rerun, one submitter, 20 s | Native | 7,376 | 475 | 6.03 ms | 738 ms | — |
| Phase 8.2 Stage A, one submitter, 20 s | SQLite | 8,320 | 0 | 0.188 ms | 11.01 ms | — |
| Phase 8.2 Stage A, one submitter, 20 s | Native | 7,518 | 375 | 22.02 ms | 738 ms | 4,825 / 4,825 |
| Phase 8.2 Stage A, four submitters, 3 s | SQLite | 8,320 | 0 | 0.164 ms | 9.44 ms | — |
| Phase 8.2 Stage A, four submitters, 3 s | Native | 8,288 | 0 | 2.49 ms | 96.47 ms | 780 / 701 |
| Phase 8.2 Stage A, four submitters, 60 s | SQLite | 8,320 | 0 | 12.58 ms | 13.11 ms | — |
| Phase 8.2 Stage A, four submitters, 60 s | Native | 7,161 | 2,154 | 75.50 ms | 2,550 ms | 13,446 / 8,756 |
| Phase 8.2 Stage A, four submitters, 300 s | Native | 7,392 | 8,562 | 54.53 ms | 1,678 ms | 69,438 / 46,471 |

Each table row used 1,300 offered requests/s on four physical shards.
The 60-second native run averaged 1.54 transactions per barrier. Its write
queue and service p99 were 1,946 ms and 285 ms respectively. These
percentiles come from separate distributions. The three-second offered-rate
sweep from 160 to 2,500 requests/s screens for saturation. Native write p99
was 8.39 ms at 600 requests/s and 16.25 ms at 800 requests/s without refusals
in those individual runs. Those short trials establish neither a sustained
capacity nor an admission target.

The 300-second native run averaged 1.49 transactions per barrier and
refused 10.98% of the 78,000 offered writes. It completed another 139
writes during drain. Write queue and service p99 were 1,544 ms and
252 ms. Read queue and service p99 were 48.23 ms and 9.96 ms, with 1,390
read refusals. WAL sync averaged 8.66 ms per successful group during
measured adapter intervals. The figures show queue saturation at this
offered load. They do not attribute individual slow reads to the pager,
checkpoints or the reactor.

SQLite uses production WAL with `synchronous=FULL` and a 512 KiB page-cache
target per connection. Native uses per-shard `sync_all` WAL barriers and
4,096 cached 4 KiB pages per shard, with separately synchronized data and
checkpoint metadata. The physical implementations and cache budgets differ.
The embedded SQLite connection does not request macOS `fullfsync`.
The captures represent a development host, where builds overlap some trials.
They use temporary files on the internal APFS volume and contain
per-shard counters, per-tenant completions, timing distributions, file sizes,
CPU time and process peak RSS. [Phase 8.1 replay](../benchmarks/phase8-2-native/before-m1.jsonl) ·
[Phase 8.2 Stage A capture](../benchmarks/phase8-2-native/after-m1.jsonl).

From the repository root, build the experimental benchmark and run the
desired suite with a new output filename. The runner fingerprints the checked
out files and executable and records the exact command for each case.

```sh
cargo build --locked --release --manifest-path experiments/native-storage/Cargo.toml --example storage_lab
binary=experiments/native-storage/target/release/examples/storage_lab
python3 scripts/benchmark_phase82.py "$binary" /tmp/relay-exact.jsonl --suite exact
python3 scripts/benchmark_phase82.py "$binary" /tmp/relay-rates.jsonl --suite rates
python3 scripts/benchmark_phase82.py "$binary" /tmp/relay-sustained.jsonl --suite sustained
python3 scripts/benchmark_phase82.py "$binary" /tmp/relay-read-only.jsonl --suite read-only
python3 scripts/benchmark_phase82.py "$binary" /tmp/relay-repeated.jsonl --suite followup --repeats 5
python3 scripts/benchmark_phase82.py "$binary" /tmp/relay-shards.jsonl --suite shards
```

## Phase 8.2 final evaluation

The runtime report reconciles every offered read and write against its in-window completion, drain, refusal, expiry or worker error. For the 1,300 requests/s fixture, 8,320 rows/s is the offered ceiling. Each native read sample has a single arrival identifier linking generator lag, harness queue, runtime dispatch, pager lookup, file I/O and decode. Each captured scheduler span belongs to one group. [Runtime report and capacity curves](../benchmarks/phase8-2-native/REPORT.md) · [Runtime instrumentation](RUNTIME_LATENCY.md)

The exact replay uses the original adaptive seed, warmed adapter and one write submitter per physical shard. The grouped runtime uses four write submitters per shard and a fresh copy of the same closed logical fixture for each process. File contents are copied, OS caches can remain warm, and each process starts new application caches. Both arms authenticate every request and persist documents, version changes, idempotency receipts and outbox events. The production SQLite comparison uses its standard WAL settings. A separate Apple device-barrier control requests and checks both SQLite full-sync pragmas. [Host metadata](../benchmarks/phase8-2-native/host.json) · [Comparison boundaries](RUNTIME_LATENCY.md)

The audited 60-second run used four shards and 1,300 offered requests/s for each arm. SQLite's production settings completed 8,320 rows/s with zero write refusals and a 9.96 ms write p99. Native completed 8,317 rows/s with zero write refusals and a 184.55 ms write p99. SQLite with the device-barrier pragmas completed 8,240 rows/s with 147 write refusals and a 704.64 ms write p99. Its VFS recorded 11,929 `SQLITE_SYNC_FULL` calls, totaling 180.45 seconds across workers. The production SQLite arm recorded 16,627 `SQLITE_SYNC_NORMAL` calls, totaling 3.33 seconds. The native page and WAL files recorded 12,193 sync calls, including checkpoints, and the native catalog recorded zero SQLite syncs. SQLite and native use different data-storage and checkpoint contracts. [Audited 60-second capture](../benchmarks/phase8-2-native/final-audited-runtime.jsonl) · [Sync measurement boundaries](../benchmarks/phase8-2-native/sqlite-sync/README.md)

A second one-minute pair used SQLite's device-barrier settings at lower host load. Both engines recorded zero refusals. SQLite reached 8,314 rows/s and 96.47 ms write p99. Native reached 8,317 rows/s and 167.77 ms write p99. Read p99 was 6.82 ms for SQLite and 2.23 ms for native. The two device-barrier comparisons gave different write latency rankings at this offered load. [Device-barrier repeat](../benchmarks/phase8-2-native/final-barrier-control.jsonl)

The final 60-second curve covers 160 to 2,500 requests/s. At 1,600, native completed 10,232 rows/s with zero refusals and a 176 ms write p99. At 2,000, native delivered 12,268 rows/s with 894 write refusals and 436 ms write p99. At 2,500, it delivered 12,640 rows/s with 6,161 write refusals and 470 ms write p99. SQLite delivered 16,000 rows/s at 2,500 with zero write refusals, 57 read refusals and 6.55 ms write p99. Peak write throughput alone would place the visible saturation point above the latency-qualified range. The paired 800 requests/s soak showed stable native backlog and zero refusals, with 143 ms write p99. [Sixty-second rate sweep](../benchmarks/phase8-2-native/final-sustained-rates.jsonl) · [Refinement](../benchmarks/phase8-2-native/final-refine.jsonl) · [Ten-minute comparison](../benchmarks/phase8-2-native/final-soak.jsonl)

### Reproducing the captures

The archived input patches extend commit `0c347461b7bfc3ede6881c7b88ca47fcc4dfe088`. In a new checkout of that commit, apply the corresponding patch with `gzip -dc /path/to/PATCH.gz | git apply`. The baseline uses the original commit. The short exact screen uses `screen.patch.gz`, and the capacity screens use `capacity.patch.gz`. The initial 60/300-second `final-sustained` comparison uses `final.patch.gz`. Later qualification and audited runs use `audited.patch.gz`. Each runtime JSONL header records the build-input hashes, executable SHA-256, host load and compiler. Each completed case includes the exact binary arguments. [Capture fingerprints](../benchmarks/phase8-2-native/source/manifest.json)

Build the example as above. From the repository root, these commands run the primary comparisons and their controls. The runner requires a fresh output path for every capture.

```sh
export RELAY_BENCH_FIXTURES="$(mktemp -d)"
results="$(mktemp -d)"
binary=experiments/native-storage/target/release/examples/storage_lab
for suite in audited-runtime audited-sustained refine soak sustained-rates barrier-control best-shard exact; do
    python3 scripts/benchmark_phase82.py "$binary" "$results/final-$suite.jsonl" --suite "$suite"
done
python3 scripts/benchmark_phase82.py "$binary" "$results/final-qualification.jsonl" --suite qualification --repeats 5
for suite in rates read-only reader-phases shards fixed-total fixed-shard; do
    python3 scripts/benchmark_phase82.py "$binary" "$results/capacity-$suite.jsonl" --suite "$suite"
done
```

The fixed-total screen keeps 32 clients across the shard set. The fixed-shard screen uses two clients per physical shard. The fixed-offer screen keeps 1,300 scheduled requests/s across all shards. The separate shared-WAL experiment varies the number of physical durability domains. [Shared-WAL and large-value reproduction](../benchmarks/phase8-2-native/durability/README.md) · [Voice trials](VOICE_PARITY.md) · [Graph and vector trials](MULTIMODEL_READINESS.md)

Eight shards ranked first in the three-second native fixed-load screen by write acceptance and the combined read/write latency targets. At 60 seconds, the eight-shard native run completed 8,314 rows/s with zero refusals, 12 writes during drain and 201 ms write p99. The four-shard run on the same executable completed 8,317 rows/s with zero refusals, five writes during drain and 185 ms write p99. The eight-shard run grouped 1.15 writes per durability barrier, compared with 1.32 on four shards. Peak process RSS was 233.5 MiB on eight shards and 108.1 MiB on four. At 600 seconds and 1,300 requests/s, eight native shards reached 8,319.6 rows/s with zero refusals, seven writes during drain, 1.70 ms read p99, 201 ms write p99 and 640.56 MiB peak RSS. The median number of outstanding writes stayed at six in the first and last quarters. The configuration still misses the write-latency objective. [Eight-shard comparison](../benchmarks/phase8-2-native/final-best-shard.jsonl) · [Four-shard capture](../benchmarks/phase8-2-native/final-audited-runtime.jsonl)

## Phase 8.3 integrated shared durability

The embedded runtime harness compares production SQLite, the stronger SQLite device-barrier profile, and native independent, explicitly grouped and global WALs. Document arms use the same tenant and partition distribution, authentication, 80/20 operation mix, 32-mutation writes, idempotency and durable events. The harness uses equal logical seed inventories and copies each closed fixture into a fresh root. The macOS allocator and child process samplers record their own timestamps. Metadata records load, source-file hashes, executable hash and exact parameters. Measurements taken under high unrelated host load are flagged. [Runtime results and curves](../benchmarks/phase8-3-native/report.md) · [Darwin probe](DURABILITY_CONTRACTS.md) · [Host metadata](../benchmarks/phase8-3-native/host.json)

Apply the archived source patch to a new checkout of commit `0c347461b7bfc3ede6881c7b88ca47fcc4dfe088` for the fingerprinted runtime capture. The patch includes the Phase 8.2 prerequisite changes. After the dwell screen, apply the runner delta for subsequent suites. It selects the 1 ms dwell for the eight-shard long soak and leaves the executable unchanged. Use separate output paths for each suite. Use `--resume` with the same suite, repeat count and executable to resume a partial capture. [Archived source](../benchmarks/phase8-3-native/runtime-source.patch.gz) · [Runner delta](../benchmarks/phase8-3-native/runtime-runner-after-dwell.patch)

```sh
cargo build --offline --locked --release --manifest-path experiments/native-storage/Cargo.toml --example storage_lab
results="$(mktemp -d)"
binary=experiments/native-storage/target/release/examples/storage_lab
python3 scripts/benchmark_phase83.py "$binary" "$results/headline.jsonl" --fixtures "$results/fixtures" --suite headline --repeats 2
python3 scripts/benchmark_phase83.py "$binary" "$results/dwell.jsonl" --fixtures "$results/fixtures" --suite dwell
# Apply the archived runner delta here.
# Prepare the 32-shard global fixture in "$results/fixtures" with the separate helper before `shards`.
for suite in checkpoint qualification long-soak shards fixed-total fixed-per-shard soak rates refine; do
    python3 scripts/benchmark_phase83.py "$binary" "$results/$suite.jsonl" --fixtures "$results/fixtures" --suite "$suite"
done
python3 scripts/report_phase83.py --input "$results"
```

The same-host Phase 8.2 replay uses a separate checkout of the same base with the audited Phase 8.2 source patch applied. Build `storage_lab` with the release command above, then run `RELAY_BENCH_FIXTURES="$results/phase82-fixtures" python3 scripts/benchmark_phase82.py "$binary" "$results/phase82-qualification-replay.jsonl" --suite qualification --repeats 5`. Use the Phase 8.2 executable for this command. The executable digest matches the original Phase 8.2 audited capture. [Phase 8.2 source manifest](../benchmarks/phase8-2-native/source/manifest.json) · [Audited source patch](../benchmarks/phase8-2-native/source/audited.patch.gz)

Shard sweeps measure fixed total offered rate, a fixed total cap on write submitters, and fixed per-shard submitters with offered rate proportional to the shard count. In all cases the load is open-loop. Each active shard has a bounded API writer queue with one writer, separate document and memory readers, and one native committer. The writer releases the queue lock before submitting a batch and waits for per-request replies. The committer orders preparation, publication and checkpoints and can block waiting for a domain barrier. Sending these blocking operations to a common executor could exhaust slots with one domain's barriers or checkpoints. A shared pool would need to suspend those waits without occupying a worker and preserve exclusive order within each shard through publication. Phase 8.3 keeps dedicated shard workers and shares synchronization by domain. [API writer](../../crates/relay-core/src/write_worker.rs) · [Kernel committer](../../crates/relay-storage-native/src/engine.rs) · [Domain coordinator](../../crates/relay-storage-native/src/shared_wal/domain.rs)

In the five-second global-WAL screen at 1,300 requests/s and 32 total write submitters, raising the shard count from four to 32 increased maximum sampled process threads from 61 to 201 and total process context switches from 44,248 to 54,145. Process CPU time was 2.11 and 1.91 seconds, and write p99 was 192.94 and 37.75 ms, with zero queue refusals in both windows. Thread counts include the load generator and CPU and context switches include setup and drain. The screen measures the current topology with all shard-count effects combined. [Fixed-total capture](../benchmarks/phase8-3-native/fixed-total.jsonl)

Preparing the original 32-shard global seed hit retryable overload before measurement. The diagnostic seed recorded 536.82 MB of retained WAL against its 512 MiB cap. A separate fixture helper checkpointed each completed shard and retried the refused work. It reopened the database and verified all 262,144 records and every shard frontier through the authenticated runtime before publishing the closed fixture. The measured runs used the original executable and preserve the setup failure and restart in the raw file. The current harness checkpoints each completed shared shard and retries typed setup overloads with bounded backoff. [Fixture preparation evidence and reproduction](../benchmarks/phase8-3-native/fixture-repair/README.md)

The four component-profile cases use a separately fingerprinted executable with classified reservations. Apply the component-profile source patch to the same base in its own checkout and build the storage lab there. Run `--suite component-profile` with its own output. The component profile and long soak provide memory evidence at two cache sizes and on four and eight shards. [Component source patch](../benchmarks/phase8-3-native/component-profile-source.patch.gz) · [Memory results](RUNTIME_MEMORY_PROFILE.md)

The mixed voice and model fixture captures database-service latency during declared-index updates, graph and exact-vector traffic and explicit checkpoints. Media transport and provider inference are outside those embedded measurements. [Mixed workload reproduction](../benchmarks/phase8-3-native/VOICE_MODEL_INTERFERENCE.md)

The device readouts are host-wide. The two one-second samples after the first `iostat` cumulative row showed 159 and 129 MB/s on the internal disk during benchmark activity. Other processes contribute to these rates. The measured SQLite and native counters describe I/O issued at their VFS boundaries. [Ambient device counter sample](../benchmarks/phase8-3-native/ambient-io.txt)

The latency and memory follow-up uses the same authenticated document workload. It records exact write counts at or above 50 ms, a physical shared commit-sync histogram, generator lag, and allocator and process-memory time series. Benchmarks use archived source inputs for the prior implementation, staging changes, background checkpoint screens and sustained reruns. [Follow-up commands and fingerprints](../benchmarks/phase8-3-native/followup/README.md) · [Follow-up report](../benchmarks/phase8-3-native/followup/report.md)

## Phase 8.4 low-amplification persistence

The four-shard reference replays the Phase 8.3 delivery, then tests production SQLite, SQLite with device barriers and the incremental native changes on the same authenticated document workload. The native comparisons start with full-page WAL and add dirty-page coalescing, bounded producer-side envelope preparation, compact envelopes and packed events. Varied payloads and overflow values screen the compression behavior independently of the repeated-string fixture. Rate and shard screens explore service limits. Three 20-minute repeats and the two-hour overwrite run qualify the selected profile. [Raw evidence and reproduction](../benchmarks/phase8-4-native/README.md) · [Performance and retention tables](../benchmarks/phase8-4-native/report.md)

Application benchmarks measure durable voice turns, concurrent overflow and model ingestion, historical preferences, bounded product traversal, exact filtered search, durable replay and context assembly. The SQLite voice-only runs measure the supported common operations. [Multi-model captures](MULTIMODEL_BENCHMARKS.md)

## Phase 8.5 final qualification

Three 20-minute windows using the 64-slot bounded read harness sustained approximately 8,320 written rows/s with zero refusals, expiries or worker errors. The separate 32-slot two-hour run measured latency and stable late-window resident memory, with 355 total refusals. The final report includes the individual latency and memory results, source fingerprints, compression and retrieval controls, and regression checks. [Final qualification](../benchmarks/phase8-5-native/report.md) · [Reproduction](../benchmarks/phase8-5-native/README.md)
