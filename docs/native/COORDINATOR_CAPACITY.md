# Shared WAL coordinator capacity

The four-shard Phase 8.3 repeat processed 310,864 transactions in 197,572 barriers at 1,300 offered requests/s. A commit barrier spent 5.26 ms on average synchronizing the active segment. Across the 1,200-second workload, serialized commit synchronization alone occupied 86.5% of the single coordinator's wall time. Framing took 17.28 s, positioned append 23.89 s and rotation 12.25 s. The second repeat logged 1,039.37 s of physical sync across 200,170 barriers and 311,139 transactions. Only two barriers in the first repeat exceeded 50 ms, while write queue p99 reached 150.99 ms and end-to-end write p99 reached 209.72 ms. The aggregate backlog can grow even while individual barriers are far shorter than the request SLO. [Repeat 1](../benchmarks/phase8-3-native/followup/settled-repeat.jsonl) · [Repeat 2](../benchmarks/phase8-3-native/followup/steady-repeat.jsonl)

At 260 offered writes/s, reaching 75% physical-sync occupancy at the observed mean barrier duration would require at least 1.82 logical transactions per barrier. A 65% occupancy would require at least 2.10. Holding the first repeat's barrier rate instead would require mean sync times of 4.56 or 3.95 ms, respectively. These are arithmetic bounds for physical sync alone. Serialized appends, framing and inventory updates also consume coordinator time. About 63% of barriers in repeat one contained a single shard submission, and the full run averaged 1.57 logical transactions per barrier. [Raw group sizes](../benchmarks/phase8-3-native/followup/settled-repeat.jsonl)

| Approximately five-second windows | Repeat 1 | Repeat 2 |
| --- | ---: | ---: |
| Windows | 239 | 239 |
| Physical sync occupancy p50 | 86.9% | 86.8% |
| Physical sync occupancy p95 | 89.4% | 89.5% |
| Physical sync occupancy p99 | 89.9% | 90.2% |
| Peak writes outstanding in sampled windows | 143 | 142 |
| Pearson correlation of peak writes outstanding with mean sync ms per barrier | 0.724 | 0.779 |
| Pearson correlation with WAL bytes per barrier | 0.622 | 0.675 |
| Pearson correlation with transactions per barrier | 0.630 | 0.680 |
| Pearson correlation with dirty pages at window end | 0.379 | 0.502 |
| Pearson correlation with checkpoint data and metadata sync ms | 0.111 | 0.063 |
| Pearson correlation with segment rotation ms | 0.105 | 0.146 |
| Pearson correlation with process context switch rate | 0.049 | −0.097 |
| Pearson correlation with completed writes per second | −0.764 | −0.768 |

At 660.6–665.6 s in repeat one, 143 writes were outstanding at a second boundary, mean sync was 8.42 ms, and the coordinator spent 82.8% of the window synchronizing commit barriers. At 665.7–670.7 s in repeat two, the analogous values were 142 writes, 9.21 ms and 83.8%. Physical sync occupancy can fall during backlog growth as the system completes fewer barriers per second. Mean sync time per completed barrier tracks backlog more closely than the total occupancy does. Bigger groups can take longer to synchronize and can also be a consequence of backlog. The sampled checkpoint and context switch totals are coarse correlations. An individual sync can straddle a window boundary and is counted when it completes. These captures have no per-window write p99 or direct kernel scheduler attribution. [Derived baseline windows](../benchmarks/phase8-4-native/baseline-coordinator-windows.jsonl) · [Reproduction script](../benchmarks/phase8-4-native/coordinator_windows.py)

Run the analysis from the repository root.

```sh
python3 docs/benchmarks/phase8-4-native/coordinator_windows.py \
  docs/benchmarks/phase8-3-native/followup/settled-repeat.jsonl \
  docs/benchmarks/phase8-3-native/followup/steady-repeat.jsonl \
  --include-windows
```

## Timing boundaries

| Counter | Meaning |
| --- | --- |
| `queue_to_formation_ns`, `queue_wait_ns` | Sum across submissions from queue entry to coordinator consumption and to barrier dispatch, respectively |
| `dwell_ns`, `group_wait_ns` | Coordinator time forming commit groups and the portion explicitly waiting for another eligible submission |
| `envelope_prepare_ns` | Producer time computing optional compact payloads and their checksums, summed across shard committers |
| `prepare_ns`, `transaction_stage_ns`, `wal_serialize_ns` | Callback, conditional/tree staging, and native WAL serialization time grouped by shard |
| `coordinator_idle_ns`, `coordinator_busy_ns` | Coordinator wall-clock time waiting for the first request and executing physical commits or checkpoint notices, respectively |
| `framing_ns`, `append_ns`, `sync_ns` | Serialized shared frame assembly, positioned append and successful physical commit synchronization inside coordinator execution |
| `segment_rotation_ns`, `manifest_persist_ns`, `checkpoint_ns` | Inventory/rotation, durable manifest updates and checkpoint notice handling. Manifest timing can be inside rotation or checkpoint notice handling |
| `coordinator_release_ns`, `publish_ns` | Coordinator sends the barrier outcome and each shard then publishes its root |
| `pending_submissions`, `pending_payload_bytes`, `preparing_envelopes` | Current group pipeline occupancy at the sampled boundary |

Thread sums can exceed elapsed wall time. The domain's exclusive sync counter and inclusive busy counter should be plotted separately. The difference between them includes framing, appends, rotation, manifest persistence, checkpoint notices and reply delivery. Use cumulative counter deltas with each sample's real elapsed time when comparing runs. [Pipeline boundaries](DURABILITY_PIPELINING.md)

## Phase 8.4 stage screen

Each arm offered 1,300 requests/s over 60 seconds on four shards, with a 1 ms dwell, 64 MiB segments, a 48 MiB checkpoint threshold and the same deterministic document workload. Successive native arms enable dirty-page coalescing, producer-side envelope preparation, compact WAL envelopes and compact event encoding. Every arm completed 15,600 write transactions including drain. Stage times use the baseline and drained counter snapshots and occupancy divides by the nominal 60 seconds. The producer column sums time across shard threads. [Raw screen](../benchmarks/phase8-4-native/screen.jsonl) · [Capture report](../benchmarks/phase8-4-native/report.md)

| Profile | Commit sync s | Coordinator busy s | Framing s | Positioned append s | Collect wait s | First-request idle s | Producer preparation s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Native full-page | 51.98 | 55.01 | 0.979 | 1.392 | 2.238 | 2.865 | 0.00 |
| Native coalesced | 51.19 | 54.71 | 1.320 | 1.553 | 2.493 | 2.912 | 0.00 |
| Native pipeline | 51.45 | 53.79 | 0.084 | 1.638 | 3.140 | 3.179 | 1.01 |
| Native compact | 51.88 | 53.15 | 0.019 | 1.059 | 2.972 | 3.996 | 4.38 |
| Native compact + compact events | 52.98 | 54.13 | 0.019 | 0.951 | 3.201 | 2.798 | 4.14 |

| Profile | WAL MiB | Barriers | Transactions/barrier | Single-shard barriers | Mean sync ms | Write queue p99 ms | End-to-end write p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Native full-page | 1,639.3 | 10,059 | 1.55 | 62.1% | 5.17 | 4.06 | 50.33 |
| Native coalesced | 1,639.3 | 10,447 | 1.49 | 64.4% | 4.90 | 1.51 | 37.75 |
| Native pipeline | 1,639.3 | 10,894 | 1.43 | 67.9% | 4.72 | 1.31 | 33.55 |
| Native compact | 222.0 | 10,607 | 1.47 | 67.7% | 4.89 | 209.72 | 268.44 |
| Native compact + compact events | 209.0 | 11,531 | 1.35 | 72.3% | 4.59 | 0.79 | 29.36 |

The compact WAL arm reduced physical WAL bytes by 86.5% relative to the full-page arm while recording 86.5% physical sync occupancy. Its first five seconds contained a sample of 81 writes outstanding and averaged 6.08 ms per barrier. The compact WAL and events arm had zero refusals and a 29.36 ms write p99, with physical sync still occupying 88.3% of the run. The pipeline arm's entire framing stage occupied 0.14% of its run, and each compact arm's occupied about 0.032%. Eliminating all compact framing, including the payload copy, could only remove that measured portion of serialized execution directly. Vectored append would still issue the barrier and would require correct partial-transfer handling across headers and payloads. Host load and observed latency varied across arms. One screen measures stage costs and selects follow-up candidates. Sustained comparisons require repeated trials. [Raw screen](../benchmarks/phase8-4-native/screen.jsonl) · [Rolling-window analysis](../benchmarks/phase8-4-native/coordinator_windows.py)

### Group formation experiment

At the compact WAL arm's observed 4.89 ms mean sync time, a 75% physical sync occupancy requires roughly 153 barriers/s or 1.70 logical transactions/barrier at 260 writes/s. The compact WAL arm completed 177 barriers/s. At the same mean sync time, the grouping policy would need to avoid roughly 1,400 barriers over 60 seconds, a count equivalent to about one fifth of its singleton barriers. The compact WAL and events arm requires roughly the same proportion, with a target of 163 barriers/s against the 192 observed. Grouping is worth testing if enough independent submissions arrive within a useful window.

The coordinator now records `singleton_dispatches_observed` and `singleton_arrival_histogram`. It keeps the preceding non-voice singleton's dispatch time, shard and framed size. When the next commit group forms, it records the earliest request in that group which was queued after the singleton dispatched, belongs to a different shard, carries non-voice priority and fits within the shared byte target. The exclusive bins have inclusive upper bounds of 250, 500 and 1,000 μs. Each observed singleton contributes to at most one bin. The group at the end of a trace remains unobserved until another commit group forms. [Coordinator instrumentation](../../crates/relay-storage-native/src/shared_wal/domain.rs)

The count is an optimistic ceiling for eligible arrivals in the immediate next group under this filter. An arrival can be outside the original group's dwell deadline, separated by a checkpoint or affected by host scheduling. Moving it may leave the next group's barrier necessary for its other members. Voice requests and larger groups retain their actual dispatch behavior. A high enough measured match count would justify screening an opt-in policy that collects briefly while another eligible shard is preparing, capped by the oldest request's deadline and with immediate voice dispatch. The physical append and synchronization would remain ordered. Compare on the same fixture with alternating run order and matched barrier mode. Keep the policy only if transactions per barrier increase, coordinator headroom improves and queue and end-to-end tails hold under sustained load. [Current grouping contract](DURABILITY_PIPELINING.md)

The first 20-minute compact WAL and events run observed eligible arrivals within 1 ms for 29.44% of measured singleton dispatches. It recorded 58.72 ms write p99 and 85.88% physical sync occupancy. The opt-in `PHASE84_ADAPTIVE_GROUPS=1` test observes exclusive physical sync in windows of at least 500 ms at successive commit-group boundaries. It activates at 78% and deactivates below 70%. While active, it extends the original non-voice singleton's absolute deadline by up to 1 ms, within the existing 5 ms hard cap. A request already past the extended deadline can dispatch immediately. Collection stops waiting when two requests can share a barrier or when a voice request joins. The reference arm keeps its original 1 ms deadline. The new counters report activations and the count and duration of waits past the original deadline. [20-minute capture](../benchmarks/phase8-4-native/qualification-pre-reservation.jsonl)

| Corrected build, alternating 60-second trials | Transactions / barrier | Commit sync occupancy | Coordinator busy | Write queue p99 | Write p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Fixed, trial 1 | 1.35 | 87.18% | 89.09% | 1.38 ms | 31.46 ms |
| Adaptive, trial 1 | 1.50 | 82.97% | 84.72% | 285.21 ms | 335.54 ms |
| Adaptive, trial 2 | 1.48 | 82.44% | 84.16% | 100.66 ms | 167.77 ms |
| Fixed, trial 2 | 1.46 | 89.56% | 91.40% | 0.98 ms | 35.65 ms |

The adaptive arms issued 126–1,179 fewer barriers than their paired controls but had worse end-to-end and queue latency in both trials. The fixed arm in trial two completed without losses at 2.75 ms read p99. The other fixed window refused four reads and had 4.19 ms read p99. The phase selected the fixed grouping policy for sustained qualification, and adaptive grouping remains an opt-in research arm. Lower mean coordinator occupancy in this screen was insufficient to control the write queue tail. [Raw grouping screen](../benchmarks/phase8-4-native/grouping.jsonl) · [Checkpoint pressure attribution](CHECKPOINT_AMPLIFICATION.md)

## Corrected sustained capacity

All three corrected 20-minute trials used the same executable, four physical shards, 1,300 offered operations/s and fixed 1 ms group formation. Each offered 312,000 logical writes. Counts use the window start and drained samples. Occupancy uses the nominal 1,200-second window. Rolling statistics use 239 intervals of about five seconds per trial. [Raw qualification capture](../benchmarks/phase8-4-native/qualification.jsonl) · [Derived window evidence](../benchmarks/phase8-5-native/capacity-qualification.jsonl)

| Metric | Trial 1 | Trial 2 | Trial 3 |
| --- | ---: | ---: | ---: |
| Completed logical writes | 312,000 | 312,000 | 311,999 |
| Physical commit barriers | 217,634 | 221,840 | 216,574 |
| Shard submissions | 290,791 | 292,114 | 288,437 |
| Logical writes per shard submission | 1.073 | 1.068 | 1.082 |
| Shard submissions per physical barrier | 1.336 | 1.317 | 1.332 |
| Logical writes per physical barrier | 1.434 | 1.406 | 1.441 |
| Single-shard barriers | 67.43% | 69.19% | 68.03% |
| Mean physical commit sync | 4.86 ms | 4.60 ms | 4.83 ms |
| Physical sync p99 histogram interval | (8, 12] ms | (8, 12] ms | (8, 12] ms |
| Physical syncs strictly over 50 ms | 3 | 6 | 6 |
| Mean submission-to-dispatch wait | 2.42 ms | 2.15 ms | 2.42 ms |
| Mean actual group dwell | 0.27 ms | 0.29 ms | 0.26 ms |
| Mean coordinator release time per barrier | 6.55 µs | 8.91 µs | 9.00 µs |
| Mean shard publication time per logical write | 16.18 µs | 23.19 µs | 19.94 µs |
| Whole-window physical sync occupancy | 88.19% | 85.12% | 87.09% |
| Whole-window coordinator busy occupancy | 90.12% | 87.72% | 89.93% |
| Rolling physical sync occupancy p50 / p95 / p99 | 88.0% / 91.6% / 93.7% | 84.6% / 90.1% / 92.2% | 87.1% / 90.0% / 92.9% |
| Rolling coordinator busy occupancy p50 / p95 / p99 | 90.0% / 93.5% / 94.9% | 87.2% / 92.2% / 94.3% | 89.9% / 92.7% / 95.4% |
| Peak writes outstanding in complete sampled intervals | 73 | 28 | 119 |

Physical sync consumed 96.8–97.9% of serialized busy time. Using all observed busy time as a denominator gives 288.5, 296.4 and 289.1 logical writes per busy second against 260 writes offered each second. These quotients assume the measured group and service mix, including concurrent reads. They give an arithmetic margin of 28.5–36.4 writes/s before preserving group collection and meeting response-time targets. A saturation test is needed for a sustainable capacity limit. End-to-end write p99 was 54.53, 54.53 and 65.01 ms, with at most six individual barriers over 50 ms in each trial. A request can wait before its own covering barrier and encounter preparation, writeback, publication and runtime scheduling on the same path. The raw telemetry has whole-window latency histograms and sampled stage aggregates. Attribution to individual late writes requires timestamped request spans. [Stage ownership](DURABILITY_PIPELINING.md) · [Qualification report](../benchmarks/phase8-4-native/report.md)

At the measured mean sync durations, 1.8 logical writes per barrier would put physical sync occupancy at 70.2%, 66.5% and 69.7% if the durations stayed constant. It would require eliminating at least 44,301, 48,507 and 43,242 barriers, corresponding to 30.2%, 31.6% and 29.4% of the observed singleton counts. At 2.0 writes per barrier the arithmetic rises to 61,634, 65,840 and 60,575 avoided barriers, or 42.0%, 42.9% and 41.1% of observed singletons. Under the current arrangement, the next group included an eligible distinct-shard submission within 1 ms for 37.57%, 29.72% and 33.27% of observed singleton dispatches. Those counts are optimistic opportunities for cross-shard pairing. Some arrivals already exceed the original dwell deadline and some still leave a following barrier necessary. A change in group width can also change the mean sync duration. [Derived grouping estimates](../benchmarks/phase8-5-native/capacity-qualification.jsonl)

### Trial 3 rotation outlier

The 395.348–400.351 s telemetry interval contained one 477.84 ms segment rotation and the trial's deepest write backlog, 119 at a second boundary. The domain recorded 25.59 ms in manifest persistence, one manifest-file sync, two directory syncs and one reclaimed segment during that interval. The segment file sync delta was 803, equal to the 803 successful physical barriers in the interval. Rotation timing covers successor worker join or inline creation, opening and validating the segment, manifest publication, reclaiming covered files and any scheduling delay. The remaining approximately 452 ms lies outside the measured manifest span. The counters cannot separate successor readiness or wait, open and validation, covered-file unlink, final directory sync, and OS scheduling. Capture substep durations before changing rotation policy. [Derived rotation counters](../benchmarks/phase8-5-native/capacity-qualification.jsonl) · [Rotation path](../../crates/relay-storage-native/src/shared_wal/domain.rs)

Rotation duration had a 0.858 Pearson correlation with rolling peak write backlog in trial 3. Omitting the two deepest-backlog intervals drops it to 0.115 and raises the mean physical sync correlation from 0.322 to 0.711. The 477.84 ms event accounted for 22.1% of the trial's total 2.17 s across 72 completed rotations. The backlog was 119 at workload second 398 and returned to two at the next boundary. A 477.84 ms operation intersects at most two adjacent admission-second bins. Across the entire trial the highest sum of prior outstanding writes and admissions in any two adjacent bins was 639. The derivation reconstructs admission counts from successful completions and the change in outstanding writes, with zero worker errors. Even if every one of those directly overlapping writes crossed 50 ms because of the rotation, the 639 would fall short of the 1,336 late completions beyond the 3,119 allowed. The raw capture cannot isolate indirect effects after rotation. Trials 1 and 2 independently exceeded their late-completion allowances by 388 and 338. [Raw counts and histograms](../benchmarks/phase8-4-native/qualification.jsonl) · [Subsecond overlap bound](../benchmarks/phase8-5-native/capacity-qualification.jsonl)

### Remaining foreground pressure

Data files accounted for 70.62–70.64% of WAL-plus-data-file writes. Pressure writeback issued about 2.19 million page writes in each trial, approximately 76.8% of data-file bytes at 4 KiB per page. Checkpoints wrote approximately 660,000 dirty pages and 664 freelist pages per trial. The cache retired 4.27–4.29 million dirty images before writeback, indicating that current coalescing already avoids many data-file writes. These counters cannot determine how often pressure writes one page generation shortly before its retirement. The Pearson correlation of rolling peak write backlog with pressure page count ranged from −0.077 to −0.054. Pressure time per page had correlations of 0.371, 0.408 and 0.192, compared with 0.586, 0.746 and 0.322 for mean physical sync time per barrier. Removing the two deepest-backlog windows in each trial yielded mean sync correlations of 0.618, 0.706 and 0.711. These observations describe concurrent conditions across shards. A material checkpoint change needs page lifetimes and reuse measured across actual pressure writebacks, plus validation against checkpoint-frontier and dirty-cache limits. [Derived pressure evidence](../benchmarks/phase8-5-native/capacity-qualification.jsonl) · [Pressure writeback safety](CHECKPOINT_AMPLIFICATION.md)

### When depth two is justified

The runtime's single ordered document writer selects a bounded batch and calls the native adapter synchronously. The shard's ordered committer stages local members against their successful predecessors, then submits the envelope and waits for the shared durability reply before publishing roots and moving to the next group. The current overlap comes from independent shards preparing while the coordinator persists another group. An extra channel slot alone would leave both existing producer waits in place. [Runtime writer](../../crates/relay-core/src/write_worker.rs) · [Ordered shard committer](../../crates/relay-storage-native/src/engine.rs) · [Shared WAL submit and wait](../../crates/relay-storage-native/src/shared_wal/domain.rs)

The current group builder relies on there being one outstanding envelope per shard. It assigns each selected entry the shard's next sequence from the committed frontier. If it received two entries for one shard in one group, the append validator would reject the duplicate sequence and the coordinator would fail the domain. The local WAL view also advances its byte offset only after the blocking reply. A depth-two experiment would need a separate bounded preparation stage with explicit predecessor dependencies, one currently eligible envelope per shard, and release or discard of speculative pages based on the earlier covering outcome. Any change that allows both staged envelopes to become eligible in one physical group would first require an ordered per-shard reservation and sequence assignment distinct from the current mechanism. [Shared WAL sequence validator](../../crates/relay-storage-native/src/shared_wal.rs) · [Coordinator execution](../../crates/relay-storage-native/src/shared_wal/domain.rs)

The trials had 236, 236 and 238 of 239 working-set snapshots with an empty kernel-local request queue across all four shards. No sample observed a nonempty kernel-local queue and staged WAL together on the same shard. The domain usually had one or two pending submissions, a gauge that includes submissions executing in the barrier. Snapshot intervals are much longer than the typical commit service time, and the kernel-local queue excludes work waiting behind the upstream runtime writer. The available evidence leaves same-shard capacity lost to the depth limit unquantified and supports retaining depth one for qualification. A focused diagnostic should correlate per-shard upstream eligibility, local stage readiness, the wait for the current covering barrier, and cross-shard group opportunities on one monotonic clock. This establishes whether the same shard repeatedly has independent, runnable work that could improve a subsequent group under the existing deadline and byte bounds. [Derived snapshot counts](../benchmarks/phase8-5-native/capacity-qualification.jsonl) · [Existing preparation and failure contract](DURABILITY_PIPELINING.md)

Run the additional derivation from the repository root. It emits rows for completed captures and ignores a partial trailing line from an active run. The named capture preserves the full source-file manifest and executable hash. Each derived row includes the exact raw header and case-line SHA-256 fingerprints. [Derivation script](../benchmarks/phase8-5-native/capacity.py)

```sh
PYTHONDONTWRITEBYTECODE=1 python3 docs/benchmarks/phase8-5-native/capacity.py \
  docs/benchmarks/phase8-4-native/qualification.jsonl --include-windows \
  > docs/benchmarks/phase8-5-native/capacity-qualification.jsonl
```

## Offered-load screen

The corrected compact candidate completed all scheduled requests after drain at 1,300, 1,600 and 2,000 offered requests/s in the 15-second rate screens. Logical transactions per physical barrier rose from 1.41 to 1.60 and 1.96 across those windows. Serialized busy time divided by the offered window rose from 89.9% to 93.5% and 96.9%. At 2,500 requests/s, groups averaged 2.27 logical transactions, read/write refusals reached 213/18, and write p99 reached 209.72 ms. Each load has one short observation for this profile. These measurements show the existing coordinator can group around two transactions with deeper demand and also show the associated loss of service headroom. The 20-minute repeats remain the basis for the reference-rate verdict. [Raw rate sweep](../benchmarks/phase8-4-native/rates.jsonl) · [Window and drain metrics](../benchmarks/phase8-4-native/report.md)

## Continuous two-hour run

The duration-corrected four-shard run acknowledged 1,871,905 writes under 1,374,402 physical barriers, or 1.36 writes per barrier. Mean commit sync was 4.51 ms. Sync occupied 86.01% of the 7,200-second window and serialized coordinator work occupied 88.13%. Across 1,438 rolling intervals, coordinator busy occupancy was 87.69% at the median, 91.37% at p95 and 96.90% at p99. The sync p99 bucket was (8, 12] ms. Ten syncs took more than 50 ms and 13,462 successful end-to-end writes reached that threshold. Median outstanding writes were two in each half-hour, with a peak of 128. The latency aggregate passed while the zero-refusal and 65–75% headroom objectives remained open. [Soak timings and correlation](../benchmarks/phase8-5-native/capacity-soak.jsonl) · [Raw observations](../benchmarks/phase8-4-native/soak-duration-corrected.jsonl)
