# Phase 8.3 latency and memory follow-up

The fixture remains the authenticated embedded workload at 1,300 requests/s, 80% reads, 32 mutations per write and seed 7204. Reopened children copy closed fixture data. The native arms preserve receipt and outbox persistence, checksums and barrier-before-ack. SQLite uses its production profile or the separate Apple device-barrier control. The development host is an Apple M1 Pro with APFS and uncontrolled OS caches and ambient load.

The timing harness counts exact successful acknowledgements at or above 50 ms, including drain. Its p99 histograms preserve the scheduled-to-completion boundary. Generator lag, harness queueing and worker service have separate histograms. The shared WAL's physical commit-sync histogram excludes rotation, manifest and data-file barriers. [Results and raw captures](report.md)

## Reproduction

Use a disposable checkout at `0c347461b7bfc3ede6881c7b88ca47fcc4dfe088`. The source patches describe the captured binaries, and each raw capture records source and binary SHA-256 hashes. Apply the matching patch with `gzip -dc <patch> | git apply`, then build and run from that checkout. Use a separate checkout for each patch.

```sh
cargo build --locked --offline --release --manifest-path experiments/native-storage/Cargo.toml --example storage_lab
lab=experiments/native-storage/target/release/examples/storage_lab
results="$(mktemp -d)"
python3 scripts/benchmark_phase83.py "$lab" "$results/initial-tuning.jsonl" \
  --fixtures "$results/fixtures" --suite p99-tuning --sample-interval 1
```

The initial tuning sweep uses the [previous native implementation with tuning controls](tuning-source.patch.gz). Use the [candidate patch](candidate-source.patch.gz) and `--suite p99-screen` for the 30-second candidate windows. The historical Phase 8.3 report retains the original 300-, 600- and 1,200-second measurements. [Historical measurements](../report.md)

The [larger checkpoint threshold screen](checkpoints-source.patch.gz) uses `--suite p99-checkpoints`. The per-shard hard WAL limit is 64 MiB up to a 48 MiB soft trigger, then the configured soft trigger plus 16 MiB. Shared WAL retention remains capped at 512 MiB. The [background checkpoint screen](background-source.patch.gz) uses `--suite p99-background`. It records the enabled policy and keeps every other workload setting fixed within each described case.

## Sustained fixture

Use the [sustained source patch](sustained-source.patch.gz) for the 300-, 600- and 1,200-second native windows and the three 300-second controls. The candidate uses four global-WAL shards, 64 MiB segments, a 48 MiB checkpoint trigger before shard staggering and 1 ms group dwell. It has 1,024 clean and 1,024 dirty pages per shard and enables background checkpoint barriers. In the screen it had the fewest writes at or above 50 ms. It also used less peak RSS than the arm with 2,048 dirty pages per shard. [Background screen](background-screen.jsonl)

```sh
python3 scripts/benchmark_phase83.py "$lab" "$results/qualification.jsonl" \
  --fixtures "$results/fixtures" --suite p99-qualification --candidate 4 64 48 1000 1024 \
  --background-checkpoint --sample-interval 2
python3 scripts/benchmark_phase83.py "$lab" "$results/sustained.jsonl" \
  --fixtures "$results/fixtures" --suite p99-sustained --candidate 4 64 48 1000 1024 \
  --background-checkpoint --sample-interval 2
python3 scripts/benchmark_phase83.py "$lab" "$results/controls.jsonl" \
  --fixtures "$results/fixtures" --suite p99-controls --candidate 4 64 48 1000 1024 \
  --sample-interval 2
```

Regenerate the tables from the current workspace with `python3 scripts/report_phase83.py --input "$results"`. The captured inputs use the archived patches and checksums in their environment rows. [Workspace and recovery verification](verification/README.md)

## Group dwell and process-memory repeat

Use the [dwell source patch](dwell-source.patch.gz) with `--suite p99-dwell` for the four 90-second windows. They evaluate shared group dwell of 1, 2, 3.5 and 5 ms. The window constrains how long the coordinator can wait for another shard submission. Timed allocator observations stream to the parent runner in this suite and in the subsequent long repeat. The sampled runtime keeps one reusable serialization buffer, and the runner restores the observations in order after the child exits. This removes the timed observation history from the measured child's memory.

The separate [rotation experiment](rotation-source.patch.gz) uses `--suite p99-rotation`. The two-minute trials keep 5 ms dwell and compare 64 and 128 MiB segment targets. The 128 MiB arms measured higher write tails, and the delivered runtime retains the 64 MiB maximum. The 64 MiB arm reached 48.23 ms write p99 with zero failures and `8,318.9` written rows/s. [Rotation screen](rotation-screen.jsonl)

The [repeat source patch](repeat-source.patch.gz) uses the same Rust inputs and executable as the dwell screen. Its runner reads the timed observations from a pipe and reconstructs the complete time series outside the child. Reproduce the 20-minute repeat with the following command.

```sh
python3 scripts/benchmark_phase83.py "$lab" "$results/long-repeat.jsonl" \
  --fixtures "$results/fixtures" --suite p99-long --candidate 4 64 48 5000 1024 \
  --background-checkpoint --sample-interval 2
```

## Page reuse and rotation follow-up

The [reuse source patch](reuse-source.patch.gz) contains the delivered page recycler, eager groups, and successor preparation. It adds per-shard reuse counts and a separate physical-footprint sample beside RSS. Run `--suite p99-reuse` with this release build for the matched two-minute screen. The 1 ms dwell arm reached 39.85 ms write p99 with zero losses and reused 1,246,276 page images. The 2 ms and 3.5 ms arms missed the 50 ms target. [Reuse screen](reuse-screen.jsonl)

The five-minute paired check uses `--suite p99-qualification` and the same candidate parameters as below. It ran 1,000 µs and 5,000 µs dwell in separate children. The 1 ms arm reached 44.04 ms write p99 with zero refusals or errors. The 5 ms arm reached 121.63 ms and refused eight writes. [1 ms run](reuse-qualification-1000.jsonl) · [5 ms run](reuse-qualification-5000.jsonl)

```sh
python3 scripts/benchmark_phase83.py "$lab" "$results/steady-repeat.jsonl" \
  --fixtures "$results/fixtures" --suite p99-long --candidate 4 64 48 1000 1024 \
  --background-checkpoint --sample-interval 2
```

The lower-load-start repeat uses the same command with output `settled-repeat.jsonl`. Its host metadata records the actual load at launch and completion.
