# Phase 15.1 benchmark and verification evidence

The benchmark host is a shared Apple Silicon development machine. The repository and configured environment exposed no authorized dedicated endpoint. The 20-minute dedicated SQLite qualification and two-hour soak are externally blocked. This directory holds diagnostics, comparator controls and correctness evidence separately from the previous runs. [Host preflight](diagnostic/host-preflight.json) · [Production acceptance](../../PRODUCTION_READINESS.md)

## Executable and source inventory

The Phase 12 and Phase 15 runs use the recorded frozen binaries. The new candidate is built before timing. [Frozen hashes](independence/frozen-fingerprints.sha256) · [Combined candidate hashes](candidate.sha256) · [Runtime source inventory](candidate-source/source.json) · [Source archive](candidate-source/source.tar.gz) · [Measurement and recovery drivers](driver.sha256) · [Toolchain](compiler.log)

```sh
CARGO_TARGET_DIR="$PWD/target/phase15-1-candidate" cargo build \
  --locked --offline --release --jobs 3 \
  -p relay-cli -p relay-core -p relay-client -p relay-studio \
  --features relay-cli/graph,relay-cli/native-shared-wal,relay-cli/studio,relay-client/graph \
  --bin relaydb --bin relaydb-studio --example phase12_memory --example phase15_memory_scale
```

## Timing captures

The driver reuses Phase 12's tenant and workload code, four physical shards, 80 GraphRAG sources per tenant, 16 reusable HTTP connections, and a cap of 64 outstanding jobs. It preserves the fixed 60-workflow/s sequence, the original lateness threshold, and the context, ANN, lexical, graph, voice, write, replay and memory mix. It records the scheduled time and observed wakeup for every offered workflow, follows each submitted workflow through dispatch and final completion, and counts completions after the window separately. A bounded capture queue invalidates the run on overflow. No workload requests or offered slots are dropped by the telemetry. The inline generator-only reference keeps synchronous capture to measure its cost independently of the database.

The client trace records thread and connection waits, request send time, response headers, body receipt, final completion and the reported error code. All builds provide their original supported server spans. The new build records application-level HTTP arrival, response serialization, and per-request reader and writer timing. Writer service includes the full wall time of a shared commit group when applicable and therefore overlaps among members of that group. Reader service includes work performed inside the reader closure. The timing header and final operator snapshots provide different perspectives. Old binaries retain their original set of header fields. The clocks used to compare application arrival with client send time are same-host wall clocks. Generator and lane intervals use a monotonic clock.

Host samples record load averages, sampled process RSS and footprint, process CPU and I/O, and available platform pressure counters. On this macOS host, process I/O counts measure byte traffic. Device queue latency is unavailable, and memory counters use the available `vm_stat` data. The sampler runs on its own worker and records aggregate compiler activity without capturing arguments or unrelated process identifiers. Timed controls start after candidate builds, tests and local packaging. The driver records per-arm process exits and preserves failed gates. [Measured control report](local-controls/report.md) · [Serial control ledger](local-controls/processes.jsonl) · [Smoke and forced rollover](diagnostic/)

```sh
sdks/python/.venv/bin/python scripts/phase15_1/series.py new-local-controls \
  --phase12 target/phase12-runtime-complete/relaydb \
  --phase15 target/phase15-frozen/relaydb \
  --candidate target/phase15-1-frozen/relaydb
```

The launcher completed all eight reconciled controls, then hit a read-only shell variable while recording its exit marker. The embedded probes were resumed separately on the same frozen binaries. [Runner recovery](diagnostic/runner-recovery.log) · [Embedded process ledger](embedded-memory/processes.log)

On an authorized dedicated host, verify the executable fingerprint and run each window serially against a fresh root and capture directory. Review fixture environment overrides before running.

```sh
binary=target/phase15-1-frozen/relaydb
python=sdks/python/.venv/bin/python
for window in sqlite-20m-1:1200 sqlite-20m-2:1200 sqlite-2h:7200; do
  output=${window%:*}
  "$python" scripts/phase15_1/measure.py "$output" --binary "$binary" \
    --backend sqlite --host-class dedicated --seconds "${window#*:}" || break
  "$python" scripts/phase15_1/summarize.py "$output" || break
done
```

`summarize.py` verifies every offered slot against the absolute schedule and reconciles its outcome and drain. The bounded-refusal gate requires 99% in-window completion, zero scheduling misses and context p95 below 50 ms. The native strict zero-refusal storage fixture uses its own rate, latencies and acceptance accounting.

The two-hour fixture rotates voice sessions before the one-hour TTL using existing operations. Scheduled work keeps its original time and lane. Recovery uses authenticated scoped document pages to verify all acknowledged records and replays the retained event suffix using its first admissible cursor. Older events may expire from the public replay log. A digest of the retained suffix before normal shutdown must match after reopen. Existing fixtures separately cover forced process exit. [Driver and test details](../../../scripts/phase15_1/measure.py) · [Driver test output](verification/driver-tests.log)

## Functional and release verification

- [Structured query parity](query/README.md)
- [Native purge and recovery](purge/README.md)
- [Native independence and tokenizer parity](independence/README.md)
- [Combined workspace verification](workspace/summary.jsonl)
- [SDK, CLI, MCP and Studio checks](verification/interop.exit)
- [Lost acknowledgement and forced process exit on SQLite](verification/lost-ack-sqlite-loopback.log) and [Native](verification/lost-ack-native-loopback.log)
- [Local extracted archive, stdio and HTTPS verification](release-local/archive.json)

The first lost-acknowledgement attempt could not bind a loopback socket in the sandbox. The local-loopback rerun exercised the same frozen release and read back two documents, the original receipt and two events on each backend after the process was killed. [Initial exits](verification/lost-ack.exit) · [Passing exits](verification/lost-ack-loopback.exit) · [Probe fingerprint](verification/lost-ack-driver.sha256)

## Embedded memory repeat

The embedded probes use the pinned example and repeat subject and rare-term retrieval at 1,000, 10,000 and 100,000 records on each backend. Run each arm separately. [SQLite summary](embedded-memory/sqlite-summary.json) · [Native summary](embedded-memory/native-summary.json) · [Series exits](embedded-memory/processes.log)

```sh
python3 scripts/phase15/run_memory_scale.py new-memory-scale \
  target/phase15-1-frozen/phase15_memory_scale sqlite 100000
python3 scripts/phase15/run_memory_scale.py new-memory-scale \
  target/phase15-1-frozen/phase15_memory_scale native 100000
```
