# Four-CPU Linux capacity diagnostic

These five windows each offered 96,000 operations at 4,800/s for 20 seconds. The archived driver keeps its schedule, 20 ms lateness cutoff, 256-slot queue and 32-tenant coordinates. The durable fixture seeds 32,768 documents across four shards. Its mix is 80% point reads and 20% acknowledged, idempotent 32-document writes. The benchmark-only rate policy was 500 requests/s per tenant. Production admission retains its existing values.

A local Docker Desktop Linux guest on Apple Silicon supplied four CPU equivalents and a cgroup memory ceiling of 8 GiB with no container swap. The generator control uses the same encodings and schedule in-process. The transport control uses loopback HTTP and parses the same JSON payloads, then returns synthetic replies. The database profiles use ordinary authenticated HTTP and durable storage. Separate scopes and storage matter when comparing the local container and prior macOS captures.

| Arm | In-window | Drain OK | Pre-dispatch miss | Driver queue drop | Server overload | Read/write p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Generator only, 64 workers | 95,967 | 1 | 32 | 0 | 0 | 3.05 / 3.17 ms |
| Transport only, 16 connections | 95,911 | 6 | 35 | 48 | 0 | 4.31 / 4.70 ms |
| Transport only, 64 connections | 95,706 | 1 | 293 | 0 | 0 | 4.18 / 4.39 ms |
| SQLite WAL/FULL | 95,140 | 13 | 624 | 215 | 8 | 38.58 / 113.85 ms |
| Native global WAL | 91,440 | 68 | 1,319 | 3,081 | 92 | 101.28 / 221.91 ms |

The generator-only arm missed 32 consecutive offers without transport or storage. Increasing echo connections from 16 to 64 correlated with fewer driver queue drops and more pre-dispatch misses in these two samples. Both database arms filled the driver queue. SQLite's eight `OVERLOADED` responses matched eight writer rejections. Native recorded 90 writer rejections versus 92 `OVERLOADED` responses. Two refusals remain unattributed at that boundary. The cgroup added one throttled interval in the SQLite arm and two in the Native arm. Current observations establish dispatch failures outside storage and distinguish additional database-side pressure. The precise causes of prior macOS scheduler bursts remain open. [Per-offer captures and summaries](summary.json) · [Container counters](linux-run.log)

Native admitted 18,230 writes across 7,094 shared-WAL barriers. Observed deltas were 18.48 s serialized coordinator processing, 14.33 s sync, 1.51 s WAL append, and 0.73 s checkpoint across the window and drain. Mean sync was 2.02 ms per barrier. Submission queue time totaled 16.15 s across requests. Whole-process RSS samples peaked at 99.63 MiB for Native and 26.25 MiB for SQLite. SQLite completed 4,757.0 requests/s in-window and Native 4,572.0/s. Both database arms failed the local zero-miss and tail thresholds. Dedicated sustained qualification and a matched PostgreSQL application fixture remain open.

## Reproduction

The Linux binary was built offline using cached Rust 1.96.0 on AArch64 Linux with `cargo build --locked --offline --release --jobs 2 -p relay-server --features native-shared-wal,benchmark-rate-policy --example phase16_capacity`. Run the following inside an equivalent no-external-network Linux container with the repository mounted read-only, the binary mounted at `/fixture`, and an empty `/captures` directory. Set Docker flags `--cpus=4 --memory=8g --memory-swap=8g`. The child database uses the container scratch filesystem. Run one arm at a time and capture `cpu.max`, `cpu.stat`, `memory.max`, `memory.events` and `io.stat` at each boundary.

```sh
python3 scripts/phase16/capacity.py /captures/linux-generator-4800 generator 4800 20
python3 scripts/phase16/capacity_transport.py /captures/linux-transport-16 /fixture 4800 20 --connections 16
python3 scripts/phase16/capacity_transport.py /captures/linux-transport-64 /fixture 4800 20 --connections 64
python3 scripts/phase16/capacity.py /captures/linux-sqlite-4800 sqlite 4800 20 --binary /fixture --policy 500
python3 scripts/phase16/capacity.py /captures/linux-native-4800 native 4800 20 --binary /fixture --policy 500
```

[Linux executable digest](linux-binary.sha256) · [Archived macOS controls](../../phase16-parallel-iteration3/capacity/README.md)
