# Native WAL framing and checksum preparation

One frozen capacity executable served the authenticated loopback controls.
The fixture scheduled 6,000 operations over five seconds at 1,200/s, with
32 records in every write and four shards. The second Native repeat reversed
the first repeat's order. The 20 ms generator threshold and arrival schedule
were identical. The generator-only arm handled all 6,000 offers. Every HTTP
arm verified the document and receipt for 32 sampled acknowledged mutations
after reopen. [Executable digest](executable.sha256) · [Raw captures](factorial/)

| Profile | In window | Drain | Scheduling misses | Admission refusals | Write p50 / p95 / p99 (ms) | Transactions / barriers | WAL bytes per transaction / record |
| --- | ---: | ---: | ---: | ---: | --- | --- | --- |
| Native default A | 5,950 | 5 | 45 | 0 | 9.26 / 34.90 / 75.15 | 1,192 / 938 | 94,597 / 2,956 |
| Native default B | 5,999 | 1 | 0 | 0 | 9.72 / 25.32 / 47.39 | 1,200 / 910 | 94,635 / 2,957 |
| Native compact A | 5,653 | 1 | 346 | 0 | 11.91 / 83.09 / 157.73 | 1,130 / 789 | 10,736 / 335 |
| Native compact B | 5,998 | 2 | 0 | 0 | 10.44 / 24.61 / 42.26 | 1,200 / 883 | 10,782 / 337 |
| Native prepared A | 5,908 | 2 | 90 | 0 | 10.44 / 32.38 / 80.46 | 1,182 / 869 | 94,549 / 2,955 |
| Native prepared B | 5,782 | 145 | 0 | 73 | 12.85 / 32.62 / 57.47 | 1,186 / 762 | 94,574 / 2,955 |
| Native both A | 5,998 | 2 | 0 | 0 | 9.98 / 24.84 / 45.07 | 1,200 / 917 | 10,789 / 337 |
| Native both B | 5,957 | 2 | 41 | 0 | 24.15 / 67.87 / 118.57 | 1,192 / 559 | 10,738 / 336 |
| SQLite WAL/FULL | 5,955 | 0 | 43 | 2 | 1.22 / 6.10 / 32.87 | — | — |
| SQLite WAL/FULL with full-fsync | 5,621 | 7 | 372 | 0 | 19.04 / 75.96 / 171.50 | — | — |

Compact framing persists the same versioned DEFLATE representation with a
bounded output sink. The sink starts at most 16 KiB and grows under the
existing retention threshold. The conservative compression reservation still
covers the original worst case. Prepared mode moves envelope checksum work
onto the producer independently of compression. Its timing and the compact
timing include producer-side work. Coordinator framing decreases from
42.7–47.4 ms to 4.6–5.7 ms with checksums prepared on the producer alone.
Compact variants reduced normalized encoded bytes by about 89% and periodic
rotations from seven to one in these 32-record windows.

Synchronization consumed 4.34–4.85 s, or about 94–98% of coordinator busy
time. The Native default repeats used 717–784 singleton barriers. The compact
arms with low p99 used 663–730 singleton barriers, and the higher-p99 combined
arm still had 292. Forming larger groups under queued load did not establish
an end-to-end latency improvement. The two combined runs averaged 5.19 ms
and 8.68 ms of synchronization per barrier while appending almost the same
bytes per acknowledged transaction. Compact producer preparation consumed
196–310 ms across each standalone compact window. The checksum-only producer
preparation consumed 33–35 ms. The counters leave the cause of pre-dispatch
misses open. Default
synchronization and dwell are preserved.

All five one-record controls at 400 operations/s completed 2,000/2,000
in-window. Across the four-shard modes, write p99 ranged from 10.78 to
13.50 ms and all 400 transactions used individual barriers. The one-shard
default control measured 38.83 ms p99 with 394 barriers. Compact reduced
logical bytes per acknowledged record from 31,984 to about 6,350 in the
four-shard comparison. Different access geometry and host variance limit
comparisons between one and four shards.

The captured statistics describe logical write amplification, process RSS,
and runtime phase timing. Physical device I/O equivalence, systematic
allocation counts and dedicated repeatability remain open. The compact and
prepared variants remain experimental. All 42 focused Native kernel tests
passed, including mixed-format recovery, corruption rejection and output
reservation regression. [Commands and unit results](../focused/)

```sh
cargo build --locked --offline --release -p relay-server \
  --features graph,native-shared-wal,benchmark-rate-policy --example phase16_capacity
cp target/release/examples/phase16_capacity /path/to/new-frozen-executable
bash scripts/phase16/run_wal_factorial_i11.sh /path/to/new-captures /path/to/new-frozen-executable
```
