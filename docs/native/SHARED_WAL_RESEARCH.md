# Shared WAL research

The `shared-wal-research` Cargo feature exposes both the original tagged-log experiment (`SharedWal`) and a physical durability domain (`SharedDomain`). The embedded SQLite and native document backends continue to use their ordinary per-shard logs. The integrated experiment owns a dedicated directory and a fixed inventory of 1–32 native B+tree engines. Each engine follows its existing transactional prepare, commit, publication, snapshot and checkpoint paths.

## What crosses the durability boundary

Each shard committer stages its complete native WAL append. That payload contains its page images, transaction identities, commit sequences, retired pages and roots. The coordinator tags the payload with a shard ID and consecutive shard-local envelope sequence. It appends all selected envelopes to **one segment file** and calls that file’s sync before releasing the individual committers. Each committer can publish and acknowledge its own transactions independently. A crash between publications can leave different shards at different visible frontiers. Recovery replays each complete, valid envelope in global segment and byte-offset order and applies each shard’s commits above its own durable metadata sequence.

The single receiver consumes FIFO arrivals. Each shard has one committer and at most one outstanding envelope, so each represented shard can contribute at most once per barrier. A deadline and the 2 MiB group size bound collection. The exposed positions identify the actual segment and frame offset. The logical identity within a shard is its native commit sequence. A kernel group can carry multiple independent native transactions in one envelope. The shard-submission-to-barrier ratio and the logical-transaction-to-barrier ratio are different measurements.

## Checkpoint and retention

A shard requests a WAL reset only after the native pager has synchronized its data and checkpoint metadata. The coordinator then advances that shard’s frame frontier. A sealed segment is eligible when **every** frame in the segment is covered by its shard’s frontier. Prefix reclamation durably replaces a checksummed manifest with the new first segment and its per-shard starting sequences, synchronizes the directory, and then unlinks eligible files. A newly rotated segment exists durably before the manifest names it. Reopening discards covered files and empty, unpublished successors.

Startup holds exclusive handles on the domain and shard data files. It checks the inventory, sequences and checksums and reconstructs disposable per-shard projections from the durable segment files. Only the final active segment can have a short tail. Native recovery checkpoints the recovered roots before the corresponding projection resets. Reopening tolerates interrupted projection construction. Replacing a missing authoritative file or silently dropping a corrupt complete frame would lose evidence, so opening fails in those cases.

The default retention cap is 64 MiB. A lagging shard can pin the oldest segment. Reaching the cap stops writes and requires reopening the experiment to recover and checkpoint the shards. There is also a 1,024-sealed-segment cap. The coordinator reserves its envelope buffers against the configured native memory budget. One ambiguous append, sync, publication or persistent retention-metadata failure moves the domain to recovery-required. Ordinary conditional or validation failures stay local to the submitting native transaction.

## Verification and reproduction

```sh
cargo test -p relay-storage-native --features shared-wal-research
cargo build --release -p relay-storage-native --features shared-wal-research --example shared_domain
target/release/examples/shared_domain 8 0 8 2 1
target/release/examples/shared_domain 8 2 8 2 1
target/release/examples/shared_domain 8 4 8 2 1
target/release/examples/shared_domain 8 8 8 2 1
```

The arguments are physical shards, shards per shared domain (0 selects independent native WALs), client threads, seconds, and repetition. Each transaction writes a 256-byte record. The benchmark includes real shard preparation, publication, periodic 512 KiB checkpoints, and sustained segment reclamation where the workload reaches those frontiers. It checks each client’s final acknowledged record after reopening. Timed wall duration includes outstanding commits at the end. This closed-loop storage workload has no runtime tenancy, authentication or open-loop admission component.

Deterministic fault tests cover WAL append, synchronization, publication after the barrier, checkpoint-frontier updates, metadata persistence, unlinking and recovery. A subprocess exits after acknowledging two shard-local writes and checkpointing just one participating shard. The test deletes both disposable projections and checks both values on reopen. These are filesystem and process-failure tests. Device cache loss, controller reorder and physical power removal require hardware validation.

Five width comparisons and fixed-total/fixed-per-shard client screens are recorded under [Phase 8.2 durability measurements](../benchmarks/phase8-2-native/durability/). The isolated 4 KiB opaque-frame experiments remain available under [Phase 8.1](../benchmarks/phase8-1-native/).

### Eight physical shards with eight clients

Five independent two-second trials per configuration rotated execution order on the same host during the overflow workload and workspace builds. The p99 column is the median of the five trial-level p99s. Transactions per barrier uses summed counts.

| Physical WAL layout | Median transactions/s | Median commit p99 (ms) | Transactions per successful barrier |
| --- | ---: | ---: | ---: |
| Eight independent files | 300.6 | 143.89 | 1.00 |
| Four domains of two shards | 355.0 | 133.01 | 1.92 |
| Two domains of four shards | 375.5 | 94.32 | 3.80 |
| One domain of eight shards | 425.4 | 94.10 | 7.52 |

All 47 trials verified the final acknowledged record for each client after checkpoint, shutdown and reopen. The additional 1/2/4/8/16/32-shard screens use both eight total clients and one client per shard. Trial 6 contains the individual one-second observations. The short screens and changing host load preclude choosing a production shard count from these data. [Raw comparisons](../benchmarks/phase8-2-native/durability/shared-domain.jsonl) · [Environment and fingerprints](../benchmarks/phase8-2-native/durability/shared-run.json)

The seeded restart model performs 192 acknowledged native writes/deletes across eight abrupt process exits with interleaved shard checkpoints. It checks every key in both shards against the reference state after every reopen. The publication fault test interrupts a second independent release after a completed log sync and verifies recovered values. [Fault suite](../benchmarks/phase8-2-native/durability/shared-faults.txt)

### Fixed offered load

The optional sixth argument sets a total open-loop offer rate. The producer schedules tickets against an absolute clock and immediately refuses when the selected client’s four waiting slots are full. Latency starts at the original scheduled time and includes queueing and late dispatch. With eight clients and eight physical shards the one-second observations were as follows.

| Offered/s | Shards/domain | Completed in window | Drained | Refused | End-to-end p99 (ms) | WAL barriers |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 160 | Independent | 158 | 2 | 0 | 50.4 | 160 |
| 160 | 8 | 143 | 17 | 0 | 159.5 | 34 |
| 400 | Independent | 164 | 37 | 199 | 400.4 | 201 |
| 400 | 8 | 171 | 40 | 189 | 373.0 | 30 |
| 800 | Independent | 229 | 38 | 533 | 232.6 | 267 |
| 800 | 8 | 292 | 40 | 468 | 285.4 | 49 |

At 160/s, sharing reduced actual syncs while worsening in-window completions and p99. At 800/s both configurations refused over half the offered work. Every one of the 36 screens reconciles offers, in-window completions, drain and refusals. This small, bounded research producer differs from the embedded runtime scheduler. [All fixed-load shard counts](../benchmarks/phase8-2-native/durability/shared-paced.jsonl) · [Fingerprints](../benchmarks/phase8-2-native/durability/shared-paced-run.json)

### Physical synchronization accounting

A second five-repeat, two-second comparison instrumented **successful physical synchronization calls** after startup and through the final client acknowledgement. The counts below sum the five runs. The WAL column includes file synchronization during resets or segment creation. The independent layout synchronizes the per-shard WALs directly. In the shared layout, synthetic per-shard projection resets contribute zero physical WAL syncs. Explicit final verification checkpoints fall outside these samples.

| Shards/domain | Transactions | Commit barriers | Data-file syncs | WAL-file syncs | Manifest syncs | Directory syncs | All physical syncs | Transactions / all syncs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Independent | 2,648 | 2,648 | 72 | 2,672 | 0 | 0 | 2,744 | 0.97 |
| 2 | 2,856 | 1,520 | 107 | 1,538 | 35 | 68 | 1,748 | 1.63 |
| 4 | 3,239 | 886 | 120 | 906 | 30 | 60 | 1,116 | 2.90 |
| 8 | 3,764 | 523 | 120 | 550 | 32 | 64 | 766 | 4.91 |

The eight-shard domain handled 7.20 logical transactions per commit barrier and 4.91 transactions per physical sync once checkpoint and retention operations were counted. [Physical sync records](../benchmarks/phase8-2-native/durability/shared-syncs.jsonl) · [Source and executable fingerprints](../benchmarks/phase8-2-native/durability/shared-syncs-run.json)
