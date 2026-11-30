# Native Rust storage research

## Decision

Keep SQLite as RelayDB's production storage engine. Use the isolated redb
prototype to evaluate whether a native key-value backend can preserve the
document transaction and event contracts. The experiment has its own manifest
and lockfile, requires Rust 1.90 or later, and is outside the release workspace.
The production workspace still requires Rust 1.89.

## Engine comparison

| Engine | Transactions and durability | SQL and operational fit | License and maturity |
| --- | --- | --- | --- |
| SQLite via rusqlite | RelayDB uses one writer per WAL shard, concurrent readers, and `synchronous=FULL`. Data, revisions, idempotency receipts and events commit in one transaction. | Current SQL, FTS5, backup verification, integrity checks and maintenance tooling. The bundled storage engine is C. | SQLite is public-domain. It is RelayDB's verified baseline. [SQLite WAL](https://sqlite.org/wal.html) · [SQLite copyright](https://sqlite.org/copyright.html). |
| redb 5.0.0 | Copy-on-write, serializable writes, snapshot readers and savepoints. The prototype uses immediate durability and explicit two-phase commit. | Ordered key-value tables. RelayDB owns query planning, indexes, constraints and stream state. The prototype verifies a closed file copy with redb's integrity check. | MIT or Apache-2.0. Upstream describes a maintained engine with a stable file format. The 5.0.0 release changes some value encodings, so upgrades need format tests. [redb design](https://github.com/cberner/redb/blob/master/docs/design.md) · [redb 5.0.0 release](https://github.com/cberner/redb/releases/tag/v5.0.0). |
| Turso Database | Embedded Rust SQL. WAL is the default. Its concurrent MVCC mode uses snapshot isolation and reports write conflicts to the application. | Closest SQL candidate. Upstream currently documents partial `WITHOUT ROWID` support and gaps in the authorizer and backup C APIs. Experimental full-text search uses Tantivy, so RelayDB's FTS5 ranking and tokenization need separate verification. | MIT. Upstream reports production users and pre-1.0 compatibility work. [Turso compatibility](https://github.com/tursodatabase/turso/blob/main/COMPAT.md) · [Turso manual](https://github.com/tursodatabase/turso/blob/main/docs/manual.md) · [Turso project](https://github.com/tursodatabase/turso). |
| Fjall | Rust LSM key-value engine with single-writer and optimistic serializable modes. Acknowledgement policy must select synchronous persistence explicitly. | Ordered scans and keyspaces fit prefix indexing. A RelayDB adapter would own secondary indexes, recovery tooling and backup coordination. Compaction and write amplification need a separate sustained-load study. | MIT or Apache-2.0. Upstream documents a stable disk format and versioned migrations. [Fjall project](https://github.com/fjall-rs/fjall) · [Fjall durability and transaction modes](https://github.com/fjall-rs/fjall/blob/main/README.md). |

redb is the first prototype because its single-writer model matches the current
shard contract, and one transaction can update all tables in a shard. Turso
remains the SQL candidate once it can run the migrations and operational
checks for RelayDB's existing shard format.

## Prototype scope and evidence

The [research library](../experiments/native-storage/src/lib.rs) stores one file
per shard. It commits document changes, partition-local revisions, ordered
shard event sequences and scoped idempotency fingerprints together. Composite
keys scope reads and writes by tenant, partition and collection. The prototype
implements insert, update, upsert, delete, compare-and-swap, bounded ordered
pagination and numeric-sequence replay.

The [differential test](../experiments/native-storage/tests/parity.rs) runs the
same mutation trace against the public RelayDB SQLite API and the prototype.
It compares revisions, idempotent retries, failed-batch rollback, isolation,
pagination and replay after reopening both engines. It also compares the data
from an offline redb file copy after integrity verification. Native tests
cover snapshot visibility, one winning compare-and-swap, separate-file writer
progress, and recovery after forcibly killing a writer with uncommitted state.

## Local benchmark

Three sequential rounds ran on an Apple M1 with 8 GiB RAM, macOS 27.0.1
and Rust 1.95. Each engine used a fresh shard for 1,200 single-document
commits, 160 eight-document commits and 1,200 warmed point reads. Each
document had a 384-byte text payload. Each commit recorded an idempotency
key and ordered outbox events. The order of engines alternated across rounds.
Both engines finished every operation. [Raw measurements](benchmarks/phase7-native-m1.json).

| Operation | Engine | Median p50 µs | Median p95 µs | Median p99 µs | Median ops/s |
| --- | --- | ---: | ---: | ---: | ---: |
| Single commit | SQLite | 221 | 294 | 422 | 4,291 |
| Single commit | redb | 8,019 | 9,113 | 12,066 | 122 |
| Eight-document commit | SQLite | 490 | 561 | 1,915 | 1,941 |
| Eight-document commit | redb | 8,728 | 9,447 | 13,023 | 118 |
| Point read | SQLite | 18 | 21 | 25 | 53,535 |
| Point read | redb | 4 | 5 | 7 | 185,096 |

Each table value is the median of the three round measurements. Closed
shard files measured 1,884,160 bytes for SQLite and 2,232,320 bytes for redb.
These are logical file lengths. SQLite's catalog and transient WAL were
outside the file-size measurement.

This compares two implemented paths. SQLite uses the production worker and
outbox, while the redb prototype uses a synchronous call and a smaller
outbox record. The durability profiles also differ on macOS. redb uses
Rust's `File::sync_data` and two-phase commits. Rust uses `F_FULLFSYNC` for
that call on Apple platforms. RelayDB uses SQLite WAL/FULL with SQLite's
default `fullfsync` setting. The measurements describe those configurations.
An engine selection benchmark would need matching flush and worker policies.
[redb file backend](https://github.com/cberner/redb/blob/v5.0.0/src/tree_store/page_store/file_backend/optimized.rs)
· [Rust filesystem source](https://doc.rust-lang.org/src/std/sys/fs/unix.rs.html)
· [SQLite fullfsync](https://sqlite.org/pragma.html#pragma_fullfsync).

## Million-row benchmark

Run the same workload against one physical shard per engine. Both runs load
one million documents with a 384-byte text payload and an indexed ID. The
benchmark sends 32 documents per idempotent write and uses each engine's
existing durability and outbox configuration.

```sh
cargo run --locked --release --manifest-path experiments/native-storage/Cargo.toml --example scale -- 1000000 100000
```

Each engine executes 100,000 seeded random point hits, 10,000 point misses
above the loaded keyspace, and 10,000 random keyset queries returning up to
100 documents each. The full scan walks the collection in 100-row pages
and verifies every index and the sums for all rows and for indices divisible
by ten. That filter and aggregate run in the benchmark client as the pages
arrive. The mixed stage starts four reader threads and one writer together.
The readers issue another 100,000 point queries and the writer updates
100,000 documents in 32-record batches. The final phase deletes 100,000
documents and verifies the remaining boundary.

The run measures the public SQLite path with four SQLite read workers and
the synchronous redb prototype. The SQLite connections use 512 KiB page
caches and redb uses its default 1 GiB cache target. Reads follow the load
without dropping operating-system caches. SQLite retains the latest 4,096
partition events and the prototype retains its outbox. The macOS flush
policies described above also apply to this run. These choices matter when
interpreting latency, throughput and file sizes.

The Apple M1 run completed **267,501 timed requests per engine** in a
combined 444.23 seconds. Both one-million-row scans returned the same sum
of 499,999,500,000. The filter matched 100,000 rows with a sum of
49,999,500,000. Peak RSS across the benchmark process was 845 MiB.
[Raw measurements with p50, p95 and p99](benchmarks/phase7-scale-1m-m1.json).

| Stage | SQLite | redb |
| --- | ---: | ---: |
| Load 1,000,000 rows | 44.59 s · 22,426 rows/s | 316.35 s · 3,161 rows/s |
| 100,000 random point hits | 28,619 queries/s · 132.3 µs p95 | 131,759 queries/s · 14.5 µs p95 |
| 10,000 point misses | 18.1 µs p95 | 2.4 µs p95 |
| 10,000 random 100-row pages | 3,905 pages/s · 465.2 µs p95 | 13,070 pages/s · 83.8 µs p95 |
| Full paged scan of 1,000,000 rows | 1.54 s | 0.69 s |
| Mixed stage point reads | 51,311 queries/s · 130.2 µs p95 | 418,322 queries/s · 17.0 µs p95 |
| Mixed stage batch updates | 17,729 rows/s · 3.58 ms p95 per commit | 3,124 rows/s · 15.06 ms p95 per commit |
| Batch deletes | 29,866 rows/s · 1.09 ms p95 per commit | 3,212 rows/s · 15.44 ms p95 per commit |

Mixed-stage read throughput uses the readers' active wall time. Readers
finished after 1.95 seconds of the 5.64-second SQLite phase and 0.24
seconds of the 32.01-second redb phase. The write rates cover each entire
write lane. The raw report gives both lane durations and the full phase
duration. Before deletes, the main shard file was 562 MiB for SQLite
and 1,088 MiB for redb, excluding SQLite WAL and catalog files.

## Gates for adoption

A production backend needs to prove catalog and credential isolation, voice
and memory search semantics, versioned migrations, verified coordinated
archives, bounded writer admission, and retention and cursor generation
handling. The current storage traits expose those concerns together through
`ShardReader` and `ShardWriter`. A full adapter should reuse application
policies and isolate physical storage operations before server integration.

A migration trial would use a quiesced source, a versioned logical export and
a newly created destination. It would verify documents, receipts, event heads
and retained event floors before changing a route. The prototype uses its
own fingerprint namespace and numeric replay positions. A migration must
preserve production receipt identity and invalidate or translate existing
stream cursors. Keep a verified source archive for rollback. Disk-fill
recovery, long-reader storage growth, coordinated backup and platform release
qualification are part of that separate adoption decision.

## Reproduce

```sh
cargo test --locked -p relay-core
cargo test --locked --manifest-path experiments/native-storage/Cargo.toml
cargo run --locked --release --manifest-path experiments/native-storage/Cargo.toml --example compare
```

The SQLite core baseline and the experiment have separate lockfiles. The experiment uses RelayDB's SQLite backend through a dev-dependency for its
tests and comparison driver.

## Phase 7.1 follow-up

The million-row results above remain the historical baseline. Phase 7.1 uses
separate matched engine-native fixtures and a paced embedded-runtime fixture.
See [methodology, measured results and open comparisons](PHASE7_OPTIMIZATION.md).


## Native storage follow-up

The engine decision above kept SQLite in production while native Rust storage
was deferred. Phase 8 overrides that deferral with a parallel experimental
kernel, `relay-storage-native`, that does not replace SQLite. See the
[native storage kernel](NATIVE_STORAGE.md) for its format, invariants, tests
and three-engine measurements.
