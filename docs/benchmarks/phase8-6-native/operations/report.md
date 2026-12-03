# Transport admission and offline conversion

SQLite remains the default for a fresh root, including a CLI compiled with native support. The Phase 8.5 64-slot read queue belongs to the embedded load generator. A request arriving over a socket follows the bounds below.

| Boundary | Runtime behavior |
| --- | --- |
| TCP | The CLI defaults to 128 connection permits. The listener obtains one before accepting a socket. An upgraded WebSocket keeps its permit until disconnect. The OS can queue a handshake before RelayDB accepts it. |
| HTTP | POST authenticates a bearer credential before reading the bounded body. Body receipt and command execution each have a three-second deadline. |
| WebSocket | Upgrade and request identity checks use the catalog credential. At most eight ordinary commands per socket can await responses. Ephemeral and subscription commands have separate handling. Outgoing writes have a three-second deadline, with a 15-second heartbeat and 45-second idle deadline. |
| Tenant | HTTP and WebSockets share a 100-command, one-second window per tenant. The limiter tracks at most 4,096 tenant entries. Authentication has its own bounded catalog worker and credential cache. |
| Physical shard | The default is two document readers with two waiting jobs per reader. Routing prefers the reader with available queue space, with round-robin tie breaking. The dedicated memory reader can queue one job. Worker admission waits up to 10 ms. |
| Writer | The default writer queue has 16 slots and caps queued entries from one tenant at half its capacity. It reserves 16 MiB for queued writes and 4 MiB for voice. The bulk budget and priority lanes bound competition. |
| Cancellation | When a reader dequeues a job whose response receiver has already closed, it skips the read and releases the captured permits. The job occupies its bounded queue slot until dequeued. Running reads retain their own deadlines and cancellation semantics. Admitted catalog mutations and durable writes complete under their existing transaction and idempotency contracts. |

The listener and runtime use these existing limits. The change to queued read cancellation avoids spending a worker slot decoding a reply after its caller has left. The deterministic test stalls a worker, queues a second job, cancels its receiver, then releases the first. The cancelled read performed zero work. Repeating the test through a mutation-capable worker applied the queued change exactly once. [Worker regression](cancelled-read.log)

## Authenticated transport

The probe started the actual CLI on an ephemeral loopback port in a new four-shard root for each backend. Both listeners used two connection permits. The native CLI selected global WAL explicitly. These short checks cover production transport behavior with the CLI storage defaults.

| Observation | SQLite | Native global |
| --- | ---: | ---: |
| Authenticated WebSocket upgrade | 101 | 101 |
| Unauthenticated HTTP command | 401 | 401 |
| Extra connection completed a command within 150 ms with both permits held | No | No |
| Incomplete authenticated HTTP body after the deadline | 504 | 504 |
| Reads admitted in a burst of 125 from one tenant | 100 | 100 |
| Reads returning HTTP 429 with RATE_LIMITED | 25 | 25 |
| Read from another tenant following that burst | 200 | 200 |
| Events after two submissions with the same receipt key | 1 | 1 |
| Other tenant could read the inserted document | No | No |

The last burst took 37.6 ms on SQLite and 31.5 ms on native. It uses cached event-head lookups. It does not establish accepted network throughput for the sustained CRUD workload. The retained shutdown metrics and exact debug binary fingerprint are in the capture. [Raw TCP capture](transport.jsonl) · [Probe](transport.py)

### Four-shard paced HTTP results

Across six 30-second windows, the actual HTTP transport returned 233,750 valid responses for 234,000 scheduled requests. It returned 238 tenant rate-limit responses (HTTP 429) and 12 runtime overload responses (HTTP 503), all 12 on reads. The client recorded zero queue-full refusals, expiries or transport errors. All six post-window duplicate writes preserved their event heads. The private release executable was built from the verified 193-file Phase 9 source archive. Its SHA-256 is `a3306e217a1d1b6c56a03517677f43b9f73f5b230b412407583cb787e459c9d0`. [Build provenance](http-release.json) · [Scheduled request traces and raw server counters](paced-final/) · [Independent reconciliation](paced-reconciled.jsonl)

| Order | Profile | Written rows/s in window | Accepted read p99, ms | Accepted write p99, ms | Writes below 50 ms | HTTP 429 read / write | HTTP 503 reads | Sampled server RSS peak, MiB |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | SQLite production | 8,314.7 | 2.711 | 6.702 | 99.743% | 34 / 5 | 2 | 18.3 |
| 2 | Native compact | 8,312.5 | 2.671 | 30.307 | 99.897% | 34 / 5 | 0 | 52.7 |
| 3 | SQLite device barrier | 8,306.1 | 6.329 | 64.435 | 97.164% | 36 / 7 | 0 | 18.8 |
| 4 | SQLite device barrier | 8,309.3 | 7.419 | 71.477 | 95.715% | 34 / 5 | 4 | 18.9 |
| 5 | Native compact | 8,311.5 | 4.633 | 25.230 | 99.615% | 34 / 5 | 6 | 47.0 |
| 6 | SQLite production | 8,314.7 | 2.570 | 6.886 | 100.000% | 34 / 5 | 0 | 17.1 |

Each row includes 31,200 offered reads and 7,800 offered writes. Scheduled-to-completion latency includes generator lag, external queueing, transport and storage. Per-window accepted read fractions ranged from 99.872% to 99.891%, and accepted write fractions ranged from 99.910% to 99.936%. Native used 0.30–0.31 mean sampled CPU cores, production SQLite used 0.35–0.38 and device-barrier SQLite used 0.37–0.38. Server sampling excludes the Python client process. Native peak reservation counters including seeding were 43.4 and 44.6 MiB. These short screens identify the effect of bounded production admission. Sustained embedded and transport results use different admission paths.

SQLite's VFS recorded 8,302 and 8,317 successful normal-mode xSync calls in the two production windows. The device-barrier profile recorded 6,792 and 6,705 successful full-mode xSync calls. Each native trial committed 7,795 logical transactions. They used 5,836 and 6,004 physical commit barriers, with 92.16% and 91.30% serialized coordinator occupancy across each server sampling interval. No native group failed and the SQLite instrument reported zero xSync errors. These measurements establish the software synchronization boundaries exercised here. Physical power-loss equivalence remains open. [Server counters](paced-final/results.jsonl)

## Migration, rollback and recovery

The operator can convert a **verified backup** into a fresh root using the feature-gated CLI. Quiesce the source and hold application writes from backup through cutover to preserve the intended snapshot. Rollback after accepting native writes requires a fresh native backup. Stop the server before using the offline CLI against its live directory. The commands below use separate paths.

```sh
cargo build --locked --release -p relay-cli --features graph,native-shared-wal
bin=target/release/relaydb

"$bin" --data-dir /path/sqlite-live backup /path/sqlite-backup
"$bin" --native-storage --global-wal --data-dir /path/new-native convert-backup /path/sqlite-backup
"$bin" --native-storage --global-wal --data-dir /path/new-native backup /path/native-backup
"$bin" --data-dir /path/new-sqlite convert-backup /path/native-backup
```

Conversion checks archive hashes and format, the catalog inventory and foreign keys, native archive generation and frontier, SQLite identity and integrity, and supported namespaces. SQLite source shards are upgraded in private staged copies and checked against this build’s stock schema. The destination receives its own lock and durable incomplete marker before copying starts. Each shard flushes before publication. A failure leaves the archived source available and the incomplete destination fenced from runtime open. Quarantine preserves the failed directory and releases the original path for a clean retry.

```sh
"$bin" quarantine-interrupted /path/incomplete-destination
```

The converter transfers document versions, revisions, durable idempotency fingerprints and outcomes, retention settings, and every retained historical event. SQLite uses shard-wide event sequences while native uses per-partition sequences. New stream generations invalidate the old cursors. Within each partition, replay preserves event IDs, transaction IDs, order, timestamps, collection, record ID and historical labels. A previously pruned stream keeps a positive resync floor. The catalog carries credentials, routes and administration history, with a freshly rotated signing key. Existing API credentials remain valid according to their catalog expiry and revocation. Active voice generations rotate when the new runtime opens.

Voice conversion carries finalized turns, alignment, playback progress, history order, transitions, session information, context versions, snapshots, durable voice memories and tool outcomes. The structured-memory adapter rebuilds its derived search index from the stored text and Float32 vectors. Graph and temporal records include their scope-prefixed index and history keys, model documents and binary vector envelopes. Source and destination use paged scans or SQLite statements, with native batches capped at 32 records or about 1 MiB plus a single record. The offline SQLite writer requests file-backed temporary tables and a 512 KiB temporary cache for stream frontiers and historical turn reconstruction.

| Evidence on the macOS ARM64 host | Outcome |
| --- | --- |
| Two-shard SQLite → native global → SQLite, including a write after each cutover | Routes, document versions, receipts, retained events, voice turns/context/snapshots, tool outcomes and memory embeddings matched. Old cursors and stale voice generations were rejected. |
| Graph and vector round-trip | Incoming and outgoing adjacency, latest and historical relationship properties and provenance, alias resolution, the complete persisted identity audit, Float32 embedding, model receipt and event count matched. Catalog v5 grants allowed the authorized user to resolve the shared entity on the other shard and denied a separate user after both cutovers. |
| Interrupted conversion in both directions | Child process exited at the per-shard failpoint. Neither destination opened. Both backups could be converted again after quarantine. The original sources reopened and authenticated the original credentials. |
| Previous stock SQLite schema | A constructed format-1 backup with catalog v4 and shard v9 converted. The archived source bytes kept their SHA-256 hashes, and a retry using the historical credential produced one event. |
| Partition retention | Interleaved tenant traffic on one physical shard preserved a two-event retention policy through both cutovers. A different tenant kept its complete history. Stale offsets required resync and a retained cursor returned the last two writes in order. |
| Wrong checksum or unsupported constraints | Corrupt archive and custom SQLite constraint were rejected. A native unique document index without a SQLite equivalent was rejected. Partial roots could not open. |
| Existing archive and recovery suites | Five backup tests and six shared-WAL tests passed. The additional ignored entry is a fixture invoked by the process-crash tests. Coverage includes independent/grouped/global layouts, process exit after acknowledgement, and compact WAL recovery with torn or missing data pages. |

The supported conversion surface is narrower than same-backend backup and restore. Native application-defined secondary-index schemas and build generations require an equivalent SQLite implementation before these datasets can roll back. A custom SQLite schema, populated SQLite-only maintenance records, unfinished partition moves/purges, and legacy voice histories with tied orders or missing conversation identity block conversion. These conditions fail before publication. Same-backend backup preserves these backend-specific records. Graph deployments require the graph-enabled build during conversion. [Six frozen-source migration tests](conversion-audit-frozen.log) · [Source fingerprint inventory](frozen-source.json) · [Migration test executable fingerprint](frozen-migration-binary.sha256) · [Abrupt exit, quarantine and retry](interruption.log) · [Archive and recovery tests](backup-recovery.log)

## Reproduction

Run from the workspace root. The listener checks require permission to bind loopback. Captured keys exist only in disposable fixture directories and parent process memory.

```sh
cargo build --locked -p relay-cli --features native-shared-wal
python3 docs/benchmarks/phase8-6-native/operations/transport.py target/debug/relaydb
cargo test --locked -p relay-core --features native-shared-wal,native-multimodel --test layout_conversion --test backup --test native_shared_wal
cargo test --locked -p relay-core --features native-shared-wal --lib interrupted_conversion_can_be_quarantined
cargo test --locked -p relay-core --features native-shared-wal --lib queued_cancelled_reads
```

### Paced transport and Linux functional checks

The paced transport driver uses the production router, authentication and bounded queues. It opens 48 loopback HTTP/1.1 connections, offers 1,300 requests/s and bounds the external client queue at 128. The request seed, 80/20 mix, 32 mutations per transaction, four physical shards, 32 logical scopes and fixture documents match the embedded harness. The 32 scopes belong to 16 tenants. Over a 30-second schedule, a tenant's busiest sliding second contains 102–117 offered requests, depending on the tenant. The production limit applies to actual admission and uses one-second windows. Client refusals, explicit HTTP errors and valid responses each have their own recorded outcome. Every trace records scheduled arrival, dispatch and completion for every offered operation. Once the counted traffic has drained, a repeated receipt must return committed while preserving the observed event head.

The trace reconciler independently counts every scheduled row and recomputes latency from the stored timestamps. Its CPU estimate covers the span from the first to the last valid server sample. It divides the change in user plus system time by elapsed wall time after applying the measured Mach timebase. The result is the mean number of CPU cores used by the server process over those samples. [Reconciler](reconcile_http.py) · [Apple kernel implementation of the process counters](https://github.com/apple-oss-distributions/xnu/blob/main/osfmk/kern/bsd_kern.c#L1055-L1063)

Restore the [qualified six-crate source](../../phase9-graph/qualified-source.tar.gz) in a fresh directory. The build, server and virtual Linux checks below use that source. Place results and the private release executable outside the restored source. The driver creates its own fresh output directory and disposable server roots. The Rust image and locked crates must already be available for the offline Linux check.

```sh
cd /path/to/restored/source
export CARGO_TARGET_DIR=/path/to/new/build-directory
cargo build --locked --offline -j1 --release --manifest-path experiments/native-storage/Cargo.toml \
  --features http-qualification --example storage_lab
cp "$CARGO_TARGET_DIR/release/examples/storage_lab" /path/to/private-storage-lab
shasum -a 256 /path/to/private-storage-lab
python3 docs/benchmarks/phase8-6-native/operations/paced_http.py \
  /path/to/private-storage-lab /path/to/new/paced-capture
RELAY_DOCKER_CONTEXT=desktop-linux sh docs/benchmarks/phase8-6-native/operations/linux-check.sh test
```

## Platform coverage

The macOS runs used arm64 macOS 27.2.1 and Rust 1.96.0. Eighteen functional tests also passed in Linux 6.10.14-linuxkit on the same Mac through Docker Desktop. Five exercised backup and restore, six verified populated cross-backend conversion, six exercised shared-WAL recovery and one interrupted conversion in both directions. One additional entry is the process-exit fixture used by the crash tests. Source and crate archives were mounted read-only, with one CPU, a three-GiB memory limit, no network, and fresh private build and data directories. The pinned official Rust image digest is `sha256:4732ca96fd086cb9be682050c3f0176288eebaac2b80aa2bcefccfaf198e1950`. The log preserves each test result and the executable hashes. Dedicated Linux storage hardware, a Windows host and a disposable power-interruption rig were unavailable. Physical power-loss behavior remains unverified. [Linux functional results and binary hashes](linux-desktop-functional.log) · [Image digest](linux-desktop-image.log) · [Artifact hashes](operational-results.sha256) · [Activity record](activity.txt)

## Unsuccessful checks

Intermediate developer builds caught a reader trait coercion and a SQLite parameter type error while the graph adapter and catalog grant work were in progress. One subsequent in-progress memory-service change also blocked the shared-tree build, and final migration validation used the isolated six-crate Phase 9 snapshot. The corrected integration tests and targeted strict Clippy pass. The first loopback smoke inside the host sandbox stopped at listener bind with OS error 1. The successful fingerprinted capture used explicit local-listener permission. The initial Linux inventory script returned a shell error after recording the toolchain. Repeating inventory from the pinned VM context with the fixed script completed successfully. [Initial conversion build](conversion-first.log) · [Initial Clippy](operational-clippy.log) · [Shared-tree compilation failure](conversion-audit.log) · [Passing Clippy](clippy-after-grants.log) · [Sandbox attempt](transport-sandbox.jsonl) · [Initial Linux inventory](linux-inventory.log) · [Pinned Linux inventory](linux-inventory-pinned.log)

After the sustained series, the first OrbStack test launch found the local daemon stopped. Starting it changed Docker's selected context, which was restored to `desktop-linux`. On the next attempt its VM manager reported deletion of its data image and shut down during compilation. The Docker Desktop run used an explicit context and a new private test root. [First launch](linux-functional.log) · [Interrupted build](linux-functional-retry.log) · [VM stop record](linux-orbstack-stop.txt) · [Successful retry](linux-desktop-functional.log)
