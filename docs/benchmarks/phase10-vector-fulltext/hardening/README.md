# Phase 10 graph overload and WAL retention attribution

The original Phase 9 20-minute native mixed run recorded 1,056 outgoing and 1,069 scalar-property overloads. Its error type did not identify the rejecting check. Two new 60-second controls preserved the Phase 9 fixture, with four shards, 32 scopes, 1,300 scheduled requests/s, seed 7204, 80% reads, 32 mutations per write, fixed 1 ms native dwell and a 128 KiB graph query budget. Each control authenticated through the embedded runtime. [Original capture](../../phase8-6-native/SEMANTIC_CONTROLS.md) · [Exact source inventory](attribution-source.json) · [Patch against the frozen graph candidate](attribution-source.patch)

| Backend | Completed reads / offered | Search-slot refusals, outgoing / property | Completed writes / offered | Verified events after drain and reopen |
| --- | ---: | ---: | ---: | ---: |
| Native compact | 62,123 / 62,400 | 141 / 136 | 15,600 / 15,600 | 499,200 |
| SQLite production | 61,594 / 62,400 | 399 / 407 | 15,600 / 15,600 | 499,200 |

The two permits shared by graph and memory searches were occupied at the non-waiting admission check for every graph rejection in these captures. Zero graph rejections reached the reader worker queue, traversal, result-size, scratch, timeout or storage reservation checks. Foreground timing on this development host varies. The captures establish attribution for these 60-second windows. The original uninstrumented run retains its unknown per-request cause. The existing admission policy and capacities remain in service. [All counters and 32-scope recovery](reconciled.jsonl) · [Native raw output](native-compact-60s.jsonl) · [SQLite raw output](sqlite-production-60s.jsonl) · [Run commands, UTC windows and SHA-256](semantic-runs.jsonl)

Authenticated HTTP and WebSocket errors preserve the stable `OVERLOADED` code and add an optional snake-case `reason`. `Tenant::graph_query_detailed` and `graph_references_detailed` expose the same enum to embedded Rust callers. The original embedded methods retain the legacy overload variant. Reasons distinguish global search slots, shard loading, catalog and reader queues, request and graph reservations, storage read memory, decode scratch and allocation, working and result bytes, node/edge/intermediate work, cancellation and deadline. Wire diagnostics contain no record identity, tenant-specific occupancy, or data from other requests. Python, JavaScript and Dart expose the optional reason on their existing protocol exceptions. Each fixture counts every rejection and records bounded timestamped samples for the first 32 per logical scope. [Reader admission](../../../../crates/relay-core/src/graph_tenant.rs) · [Memory and deadline checks](../../../../crates/relay-core/src/graph_query/control.rs) · [Network test](../../../../crates/relay-server/tests/network.rs)

## Cold members and WAL retention

A single cold member pinned the first sealed segment in the controlled two-member fixture. Shard 2 had reached durable WAL sequence 1 while its checkpoint frontier remained zero. The hot writer on shard 1 had already checkpointed past its own required sequence. Reclaiming covered segments requires each member's durable frontier to cover that segment. Reclamation publishes the new manifest before unlinking data. The operator's `Database::native_wal_retention(group, after, limit)` now reports coherent active and sealed segment boundaries, physical member IDs, required and checkpointed frontiers, lagging members and why the segment remains. Each page accepts at most 16 segments and 32 members. A saturated coordinator can reject an inspection. Ordinary authenticated tenant requests cannot inspect this operator inventory. [Domain inspection and recovery ordering](../../../../crates/relay-storage-native/src/shared_wal/domain.rs) · [Physical shard mapping](../../../../crates/relay-core/src/native_durability.rs)

For domains with at least four target segments of retention capacity, the coordinator requests a checkpoint from members behind the oldest sealed segment when usage reaches 75% of the retained-byte limit. Requests use the existing asynchronous notifier and the existing 100 ms rate limit. Durability barriers, memory/retention budgets and the conditions for safe reclamation are unchanged.

| Reaction | Trial order | Refused attempts | Peak retained bytes / limit | Proactive member wakeups | Records verified after reopen |
| --- | ---: | ---: | ---: | ---: | ---: |
| At limit | 1 | 1 | 1,047,860 / 1,048,576 | 0 | 601 |
| Proactive | 2 | 0 | 796,060 / 1,048,576 | 1 | 601 |
| Proactive | 3 | 0 | 796,060 / 1,048,576 | 1 | 601 |
| At limit | 4 | 2 | 1,047,860 / 1,048,576 | 0 | 601 |

Each fresh run performed one cold write and 600 hot writes with 128 KiB segment targets, a 96 KiB local checkpoint target and 1 MiB retained-WAL limit. A refused hot write was checked for absence before retry. The fixture then reopened the database and compared every value. The Phase 9 million-edge workload used a 512 MiB limit. This controlled experiment tests the underlying retention mechanism at smaller scale. [All observations and per-member snapshots](wal-pressure.jsonl) · [Experiment source](../../../../crates/relay-storage-native/examples/retention_pressure.rs) · [33 shared-WAL fault and recovery tests](wal-faults.log)

## Reproduction

From the repository root, extract the original Phase 9 source into an empty directory and apply the attribution patch. Use a fresh Cargo target when rebuilding an archived source tree.

```sh
repo="$PWD"
out="$(mktemp -d)"
mkdir "$out/source"
tar -xzf docs/benchmarks/phase9-graph/qualified-source-v2.tar.gz -C "$out/source"
cd "$out/source"
patch -p1 < "$repo/docs/benchmarks/phase10-vector-fulltext/hardening/attribution-source.patch"
export CARGO_TARGET_DIR="$out/build"
cargo build --release --locked --offline --manifest-path experiments/native-storage/Cargo.toml --example phase9_semantic_runtime
"$out/build/release/examples/phase9_semantic_runtime" native-compact 60 1300 7204
"$out/build/release/examples/phase9_semantic_runtime" sqlite-production 60 1300 7204
cd "$repo"
cargo run --release --locked --offline -p relay-storage-native --features shared-wal-research --example retention_pressure
```

The first live graph builds overlapped independent Phase 10 module registration. The standalone research lockfile also needed its existing path dependencies synchronized. The attribution executable used the frozen source and patch after both conditions were identified. [Initial research build](semantic-build.log) · [Partial-tree diagnostic](semantic-locked-build.log) · [Successful frozen release build](semantic-frozen-build.log)

The authenticated transport test verified the wire rejection reason and denial with a prohibited grant. Existing Phase 9 query, history-budget and shared-WAL integration tests also passed locally. [HTTP and WebSocket regression](graph-wire-test.log) · [Graph, snapshot and shared-WAL regressions](graph-regressions.log) · [Retention executable and capture fingerprints](wal-pressure-fingerprints.json)
