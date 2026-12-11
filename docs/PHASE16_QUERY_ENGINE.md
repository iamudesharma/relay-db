# Phase 16 query engine

The existing authorized document endpoint supports opt-in indexed records and one-snapshot aggregates on SQLite and Native. SQLite WAL/FULL remains the production default. The original page request and response formats remain available. [Structured request contracts](STRUCTURED_QUERIES.md)

## Planner and execution

The typed document plan validates scalar equality, inclusive numeric ranges, exclusive starting IDs and inclusive ending IDs before entering a bounded reader. The index-aware modes negotiate a compatible declared field index inside the reader's snapshot. A compatible equality takes priority over a numeric interval. Available declarations, predicate order and the bounded posting slice determine the selected plan.

| Path | Candidate source | Completion rule |
| --- | --- | --- |
| Empty | No cursor | The primary interval proves an empty result. |
| Keys | Scoped primary IDs | A count-only request needs no document decoding. |
| Documents | Scoped primary range | Evaluate all residual predicates within the selected candidate budget. |
| Field index | A compatible active Native declaration or canonical SQLite expression index | Inspect a bounded posting slice. Sort a complete slice by ID and verify each authoritative row. Use the primary plan when the slice reaches its overflow row. |

The initial planner chooses single-field indexes. Native declarations with multiple sparse components need coverage rules for every component before their prefixes can safely nominate candidates. Float64 projection or integer endpoint rounding can broaden a numeric seek. The shared residual evaluator applies exact numeric ordering on each candidate after hydration. The explanation reports the active path, index, candidate allowances and actual counts, decoded bytes, read batches and remaining predicates. Collection cardinality estimates remain unavailable.

Iteration 3 compares a bounded set of compatible single-field declarations in the same snapshot. The first compatible access retains its full allowance. A later condition gets at most eight candidates and one lookahead, and replaces the first access only when the result proves a strictly smaller interval. This can turn an exhausted first access into a complete bounded aggregate or indexed page. The shared explanation charges all inspected postings, including alternatives. Authoritative residual evaluation, primary-key ordering and aggregate completeness retain their existing rules. [Focused fixture and measurements](benchmarks/phase16-parallel-iteration3/foundations/README.md)

Iteration 4 adds a gated two-field composite access path, versioned on-demand snapshot statistics and bounded grouping in the common executor. The planner probes up to one compatible composite first, then compares safe single-field alternatives using observed posting counts. A capped interval remains ineligible for ordered pagination. Collection-wide cardinality estimates and persistent statistics remain open. [Typed contract](STRUCTURED_QUERIES.md#experimental-grouping-and-snapshot-statistics)

Iteration 5 persists scoped snapshot statistics and uses fresh complete samples to order competing bounded equality probes. Exact Boolean and text posting intervals can supply a projected value or count when they prove every filter. The shared executor keeps authoritative hydration for other projections. A first same-shard typed join batches primary-key probes, and RelayQL compiles bounded selections into the existing typed planner. Automatic statistics refresh, broader joins, range estimates and quantitative qualification at scale remain open. [Optimizer statistics](OPTIMIZER_STATISTICS.md) · [Typed query contracts](STRUCTURED_QUERIES.md)

Iteration 6 exposes opt-in RelayQL over the existing authenticated command route and reliable WebSocket. Named JSON scalars bind to typed predicate operands and retain the same snapshot, work limits, incomplete outcomes and authorization. A caller can shorten the execution deadline. The initial protocol keeps per-invocation binding and leaves server-side prepared handles and broader joins open. [Network RelayQL contract](STRUCTURED_QUERIES.md#authenticated-network-queries) · [Transport verification](benchmarks/phase16-iteration6-query/README.md)

Iteration 7 adds a separate opt-in prepared handle for parsed RelayQL predicate positions. Typed bindings lower into the existing document planner. Credential and shard scope, monotonic expiration, resource limits and a same-snapshot schema check govern reuse. Each execution chooses its access path from current index metadata and reads current records. [Handle contract](STRUCTURED_QUERIES.md#prepared-network-queries) · [Prepared query evidence](benchmarks/phase16-iteration7-prepared-query/README.md)

The matched authenticated loopback comparison returned identical results and plan diagnostics for all 320 pairs. Prepared execution reduced median request body size by 26% for the compact query and 43% for the eight-predicate query. Median latency was similar or slightly higher, and p95 varied by backend and query shape. [Measurements and raw traces](benchmarks/phase16-iteration7-prepared-query/README.md#local-transport-measurement)

## Full aggregates

Full aggregates compute COUNT, SUM, MIN, MAX and AVG over the authorized interval in one snapshot. Missing and null values are counted as records and excluded from numeric observations. MIN and MAX keep their exact JSON number representation. Float64 SUM and AVG use ascending primary-ID order. A nonfinite SUM errors. A scan that runs out of candidate budget yields an explicit incomplete result with no values. Each retry or independent request starts a fresh snapshot.

## Shared batch execution

SQLite memory hydration and indexed document queries share the same scoped prepared batch query. A fixed 16-position left join preserves caller order, duplicates and misses. The indexed reader can stop at the page lookahead before decoding additional bodies. Native uses a charged bounded candidate scan and checked point hydration from its pinned snapshot. Read batch counts and decoded bytes describe authoritative hydration work. They are separate from physical storage reads and process memory.

## Verification and reproduction

The integration fixtures exercise exact numbers beyond the Float64 integer boundary, sparse index compatibility, primary fallback, residuals, sorted continuation, other tenants and grants. The complete aggregate reads more than 1,024 rows and remains consistent while a multi-record update commits. The SQLite cursor and snapshot tests verify canonical index seeks and the ability to hydrate the old authoritative record after a concurrent update. [Tests](../crates/relay-core/tests/document_query.rs) · [SQLite cursor tests](../crates/relay-core/src/document_query_sqlite.rs)

The matched 1,024-row embedded fixture returned identical aggregates in both plans. Indexed discovery reduced inspected documents from 1,024 to eight. Warm p95 went from 1.467 to 0.244 ms on SQLite and from 3.355 to 0.103 ms on Native. The SQLite index path hydrated eight candidates in a single prepared batch with about 6.7 KB decoded per request. This evidence covers the selective local fixture. [Measured controls and qualification limits](benchmarks/phase16-query-engine/README.md)

```sh
cargo test --locked --offline -p relay-core --features native-multimodel,native-shared-wal \
  --test document_query -- --test-threads=1
cargo test --locked --offline -p relay-core --features native-multimodel,native-shared-wal \
  --lib structured_documents -- --test-threads=1
cargo build --locked --offline --release --target-dir target/phase16-iteration2-dual \
  -p relay-core --features native-multimodel,native-shared-wal --example phase16_document_query
binary=target/phase16-iteration2-dual/release/examples/phase16_document_query
"$binary" native
"$binary" sqlite
```

The embedded example runs alternating indexed and control aggregations over a matched 1,024-row corpus, eight matches per query, with a small payload on each row. The first ten sample pairs are warmup. Each sample includes the selection, exact aggregate values, end-to-end embedded time and reader counters. Run the backends serially after compilation and record host conditions. [Evidence directory](benchmarks/phase16-query-engine/)

## Experimental adaptive materialization

Rust callers using `materialized-queries` can choose
`Tenant::refresh_materialized_query_adaptive` for a single refresh. The caller
receives the existing `RefreshPath` and current, stale or incomplete view.
The bounded policy checks retained replay before loading the saved projection.
For SQLite grouped numeric aggregates, at least 16 distinct changed IDs and
one changed ID per 64 previously scanned rows select an authoritative full
refresh. This rule follows the measured comparison for a 1,024-ID interval.
Native, other aggregate shapes, and sparser updates continue through the
existing exact replay path when its saved projection is available. A full
refresh after a dense update stores the new aggregate and cursor. A subsequent
sparse refresh can rebuild the replay projection when needed.

Both paths use the existing scoped maintenance permit, request deadline and
durable publication fence. Replay gaps and unsupported exact arithmetic
still use the authoritative rebuild. The previous Rust and authenticated
refresh behavior remains the default. In the new matched local screen, the
prior SQLite dense crossover failed to reproduce. Repeated crossover evidence,
larger source intervals, automatic threshold learning and sustained foreground
qualification remain open.
[Adaptive refresh measurements](benchmarks/phase16-iteration10-materialization/README.md)

## Remaining scope

Iteration 9 adds an incremental numeric path for bounded materialized
aggregates. A changed row is rehydrated by its authoritative ID, and persisted
integer contributions are replayed in primary-key order. Fractional numeric
inputs, out-of-range integer additions, missing membership or retained events,
and publication conflicts retain the existing fallback or freshness contract.
Private materialization records preserve exact Float64 representations across
serialization. The public query and result formats remain available through the
same endpoints. [Numeric correctness and measurements](benchmarks/phase16-iteration9-checkpoints-numeric/README.md)

Automatic index declaration and refresh of persisted optimizer samples remain open. SQLite declarations are installed by the shard file owner while the database is stopped. Composite range estimates, larger grouped results, resumable pinned-query sessions and broader joins and declarative syntax remain separate milestones. See the shared roadmap for graph-to-memory composition, storage qualification and the experimental application runtime. [Roadmap](ROADMAP.md) · [Iteration 5 query measurements](benchmarks/phase16-parallel-iteration5/query/README.md)

The current optimizer refresh requires a collection writer, a maintenance permit and a bounded shard snapshot. The sample is limited to 4,096 rows with a completeness probe and a durable bulk compare-and-swap. Writes can supersede its watermark immediately. Refresh cadence and the durable write cost on hot collections need a matched measurement before scheduling it automatically. Existing covering decisions prove equality values of supported Boolean and text fields. A numeric index-only aggregate also needs exact evidence for the existing null, missing, coercion and overflow rules across both backends. The current planner hydrates the authoritative row for those aggregates. [Refresh implementation](../crates/relay-core/src/document_query/optimizer_stats.rs) · [Covering planner](../crates/relay-core/src/document_query/plan.rs)
