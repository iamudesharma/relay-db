# Scoped structured document queries

SQLite and experimental Native support `Tenant::query_documents` and the authenticated `query_documents` command over the existing HTTP and WebSocket transports. A credential supplies the tenant and partition. The collection must be readable under that credential. Use `query_documents` in Python, `queryDocuments` in JavaScript and Dart, or `Client::send_document_query` in Rust. All use the existing connection limits and the same query validation.

```json
{
  "version": 1,
  "request_id": "amounts",
  "command": {
    "op": "query_documents",
    "collection": "orders",
    "query": {
      "after_id": "order-0100",
      "through_id": "order-0200",
      "scan_limit": 100,
      "filters": [{"field": "approved", "value": true}],
      "ranges": [{"field": "amount", "min": 10, "max": 1000}],
      "select": {"kind": "aggregate", "sum_field": "amount"}
    }
  }
}
```

Each page seeks the `(tenant_id, partition_id, collection, id)` primary key in ascending ID order. `after_id` is exclusive and `through_id` is inclusive. Either may be omitted. The cursor is the last candidate inspected, including on pages with zero matches. SQLite binds the scope, ID bounds and scan limit. Native uses the matching ordered key interval on a pinned B+tree snapshot. The typed evaluator applies identical predicates to the candidates from each engine. Native named secondary indexes remain available through their existing declaration and query API.

`filters` and `ranges` share a limit of eight ANDed predicates. `filters` takes scalar equalities over simple top-level JSON fields. String equality is binary, an explicit null differs from a missing key, and booleans differ from numbers. A `ranges` predicate uses inclusive numeric endpoints. Either `min` or `max` can be omitted, and two supplied endpoints must be in order. Numeric operands accept signed 64-bit integers or finite floating-point values. The evaluator compares integer and real values without rounding the integer to Float64. When constructing the Rust request directly, use an empty `ranges` vector for an equality-only query. JSON clients can omit `ranges`.

## Experimental grouping and snapshot statistics

Enable `advanced-document-query` in the serving build to use `grouped_aggregate`, `statistics` and matching two-field index plans. Capability discovery reports `advanced_document_query`. The existing typed document command and authorization scope also apply to these selections.

```json
{
  "scan_limit": 8192,
  "filters": [{"field": "group", "value": "retail"}],
  "ranges": [{"field": "amount", "min": 10, "max": 99}],
  "select": {"kind": "grouped_aggregate", "group_by": ["group"], "field": "amount", "group_limit": 16}
}
```

Grouping accepts one or two scalar fields and up to 128 retained groups. Missing fields and explicit null form distinct groups. Text keys allow up to 256 UTF-8 bytes. Equal integral and real numbers share a group, and booleans retain their own type. Each group returns the existing COUNT, SUM, MIN, MAX and AVG fields. Aggregate input ignores missing, null and other nonnumeric values. SUM rejects nonfinite overflow. An empty match yields an empty group list. When scan, key or group limits prevent completion, the response includes `complete: false`, `groups: null` and an `incomplete_reason`. Grouped and full aggregates use one snapshot and provide no continuation into a later snapshot.

`{"kind":"statistics","fields":["group","amount"]}` counts sampled matches and classifies up to four fields. It reports distinct scalar counts capped at 128 and sets `distinct_capped` upon observing additional distinct values. `row_count` is null for an incomplete scan. An unfiltered request with no fields uses the key-only plan. Statistics are computed on demand within a single snapshot, with response version 1. The planner reports a complete selected posting interval as `estimated_candidates`. Residual checks and ID bounds can reduce the returned rows further.

The initial composite plan supports a Boolean or text equality prefix and a second compatible scalar equality or numeric range. Both components must be constrained. Native uses its existing typed two-field `IndexDefinition`, transactional maintenance, deferred rebuild and uniqueness contract. Sparse entries omit a document if either field is missing or null, and a prefix-only query takes another safe path. SQLite uses an explicitly declared, exactly validated owner expression index. For `group` and `amount`, install this exact one-line declaration on the relevant SQLite shard with local owner authority.

```sql
CREATE INDEX "relaydb_document_pair_text_67726f7570_number_616d6f756e74" ON documents(tenant_id, partition_id, collection, CASE WHEN json_type(body, '$."group"') = 'text' THEN json_extract(body, '$."group"') END, CASE WHEN json_type(body, '$."amount"') IN ('integer', 'real') THEN CAST(json_extract(body, '$."amount"') AS REAL) END, id);
```

The bounded planner compares the compatible composite interval with existing declared single-field alternatives. It sorts a fully enumerated interval by primary key before hydration, then evaluates authoritative residuals in the same snapshot. Broader intervals use the original bounded primary-key fallback. General index intersection and arbitrary expressions remain separate work. [Phase 16 execution](PHASE16_QUERY_ENGINE.md)

For records, set `select` to `{"kind":"records","limit":8}`. The limit may be between one and eight. The response contains the normal versioned document shape. For an aggregate, `count` reports matches in the returned page. An optional `sum_field` adds numeric values among those matches in ID order as a Float64 sum and reports the number of values included in `sum_values`. Missing and nonnumeric values contribute no value. `sum` is null when no number contributes. An overflowing sum returns an input error.

Every page includes `scanned` and `complete`. `scan_limit` permits between one and 1,024 processed candidates for a page. One bounded lookahead determines whether more work remains. When `complete` is false, resume using `next_after` while keeping the other parameters fixed. Each page uses one shard snapshot. Counts and sums are page totals, and concurrent commits can change what a later page observes. The legacy `records` and `aggregate` selections keep their primary candidate and cursor rules.

The query uses RelayDB's shared heavy-read permit and the shard's bounded memory reader. Body decoding respects the existing 32 KiB encoded document limit. Native materializes at most 16 candidates per scan chunk and charges decoding and retained results against its memory budget. Wire requests use the existing cancellation and execution deadline. SQLite limits lock waiting and checks its statement progress. Both workers check the deadline during candidate evaluation and the runtime checks credential liveness before returning the result. [Authorization contracts](SECURITY.md) · [Shared evaluator](../crates/relay-core/src/document_query.rs)

## Typed query planning

The authorized request is lowered to an internal document representation with typed scalar operands, numeric intervals, ID bounds and a result selection. The planner passes its chosen access and candidate limit to either reader. The execution step applies the same predicates, page budget and cursor rules to both readers' ordered candidates. [Planner](../crates/relay-core/src/document_query/plan.rs) · [Page execution](../crates/relay-core/src/document_query/execute.rs)

| Internal access | Selection rule | Candidate allowance |
| --- | --- | --- |
| Empty | The inclusive upper ID is at or before the exclusive lower ID | Zero. The reader checks the deadline and returns without opening a document cursor. |
| Keys | An unfiltered count page | Scan limit plus one lookahead. SQLite projects IDs only. Native skips body decoding and still reads its stored values in the range. |
| Documents | Records, typed filters or a numeric sum | Scan limit plus one lookahead. The reader supplies bodies to the shared typed evaluator. |

The candidate allowance is a work bound. The `optimizer-statistics` build can use an explicitly refreshed collection sample to order bounded equality probes. Graph expansion, lexical/vector retrieval, memory recall and named secondary-index lookups continue to use their existing planners and bounded executors. [Persistent optimizer statistics](OPTIMIZER_STATISTICS.md) · [Structured query backlog](../TODO.md#phase-1--database-kernel)

## Opt-in indexed records and full aggregates

Set `select` to `{"kind":"indexed_records","limit":8}` to allow field-index selection. Records retain ascending primary-ID order. The planner chooses an available compatible single-field index, comparing equalities before numeric ranges and preserving request order within each class. ID bounds and every typed predicate apply to the authoritative row. An index may skip irrelevant IDs, so the reported scan count and continuation cursor can differ from the corresponding legacy page. Consecutive pages still begin strictly after the reported cursor.

The first compatible index can inspect the smaller of the query scan limit and 1,024 postings plus one lookahead. The planner can also probe another compatible condition with up to eight postings and one lookahead. The alternate wins only when it proves a complete smaller interval. The explanation reports the sum of inspected postings and the combined allowance. The executor sorts the selected complete slice by ID and re-evaluates every predicate after hydration. If the first slice reaches its limit and no alternate proves a smaller complete interval, execution uses the requested bounded primary scan. All discovery and hydration occur in one shard snapshot.

Set `select` to `{"kind":"full_aggregate","field":"amount"}` to compute matching-row COUNT and numeric SUM, MIN, MAX and AVG in one shard snapshot. An omitted field requests just COUNT. An explicit primary ID interval restricts the aggregate scope. A full request accepts a scan limit of 1 through 16,384. If the selected scan cannot complete within its allowance, the response has `complete: false`, `values: null` and `next_after: null`. Narrow the scope or increase the allowance for a new snapshot. Deadline expiry uses the existing deadline error.

COUNT includes every matching record. Missing, null and nonnumeric values contribute no numeric observation. Numeric MIN and MAX retain the original JSON number and use the same ordering as typed filters. SUM accumulates Float64 values in ascending primary ID order. AVG divides that sum by the numeric observation count. Empty numeric input results in null numeric fields. SUM overflow returns an input error. A count-only unfiltered request can use the key-only plan.

Both new selections include an explanation. It reports the selected path, applicable index, observed evaluator and index candidates, budgets with lookahead, authoritative reader batches, decoded JSON bytes, residual field names, fallback reason and completeness. A complete posting interval supplies `estimated_candidates`. The optional persistent statistics section reports advisory estimates separately from observed probe work. Index batch counts describe prepared fetches or Native reader calls. [Estimate scope](OPTIMIZER_STATISTICS.md)

### Declared index compatibility

Native uses an active declaration from the existing `Tenant::define_index` API. Compatible declarations have a single Bool, Text, Signed, Unsigned or Float field. Missing and null values are sparse, and null equalities use the primary path. Composite declarations may omit rows that lack an unfiltered trailing field, so this slice uses the primary or another compatible single-field path for those requests.

SQLite accepts a canonical expression index installed by an OS owner on each relevant shard while RelayDB is stopped. The following exact declaration covers numeric `amount`. Index names are `relaydb_document_<type>_<hex-encoded UTF-8 field>`. Types are `number`, `text` and `bool`. The planner verifies the declared expression in the SQLite schema before using it. Unrecognized declarations use the primary plan.

```sql
CREATE INDEX "relaydb_document_number_616d6f756e74" ON documents(tenant_id, partition_id, collection, CASE WHEN json_type(body, '$."amount"') IN ('integer', 'real') THEN CAST(json_extract(body, '$."amount"') AS REAL) END, id);
```

For text, use `CASE WHEN json_type(body, '$."field"') = 'text' THEN json_extract(body, '$."field"') END`. For bool, use `CASE WHEN json_type(body, '$."field"') IN ('true', 'false') THEN json_extract(body, '$."field"') END`. Substitute a validated simple top-level field and its hex identifier in the index name. Numeric Float64 bounds may nominate neighboring values. The exact integer and real evaluator rejects false positives. Schema installation is an offline per-shard operator action in this slice.

## Covering projections and counts

The `advanced-document-query` build accepts `projected_records` with a result limit and up to four top-level fields, or `covered_count` for a bounded snapshot count. A projection returns each document ID and its present scalar fields. Explicit null is preserved and missing fields are omitted. Text values are bounded at 1,024 UTF-8 bytes. Arrays and objects require a full-document selection.

An existing declared one- or two-field index covers a request when its finite posting interval proves every filter and projected value using exact Boolean or text equality. RelayDB returns those values and the posting IDs, with `access` equal to `covering_index`, zero document batches and zero decoded document bytes. Numeric coercion, ranges, unconstrained projection fields or residual predicates use authoritative hydration. Native sparse composites require both components to be constrained. `covered_count` returns `count: null` when the scan exhausts its budget. An unfiltered count can use the existing key-only path.

## Same-shard typed joins

The experimental Rust `Tenant::join_documents` accepts an explicit left and right collection in the authenticated partition. It walks the left primary index in ascending ID order and probes the right primary index in bounded batches. A left string field matches the right document ID. Missing, null, non-string and absent keys produce no match. Multiple left rows can refer to the same right row. Both collection grants are checked. Both sides read the same physical shard snapshot, and each result includes IDs and selected scalar fields. Limits cap each call at 128 examined left rows and eight joined rows. `complete` and `next_after` distinguish a finished result from a bounded page. A later page obtains a new snapshot. Broader join keys and cross-shard joins remain open.

## Experimental RelayQL v1

Build with `relayql` and use `relaydb relayql-capabilities` to check availability. Run `relaydb relayql 'SELECT category FROM notes WHERE category = "tool" ORDER BY id LIMIT 8'` with the normal local database options and credential. Rust clients can call `document_query::relayql::compile` to inspect the versioned typed plan or `Tenant::relayql` to execute it.

The grammar accepts `SELECT` followed by `*`, a comma-separated projection, `COUNT(*)`, or `STATS(field)`, `SUM(field)`, `MIN(field)`, `MAX(field)` or `AVG(field)`. `FROM` takes one collection. Optional `WHERE` supports up to eight scalar `=` and numeric `>=` or `<=` tests connected by `AND`. Literals use JSON syntax. Aggregates can use `GROUP BY` with one or two fields. Record selections accept ascending primary `ORDER BY id` and `LIMIT`. For grouped requests a limit caps distinct groups, so exhaustion returns an incomplete response. The numeric functions expose the common typed summary with count, sum, min, max and avg. Invalid statements are rejected before storage access.

### Authenticated network queries

A CLI server built with `remote-relayql` accepts the following version 1 request at `POST /v1/command` or on the authenticated reliable WebSocket. The corresponding `relay-server` library feature is `relayql`. Rust network clients can use `Client::send_relayql`. Authenticated `GET /v1/agent/capabilities` reports `relayql_version: 1` when the build provides the operation and `null` otherwise. A disabled server returns `UNSUPPORTED_CAPABILITY`. The original CLI `relayql` feature continues to enable local queries independently.

```json
{
  "version": 1,
  "request_id": "voice-notes",
  "command": {
    "op": "relayql",
    "statement": "SELECT category FROM notes WHERE category = $kind AND score >= $minimum ORDER BY id LIMIT 8",
    "parameters": { "kind": "preference", "minimum": 7 },
    "scan_limit": 64,
    "timeout_ms": 500
  }
}
```

Bind at most eight named scalar values. Names are case-sensitive, up to 64 ASCII characters and start with a letter or underscore. Later characters may include digits. Reuse a name across predicates when its type satisfies each use. Missing and unused values are errors. Text is limited to 1,024 bytes. Numeric comparisons use the shared planner's JSON number rules. Placeholders are accepted only where the grammar expects predicate values. Bindings enter the typed representation directly, so punctuation or quotes in a bound string remain data.

Each request applies the normal tenant, partition and collection grants and reads one shard snapshot. The optional timeout shortens the ordinary three-second execution deadline and accepts 1–3,000 ms. The result keeps the typed command's scan bounds, plan explanation and completeness fields. An exhausted aggregate returns incomplete with no aggregate value. Rust callers can also bind values through `document_query::relayql::compile_with_parameters` and `Tenant::relayql_with_parameters`. The direct command parses the statement on each invocation. [Focused transport, feature and security checks](benchmarks/phase16-iteration6-query/README.md)

### Prepared network queries

The CLI feature `remote-prepared-relayql` enables the separate `prepared-relayql` server feature. Successful authenticated discovery then reports `prepared_relayql_version` as 1. Send commands through the same version 1 envelope and HTTP or reliable WebSocket connection.

```json
{
  "op": "relayql_prepare",
  "statement": "SELECT category FROM notes WHERE category = $kind AND score >= $minimum",
  "parameter_types": { "kind": "text", "minimum": "number" },
  "scan_limit": 64,
  "ttl_ms": 30000
}
```

The response includes an opaque `handle`, `version` and `ttl_ms`. Use it with `{"op":"relayql_execute","handle":"<handle>","parameters":{"kind":"preference","minimum":7},"timeout_ms":500}`. Release it with `{"op":"relayql_invalidate","handle":"<handle>"}`. Parameter declarations are `text`, `number`, `boolean` or `null`. Numeric range positions require `number` declarations. Execution applies the existing scalar and range validation, deadline, candidate bounds and result semantics. Rust callers can use the corresponding `Command` variants with `Client::send`.

Each process stores up to 256 handles, eight per credential and 32 active prepare or execute operations. Registration sets a monotonic TTL of 1–60,000 ms, with 60,000 ms by default. An expired handle never admits a new execution. The server reclaims expired entries on access or insertion. The opaque handle is bound to its credential, tenant, partition, user and shard. The statement fixes the collection. Each execution rechecks live access. The same credential may reconnect to the same server process and reuse the handle. Expiry, restart, invalidation, route mismatch, foreign scope and a changed schema stamp return `PREPARED_QUERY_STALE`. A revoked credential fails authentication through the existing transport. Explicit invalidation stops new executions and permits already admitted reads to finish.

The registry retains the parsed statement shape and scalar binding positions. Each execution uses the current index planner and a fresh document snapshot. SQLite checks the shard schema cookie inside its read transaction. Native compares the target collection's complete index metadata fingerprint, including active and in-progress index generation state, in the query snapshot. A change can require preparation again even when the statement would still be valid. Ordinary document mutations remain visible without preparing again. [Prepared query verification](benchmarks/phase16-iteration7-prepared-query/README.md)

## Verification

Planner tests cover the access choices, bounded candidate allowance and typed scalar behavior. The SQLite tests check that an empty range avoids a cursor and the nonempty plan seeks the scoped primary-key range. Integration fixtures exercise record and aggregate paging, inclusive boundaries, a multi-chunk Native snapshot, literal strings, exact integer and real ordering, null and missing fields, tenant and partition isolation, collection grants and deadline expiry. HTTP fixtures use an authorized reader and a prohibited collection on both engines. [Integration tests](../crates/relay-core/tests/document_query.rs) · [Typed plan captures](benchmarks/phase15-3-stabilization/memory-vector-integration/query/README.md) · [Phase 15.1 focused captures](benchmarks/phase15-1-stabilization/query/README.md)

```sh
cargo test --locked -p relay-core --lib sql_plan_seeks_the_scoped_id_range_with_typed_predicates
cargo test --locked -p relay-core --all-features --lib document_query
cargo test --locked -p relay-core --all-features --lib structured_documents
cargo test --locked -p relay-core --all-features --test document_query
cargo test --locked -p relay-core --features native-storage --test native_indexes
cargo test --locked -p relay-server --features native-shared-wal --test network structured_document_query_uses_existing_http_authorization
```
