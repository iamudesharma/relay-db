# Structured document query parity

The focused runs use the frozen Phase 15 candidate source and the query overlay below. The first shared-tree build ran during the native catalog refactor and could not resolve `native_shard_path`. That log is preserved separately. The overlay excludes concurrent catalog, tenant purge and workload instrumentation edits. [Base archive fingerprint](base-archive.sha256) · [Overlay fingerprint](source-overlay-archive.sha256) · [Per-file fingerprints](source-overlay.sha256) · [Interrupted integration compile](core-all-features-during-integration.log)

The same fixtures exercised SQLite and experimental Native through the public tenant request. The SQLite scoped primary-key plan test passed. The all-feature query integration suite passed four cases across SQLite, independent Native and shared-WAL Native. The two authenticated HTTP cases passed on disposable local SQLite and Native servers. Both verified the legacy wire shape without `ranges`, the bounded range request, collection denial and unauthenticated rejection. The existing Native named-index suite passed both cases, including pinned pagination and credential rechecks. Strict all-feature and all-target core Clippy passed. [SQLite plan](sqlite-plan.log) · [Query integration](core-overlay-all-features.log) · [HTTP verification](http-overlay.log) · [Named indexes](named-native-indexes.log) · [Clippy](core-overlay-clippy.log)

The page contract binds credential scope and ordered ID bounds. Equality and inclusive numeric range predicates use one typed evaluator. The fixtures include a multi-chunk scan, an exact integer near the Float64 rounding boundary, explicit null and prohibited cross-collection reads. These are local correctness tests. [API and bounds](../../../STRUCTURED_QUERIES.md)

## Reproduction

From the repository root, extract the checked base archive into an empty directory, then extract the query overlay over it. The path in the checked logs used `target/phase15-1-query-source`. Bind and use the same `CARGO_TARGET_DIR` if repeating the cached build.

```sh
base=docs/benchmarks/phase15-stabilization/candidate-source/source.tar.gz
query=docs/benchmarks/phase15-1-stabilization/query
source=target/phase15-1-query-reproduction
mkdir -p "$source"
tar -xzf "$base" -C "$source"
tar -xzf "$query/source-overlay.tar.gz" -C "$source"
(cd "$source" && shasum -a 256 -c "../../$query/source-overlay.sha256")
cargo test --manifest-path "$source/Cargo.toml" --locked --offline --jobs 2 -p relay-core --all-features --test document_query
cargo test --manifest-path "$source/Cargo.toml" --locked --offline --jobs 2 -p relay-core --lib sql_plan_seeks_the_scoped_id_range_with_typed_predicates
cargo test --manifest-path "$source/Cargo.toml" --locked --offline --jobs 2 -p relay-core --features native-storage --test native_indexes
cargo test --manifest-path "$source/Cargo.toml" --locked --offline --jobs 2 -p relay-server --features native-shared-wal --test network structured_document_query_uses_existing_http_authorization
cargo clippy --manifest-path "$source/Cargo.toml" --locked --offline --jobs 2 -p relay-core --all-targets --all-features -- -D warnings
```
