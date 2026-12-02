# Authenticated memory artifact preparation

The frozen E5 binaries measured builds longer than the ordinary three-second command deadline. The transport follow-up routes the explicit `reindex_embedding` command through the existing 60-second embedding maintenance budget. Python, JavaScript and Dart allow 62 seconds for that operation. Recall, ordinary reindex and voice retain their existing deadlines and admission. The server still checks writer and source authority before obtaining the maintenance permit.

The transport candidate has separate [source fingerprints](source/source.json), [executable checksums](candidate.sha256) and [package checksums](package.sha256). All 41 protected storage and catalog paths match the frozen benchmark source. [Source comparison](source-overlay.json)

The deadline-routing unit test and strict all-feature server Clippy passed. Both live disposable fixtures used the Python SDK to prepare the file, denied a read-only credential, and verified reuse through JavaScript and Dart. Existing memory SDK, scoped MCP and legacy conversion checks passed. The extracted Native package passed linkage, runtime, backup, restore and process-crash checks. These checks qualify the transport change separately from the earlier timed measurements. [Deadline test](deadline-test.log) · [Strict Clippy](clippy.log) · [Live SDK checks](sdk-status.log) · [Native package audit](native-independence/summary.json) · [Legacy conversion](legacy-conversion.json)

```sh
out=docs/benchmarks/phase15-3-stabilization/memory-vector-integration/transport
dual=target/phase15-3-memory-vector-transport-dual
native=target/phase15-3-memory-vector-transport-native
python=sdks/python/.venv/bin/python
cargo build --locked --offline --jobs 2 --release --target-dir "$dual" \
  -p relay-cli --features graph,native-shared-wal,studio
cargo build --locked --offline --jobs 2 --release --target-dir "$native" \
  -p relay-cli --no-default-features --features graph,native-shared-wal,studio
cargo test --locked --offline --jobs 2 -p relay-server --lib \
  memory_embedding_reindex_uses_only_its_maintenance_deadline
dart="$(cat /tmp/relaydb-phase15-3-dart-path)"
"$python" scripts/phase15_3/verify_memory_embedding_transport.py \
  --relaydb "$dual/release/relaydb" --backend sqlite --dart "$dart"
"$python" scripts/phase15_3/verify_memory_embedding_transport.py \
  --relaydb "$native/release/relaydb" --backend native --dart "$dart"
```
