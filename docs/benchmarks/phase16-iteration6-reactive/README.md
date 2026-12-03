# Session metadata and workflow status WebSocket regression

The private loopback fixture covers the durable change-feed path used for session metadata and observed workflows. Live voice cancellation and media remain on the existing epoch-fenced ephemeral paths. The fixture sends only stored metadata and status markers.

Five physical sockets follow three filters on the same collection. A scoped reader and a writer each subscribe to the same session record and to the same workflow-status topic. A second session's different filter shares neither result. An authenticated remote workflow enqueue atomically publishes session metadata and its initial system-authored status. The two equivalent pairs receive matching filtered pages at the same cursor. The independent watch receives only cursor progress. The fixture also verifies a read-only writer denial, a collection-scope denial and no registry fallback.

After acknowledgement and a database and server restart, the readers resume with their signed tokens. A different credential cannot use either token. The session replay returns the missed metadata update. The workflow replay distinguishes the terminal system marker from an ordinary document written with the same workflow ID and topic. These assertions protect the separate subscriber boundaries when the storage read is shared.

```sh
CARGO_INCREMENTAL=0 cargo test --locked --offline --jobs 1 \
  --target-dir target/phase16-iteration3-tests -p relay-server \
  --features reactive-shared-evaluation,remote-durable-workflows,workflow-runtime,native-shared-wal \
  --test reactive_documents enabled::voice_metadata_and_workflow_replay_share_only_matching_filters \
  -- --exact --nocapture
```

The focused regression passed with SQLite WAL/FULL and experimental Native global WAL within the same test. All seven compiled WebSocket regressions passed serially, including predicate sharing, retention resynchronization, bounded backpressure and revocation. The build log shows the first invocation ran zero tests because its exact filter omitted the module path. The subsequent focused run uses the full path above. The test suite establishes correctness through restart. Sustained reconnect storms, slow-consumer latency and actual model-session concurrency require separate measurements. [Build output](voice-workflow-build.log) · [Focused run](voice-workflow-focused.log) · [WebSocket suite](websocket-suite.log) · [Executable SHA-256](executable.sha256) · [Replay source fingerprints](source.sha256) · [Prior physical-socket fan-out measurements](../phase16-iteration5-reactive/README.md)
