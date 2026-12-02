# Reactive document subscriptions

The experimental feature uses the existing authenticated WebSocket and durable
replay. The snapshot retains the typed query's limits and authorization. Key
watches filter by ID. Predicate watches deliver conservative collection
invalidations and clients requery the authoritative document view. [Contract](../../REACTIVE_SUBSCRIPTIONS.md)

## Correctness evidence

- The SQLite and Native test holds the reader after capturing the cursor, then
  commits another writer before releasing document scan. The returned snapshot
  shows the original state and replay starts with the intervening commit.
  [Deterministic race](core-snapshot.log)
- Both backend paths exercise exact-key insert/delete, unrelated writes and a
  prohibited collection, restart and repeat delivery from the last applied
  checkpoint, wrong-credential and wrong-query rejection, the real retention
  floor, `RESYNC_REQUIRED`, and a fresh snapshot. The predicate fixture
  validates entry and exit through typed requery, a withheld acknowledgment,
  `BACKPRESSURE`, resume, active credential revocation and tenant purge.
  [Dual WebSocket tests](dual-websocket.log)
- The default build returns `UNSUPPORTED_CAPABILITY` for the new controls.
  [Disabled feature](disabled-websocket.log)
- The integrated runtime test uses the watch cursor during concurrent document
  writes, fenced voice, batch enqueue, index build, GraphRAG and intelligent
  memory context. The final fixture verifies its authorized replay after the
  overlapping operations. [Integrated runtime](../phase16-parallel-iteration3/verification/mixed-runtime-final.log)

```sh
cargo test --locked --offline -p relay-core \
  --features reactive-subscriptions,native-shared-wal --lib reactive_documents::tests -- --test-threads=1
cargo test --locked --offline -p relay-core --no-default-features \
  --features reactive-subscriptions,native-shared-wal --lib reactive_documents::tests -- --test-threads=1
cargo test --locked --offline -p relay-server \
  --features reactive-subscriptions,native-shared-wal --test reactive_documents -- --test-threads=1
cargo test --locked --offline -p relay-server --test reactive_documents -- --test-threads=1
```

## Local timing diagnostic

The driver offers 32 paced rounds per backend. The quiet arm issues an
independent authenticated HTTP GET each round. The mixed arm keeps that GET
and adds one authenticated durable write and two subscribed WebSockets. The
key and predicate watches both check the returned event and its durable order.
Reported notification latency starts at the initiating client dispatch. This
includes the commit and replay, transport and scheduling on the shared host.
The test preserves default admission, logs fingerprints and host observations,
and keeps credentials and tokens out of the capture. Each device profile is
measured serially. Production capacity remains a separate qualification gate.

```sh
out=docs/benchmarks/phase16-iteration3-reactive
sdks/python/.venv/bin/python scripts/phase16/reactive_documents.py \
  target/phase16-iteration3-dual/release/relaydb sqlite "$out/sqlite"
sdks/python/.venv/bin/python scripts/phase16/reactive_documents.py \
  target/phase16-iteration3-native/release/relaydb native "$out/native"
```

## Observed results

Each arm completed 32 of 32 durable writes, 64 of 64 authenticated HTTP GETs
across the two lanes, and 64 of 64 notifications. The two WebSockets received
the same durable event ID for every write, with increasing sequence positions
and successful checkpoint acknowledgments. All values below are milliseconds.

| Backend | Durable HTTP write p95 | Key notification p95 | Predicate notification p95 | Quiet GET p95 | Mixed GET p95 |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite WAL/FULL | 4.58 | 5.76 | 5.42 | 2.91 | 3.41 |
| Native global WAL | 9.06 | 11.08 | 10.82 | 2.48 | 5.87 |

Key and predicate notification p99 were 6.97 and 7.23 ms for SQLite and 13.24
and 13.32 ms for Native. The mixed GET tail was higher on both profiles in
this small sample. Sampled server RSS changed from 14.19 to 17.09 MiB on
SQLite and 12.17 to 14.98 MiB on Native. These are two process observations per
arm. Each arm initialized a fresh disposable database and retained the host's
OS file cache. The generic host metadata mentions copied fixtures for other
experiments. Compiler counts and new swap-outs were zero at the measured
boundaries. Shared-host scheduling and the small sample limit throughput and
isolation conclusions. [SQLite raw capture](sqlite/observations.jsonl) · [Native raw capture](native/observations.jsonl) · [SQLite summary](sqlite/summary.json) · [Native summary](native/summary.json)
