# Predicate subscription verification

The opt-in predicate target applies existing scalar and numeric predicates to
committed document changes on the authenticated WebSocket. It replays event
metadata in order and point-checks the changed records at exactly the replay
head. Signed cursors carry at most eight member IDs and versions. The old key
and collection-invalidation targets remain available. [Delivery contract](../../REACTIVE_SUBSCRIPTIONS.md)

The two-backend WebSocket suite covers entry, exit after update and delete,
matching updates, unrelated changes, multi-record transaction ordering,
restricted credentials, duplicate delivery after restart, incomplete or
overflowed membership, and repeated-ID invalidation. The existing socket tests
cover retention, backpressure, revocation and purge. A deterministic storage
test commits between cursor and snapshot page reads and verifies that a
point-check at the stale cursor declines to classify the change.
[Dual-backend WebSocket tests](websocket-final.log) · [Native-only barrier](native-snapshot.log) · [Disabled build](disabled-websocket.log)

```sh
cargo test --locked --offline -p relay-server \
  --features native-shared-wal,reactive-subscriptions --test reactive_documents -- --test-threads=1
cargo test --locked --offline -p relay-core --no-default-features \
  --features native-shared-wal,reactive-subscriptions --lib reactive_documents -- --test-threads=1
cargo test --locked --offline -p relay-server --test reactive_documents -- --test-threads=1
```

## Local observation method

Each timed arm uses a fresh disposable database and the same release executable,
four physical shards and one tenant. A paced authenticated HTTP driver cycles
through insert or reentry, unrelated update, member update, exit and another
unrelated update. Each round waits for all watches to receive and acknowledge the
durable cursor. The script records dispatch lateness against the original round
schedule. The quiet foreground lane sends an independent point GET every 80 ms.
The mixed lane repeats those reads while writes and watches are active. Each
watch has its own authenticated WebSocket, so socket and registration counts
are equal in this fixture. Native uses global WAL and SQLite uses WAL/FULL.
The operator metrics are retrieved through a separate loopback-only listener.
The shared foreground admission pool retains its two permits. The capture
records both latched invalidations and the memory-search admission counter.

The comparison measures notification and cursor delivery with ordinary
collection invalidations as the control. It excludes the extra application
requery a client would ordinarily issue on that path. Context and voice
requests are addressed in separate integration evidence. The screen is local,
paced and acknowledgment-limited, with no claim about sustained capacity.

```sh
out=docs/benchmarks/phase16-iteration4-reactive
bin=target/phase16-iteration4-dual/release/relaydb
sdks/python/.venv/bin/python scripts/phase16/predicate_subscriptions.py \
  "$bin" native predicate "$out/native-predicate-4x12" --subscribers 4 --rate 12
```

Use the recorded `status.txt` order and the count and write rate in each arm
name to repeat all ten arms. `captures.sha256` identifies the driver and raw
captures. The executable hash and host observations are in every
`observations.jsonl` configuration record. [Frozen source](../phase16-parallel-iteration4/source/source.json)

## Results

All ten serial arms completed 20 durable writes each and reconciled all 720
expected frames. There were no unresolved writes or socket errors. Each arm
also completed 20 quiet and 20 mixed foreground GETs. Latencies below are p95
milliseconds from client dispatch. Cursor-only pages were still delivered and
acknowledged.

| Backend | Mode | Watches × writes/s | Frames | Cursor-only | Invalidated watches | Notification | HTTP write | GET quiet → mixed |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite | Query | 1 × 8 | 20 | 0 | 0 | 9.06 | 8.88 | 2.58 → 2.60 |
| SQLite | Predicate | 1 × 8 | 20 | 8 | 0 | 3.90 | 3.56 | 2.53 → 2.48 |
| Native | Query | 1 × 8 | 20 | 0 | 0 | 9.29 | 9.08 | 2.22 → 2.71 |
| Native | Predicate | 1 × 8 | 20 | 8 | 0 | 9.24 | 8.74 | 2.46 → 2.36 |
| SQLite | Query | 4 × 12 | 80 | 0 | 0 | 4.49 | 4.17 | 2.31 → 2.99 |
| SQLite | Predicate | 4 × 12 | 80 | 16 | 2 | 10.32 | 8.30 | 2.97 → 3.17 |
| Native | Query | 4 × 12 | 80 | 0 | 0 | 9.90 | 9.58 | 2.23 → 2.72 |
| Native | Predicate | 4 × 12 | 80 | 17 | 2 | 10.16 | 9.33 | 2.65 → 2.37 |
| Native | Query | 8 × 8 | 160 | 0 | 0 | 11.63 | 9.99 | 3.86 → 4.86 |
| Native | Predicate | 8 × 8 | 160 | 24 | 6 | 11.49 | 9.16 | 2.65 → 3.13 |

At one watch per engine, every predicate transition matched the reference
sequence and eight unrelated writes advanced only the cursor. Serialized
notification payload declined from 24,228 to 22,151 bytes, including the larger
membership token. Two of four predicate watches latched `invalidate` on both
engines, with two memory-search permit refusals recorded on each. Six of eight
Native predicate watches latched `invalidate`, with six permit refusals. The
original query watches recorded zero memory-search refusals at the same loads.
These counts identify shared foreground permit contention during fan-out. They
show successful fallback delivery and leave multi-watch incremental capacity
open. No permit or queue capacity changed.

The prior Native foreground GET observation increased from 2.48 to 5.87 ms.
Here the largest Native increase was the eight-watch query control, from 3.86
to 4.86 ms. The eight-watch predicate arm mostly delivered invalidations, so
its mixed GET result cannot establish foreground isolation with eight exact
watches. Write-latency variation across short arms also limits causal claims
about engine or mode. Sampled server RSS ranged from 11.92 to 17.14 MiB on
SQLite and 13.00 to 16.20 MiB on Native across the two sample points per arm.
Every arm observed zero active compiler processes at its boundaries and zero
additional swap-outs. Dedicated or sustained fan-out qualification remains open.

Workflow state uses internal silent records. Workflow status has no public
durable feed in this milestone and is outside these document measurements.
