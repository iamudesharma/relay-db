# Experimental document subscriptions

Enable `reactive-subscriptions` on `relay-cli` to serve reactive document watches
over the existing authenticated `relaydb.v1` WebSocket. The
`reactive_document_subscriptions` capability reports build availability.
The `reactive_predicate_subscriptions` flag reports support for the predicate
mode. A disabled build responds with `UNSUPPORTED_CAPABILITY`. In a build with the
feature, the HTTP command endpoint responds with `WEBSOCKET_REQUIRED` to these
controls. The existing document, subscription and tenant APIs retain their
contracts.

## Registration and consistency

Send the normal versioned request envelope over `/v1/ws`. The initial control
supports a direct primary key or a typed document page. Names, scalar equality,
inclusive numeric bounds, the primary interval and record selection follow the
typed planner. Use the existing `records` or `indexed_records` selection for a
query target. Aggregates are available through `query_documents`.

```json
{"version":1,"request_id":"watch-items","command":{"op":"reactive_subscribe","query":{"collection":"items","target":{"by":"query","query":{"scan_limit":64,"filters":[{"field":"state","value":"ready"}],"select":{"kind":"indexed_records","limit":8}}}}}}
```

For a key, use `"target":{"by":"key","id":"a-17"}`. A response contains
`subscription_id`, `cursor`, `snapshot`, `resume_token` and `expires_at`. A key
snapshot has `kind: "record"` with an optional versioned record. A typed snapshot
has `kind: "page"` with the ordinary bounded document query result and its
completeness flag. Both contain the event cursor paired with the data read in
the same SQLite transaction or Native snapshot. The follow-on replay begins
strictly after that cursor. A mutation during registration is represented in
the snapshot, in replay after its cursor, or in both as later state becomes
visible to a requery. The cursor boundary itself never skips a committed event.

## Delivery and backpressure

`reactive_changes` frames contain `subscription_id`, a standard durable event
`page`, and a new `resume_token`. Key watches filter by exact record identity.
The original `by: "query"` mode invalidates its authorized collection when any
record changes. Requery through the typed path to observe current predicate
membership after an insert, update or delete. This mode deliberately permits
extra rechecks and page changes affected by sort order. Notifications carry
durable event metadata and signal that the bounded result may have changed.
A page can contain only a cursor advance when intervening changes fall outside
the watch's filter. The cursor observes the partition stream generation and
increments in durable replay order.

### Predicate changes

Use `"by":"predicate"` in place of `"by":"query"` to request incremental
membership. It accepts the same typed scalar equalities, inclusive numeric
ranges and primary-key bounds. Registration returns `delivery: "predicate"`
when the bounded snapshot covers the whole result. The server tracks up to the
requested result limit, with a maximum of eight IDs and document versions. It
performs at most 32 point checks per page using the existing foreground permit
and read worker, with one decoded document live at a time. Incremental delivery
uses the same event IDs, sequence numbers and transaction IDs as durable replay.
The operation on the reactive view describes its membership effect.

| Operation | Meaning |
| --- | --- |
| `enter` | The changed document now matches. |
| `update` | A matching document has a new version and still matches. |
| `exit` | The document was deleted or stopped matching. |
| `invalidate` | Requery the watched scope and use a fresh registration to restore incremental checks. |

Unrelated changes can advance the cursor with an empty event page. Every page
still needs acknowledgment. For `enter` and `update`, fetch the authoritative
document if its content is needed. That fetch may see a later revision. Ordinary
event replay continues to return the original operation.

The outbox retains commit metadata. Incremental classification requires a
complete baseline, a single replay page through the head, at most one event per
changed ID in the scope, and a read snapshot at exactly that head. It falls back
to invalidations when those conditions fail, the result outgrows its configured
limit, or a foreground permit is unavailable. An incomplete initial snapshot
returns `delivery: "invalidate"`. An invalidate page latches that mode into the
signed checkpoint until a fresh registration. Historical transitions with two
changes to the same ID in one replay interval cannot be reconstructed from this
outbox. They remain available through ordinary durable replay and safe requery.
The design uses the existing storage and outbox formats on both engines.

### Shared evaluation

Build with `reactive-shared-evaluation` to opt in to evaluation reuse among
equivalent live watches. This flag includes `reactive-subscriptions`, and the
authenticated `reactive_shared_evaluation` capability reports availability.
All watches retain their own members, cursor, checkpoint, and acknowledgment.

Live predicate watches may join one in-flight replay for the same tenant,
partition, collection, route, and starting cursor. The shared registry releases
completed replay entries for fresh callers, so a later replay checks event
retention as usual. Watches may also reuse the membership versions computed at
the exact replay head. Reuse requires an identical normalized query fingerprint
and the same ordered changed IDs. Each joined credential receives the ordinary
collection authorization check before reuse and again after waiting. Existing
socket delivery checks apply to every frame. Projection entries retain only
optional document versions for up to one second. The outbox and checkpoint
formats stay compatible.

Each server registry has a cap of 128 entries. Saturation uses ordinary replay
or explicit invalidation when an eligible projection cannot be scheduled.
Errors from an initializer leave its computation available for another
waiter's credential and deadline. Canceled requests leave reclaimable entries.
Operator metrics count replay and projection attempts, reuses and capacity
fallbacks. Projected fields across unlike predicates, broader query routing,
and exact historical replay across repeated writes remain separate work.
[Focused tests and observed fan-out](benchmarks/phase16-iteration5-reactive/README.md)

Observed workflow status uses its own durable event topic. Document watches
advance their cursor through workflow status events and emit document deltas
for ordinary mutations, including workflow attachments. [Workflow contract](DURABLE_WORKFLOWS.md)

Each socket holds one reactive registration. Snapshot requests are limited to
16 KiB, a typed snapshot returns at most eight documents, and replay responses
carry at most 32 events per page. The sender holds one unacknowledged snapshot
or event page. Registering a snapshot uses the existing document-read permit.
Ongoing delivery uses the existing ordered, retention-bounded replay and
reader admission. Normal connection caps, rate limits and socket write limits
also apply.

After applying the snapshot or page, persist its resume token and send
`reactive_acknowledge` with `subscription_id` and `resume_token`. Repeating an
acknowledgment for the current cursor succeeds idempotently. A different or
expired checkpoint cannot advance the watch. After five seconds without the
matching acknowledgment, the server frees the registration and sends
`subscription_error` with `BACKPRESSURE`. If socket delivery blocks, the
existing timed send can close the connection. `reactive_unsubscribe` removes
the local registration without changing durable replay. A newly successful
registration on the same socket replaces the previous watch.

## Reconnect and scope

Reconnect by supplying the last applied `resume_token` in `reactive_subscribe`
with the same query. A successful resume returns `snapshot: null`. A checkpoint
binds the signed cursor to its credential and validated query serialization.
Predicate checkpoints encode bounded member IDs and versions alongside the
cursor. They carry no document bodies. A checkpoint taken before an
invalidation may replay an exact delta when the retained interval still
qualifies, or receive a safe invalidation when additional commits reached it.
The checkpoint expires within five minutes, bounded by credential expiry. Checkpoint
ownership stays with the client. Treat the token as private and keep it out of
logs. Clients that control a wider offline
window can take a new authorized snapshot after the token expires.

Delivery is at least once within the retained stream. Reusing an earlier
checkpoint can repeat events. Deduplicate applied events by their durable
event ID or by generation and sequence. When retention overtakes the supplied
cursor or restore changes stream identity, the server returns `RESYNC_REQUIRED`.
Take a fresh authorized snapshot before applying subsequent notifications. A
different credential or query cannot reuse the token. The socket checks live
grants on registration, replay and before sending. Credential expiry,
revocation and tenant purge close the socket. Data belongs to one partition
and one collection. The experiment uses local durable replay.

[Predicate verification and timing](benchmarks/phase16-iteration4-reactive/README.md) · [Historical reactive baseline](benchmarks/phase16-iteration3-reactive/README.md) · [Typed query semantics](STRUCTURED_QUERIES.md)
