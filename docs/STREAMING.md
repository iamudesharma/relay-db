# Streaming

## Durable outbox

Each successful partition batch writes document change metadata and any
idempotency receipt in one SQLite transaction. A failed batch writes none of
these. An exact retry returns the receipt and creates no second event. The
durable metadata includes event and transaction IDs, tenant, partition and
shard, collection, record ID, operation, sequence, timestamp and schema
version. Fetch a document separately when its current body is needed.

SQLite is authoritative. The last 256 events per shard can be read from a
bounded in-memory ring when it covers the requested range and the durable
watermarks validate the cursor. The reader falls back to SQLite for older
pages and after restart. The last 4,096 events are retained per partition.
The durable floor detects expiry. A reader takes a SQLite snapshot of the
cursor bounds and registers for change notifications before reading for live
updates. A periodic verification read recovers from a missed notification.

A cursor carries the shard, storage generation, partition stream ID and
sequence. Restore changes the generation, invalidating cursors from the
previous storage history. A foreign, expired or invalidated cursor produces
`RESYNC_REQUIRED`. Read current state and start from a newly obtained
`event_head` cursor; a fully consistent state-and-cursor snapshot remains
planned. Ordering is by sequence within a physical shard, with gaps expected.
Clients deduplicate by event ID and save the cursor after applying a page.
Reconnecting from that cursor gives at-least-once delivery within retention.

HTTP `replay` without a cursor starts at the first event and requests
resynchronization if part of that history expired. WebSocket `subscribe`
without a cursor tails from the subscription's observed head. For replay to
live, pass the cursor from the last processed replay page. Keep using the same
filter when resuming. Collection, record, conversation and topic filters may advance a cursor past
nonmatching events. Conversation and topic labels are read from the body at
mutation time. Delete uses the pre-delete body. Older events may have no labels. A WebSocket page with an empty event list can still advance
the cursor. Timed-out sends close the socket.

## Ephemeral state

Ephemeral state stays in RAM and expires after its TTL. Operations support
full snapshots, compare-and-swap and atomic signed counters. Each partition
may keep up to 128 entries. The process allows up to 2,048 entries and each
value is at most 4 KiB. Admission discards expired entries and rejects new
entries at capacity. A separate WebSocket subscription streams replaceable
snapshots. Its buffer has 16 entries per watched partition, skips superseded snapshots
and emits `EPHEMERAL_GAP` if it falls behind. Fetch current keys to recover. A
text append checks the current version and UTF-8 byte offset, then publishes
the full reconstructed snapshot. A missed intermediate snapshot does not
lose text while the key remains live and within its 4 KiB quota. Ephemeral
state expires and has no durable replay.

## Tenant streams and the live-query boundary

Tenant readers select partitions after authenticated discovery. Their
subscriptions poll every 250 ms and have a separate ordered cursor per
partition. Cross-shard order is undefined. Named partition subscriptions
persist acknowledged positions and exchange single-use resume tokens.
Aggregate clients persist the returned vector of cursors.

Filtered change feeds support invalidation. They do not maintain arbitrary
query results. A label-changing update can enter or leave a predicate, and
changes to a sorted or limited query can move other rows into the result.
Joins, aggregates and moving membership also require a consistent initial
snapshot, change ordering and authorization for every affected row. RelayDB
keeps generic SQL live queries disabled. An application can replay changes
from its confirmed cursor and refetch the authorized document or page.
