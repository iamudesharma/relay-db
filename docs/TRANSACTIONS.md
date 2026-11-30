# Transactions

A partition batch runs in one immediate SQLite transaction on its assigned
shard. Conflicting inserts, missing update/delete targets and failed
compare-and-swap each abort the entire batch. Reads observe committed data.
An acknowledged success follows commit.

The writer may place several independently submitted batches in one SQLite
transaction so that a single WAL sync serves all of them. Each batch keeps its
own atomicity: if one fails, the shared transaction is rolled back and every
batch is replayed separately. A batch is acknowledged only after the group
commit succeeds, so no caller observes another caller's uncommitted writes.

Get a record revision through the versioned API. A compare-and-swap matches
the revision in the same statement that updates the record. Revisions advance
within the partition across updates, deletes and re-creation. Callers must
treat revisions as opaque and compare for equality.

An optional idempotency key stores the SHA-256 fingerprint of the canonical
ordered batch and its success receipt in the mutation transaction. JSON object
member order is ignored. A matching retry returns the persisted receipt, even
after restart. Reuse with different input returns an explicit error. Failed
transactions leave no key behind. Expiration and retention are tracked
separately.

An abandoned or canceled caller can leave a queued or running operation whose
commit succeeds. Retry an idempotent request with its original key and
payload when the result is unknown. SQLite synchronous FULL requests a WAL
sync for every durable commit. Durability depends on the local filesystem
and device respecting synchronization requests.
