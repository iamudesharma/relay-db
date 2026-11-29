# Transactions

A tenant write batch runs in a single immediate SQLite transaction on the
tenant's assigned shard. Insert conflicts and missing update/delete targets
abort the entire batch. A successful response follows commit. Reads observe
committed data and do not participate in write batches.

A canceled caller may leave a queued/running operation that commits. Phase 1
does not offer automatic retries. Cross-shard atomic operations have no public
entry point. SQLite synchronous FULL requests a WAL sync for every commit.
Durability depends on the local filesystem and device respecting sync requests.
