# Experimental embedded runtime

Enable the `relay-core/native-storage` feature and set
`Options::native_storage = true` on a fresh dedicated data root. The catalog
continues to use SQLite for routing, credentials and administrative metadata.
Document shards use native files. The persisted layout marker protects
existing roots and prevents reopening native roots as SQLite.

The document path shares authentication, admission, priority scheduling,
shard lifecycle and event notification with the SQLite runtime. It supports
scoped document operations, atomic versions, idempotency and event replay.
Voice and memory use native shard records through the existing coordinator.
See [voice and memory parity](VOICE_PARITY.md). SQL and SQLite-specific
maintenance require the SQLite backend.
Phase 8.2 sends each approved scheduler group to the native committer.
Independent requests can share a WAL synchronization barrier. Single-submitter
workloads still send one request at a time. See [runtime group commit](RUNTIME_GROUP_COMMIT.md).

The Phase 7.2-style runtime capture compares real document operations at the
same offered rate. It does not cover voice or general secondary indexing.

The adapter evaluates repeated mutations against a transaction-local view.
Each event uses the body relevant to that mutation. For a delete this is
the pre-delete body, including labels from an earlier mutation in the same
request. The outbox head is checked alongside the record and revision
predicates. A duplicate insert rolls back the request and its events.
