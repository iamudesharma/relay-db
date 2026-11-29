# Implementation status

Phase 1 includes the Cargo workspace, embedded runtime, SQLite adapter,
persistent catalog, independent shard writers and reader pools, tenant keys,
document CRUD, atomic write batches, administrative parameterized read SQL
and the local CLI. The integration suite covers tenant isolation, rollback,
routing after expansion, concurrent physical writes, strict SQL authorization,
and process restart with an unclean WAL.

The initial real-time MVP still requires the server, authenticated HTTP and
WebSocket transports, durable subscriptions, cursor replay and an example.
Load and cross-platform validation are pending.
