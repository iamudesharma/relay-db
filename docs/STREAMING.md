# Streaming

Phase 2 will add a durable transactional outbox and WebSocket subscriptions.
Write the outbox rows in the same transaction as the data, and expose them only
after commit. Use shard-local sequence cursors and tenant-scoped replay with
at-least-once delivery. A reconnecting subscriber must deduplicate and may see
gaps in sequence numbers caused by other tenants. Phase 1 emits no events.
