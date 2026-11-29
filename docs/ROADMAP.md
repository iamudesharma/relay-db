# Roadmap

1. Database foundation. Verify CRUD, rollback, per-tenant isolation on a shared
   shard, persistent placement after expansion, and concurrent writes on two
   physical shards. Ship an embedded Rust API and a local CLI.
2. Real-time server. Add authenticated HTTP and WebSocket transports, a durable
   outbox, cursor replay, connection limits, and a Rust client. Verify that
   rollback produces no events and reconnect resumes committed changes.
3. Voice capabilities. Add bounded ephemeral state, session TTL, conversation
   APIs and optional WebRTC. Test simultaneous sessions and expiry.
4. Storage and administration. Add backups and restore drills, vector search,
   shard accounting and controlled tenant movement.
5. Hardening. Exercise process crashes, disk-full and corruption recovery,
   load, cross-platform builds and dependency scanning before release.
