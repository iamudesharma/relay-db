# Protocol

Phase 1 accepts typed Rust operations and local CLI JSON. The CLI's
`transact` command accepts a JSON array of mutations on stdin. Tenant
commands derive identity from an authenticated session.

Phase 2 will define a versioned request envelope with request IDs and typed
commands. HTTP and WebSocket are planned adapters over a shared dispatcher.
