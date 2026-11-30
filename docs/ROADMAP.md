# RelayDB implementation roadmap

The follow-up architecture review governs any conflicting earlier proposal. The
[correctness contracts](CORRECTNESS_CONTRACTS.md) record the decisions.
[TODO.md](../TODO.md) is the implementation checklist. Each phase must ship
executable code and tests, update its guarantees and verification evidence, and
leave unfinished items open. Validate the kernel before advancing transports
or voice features.

| Phase | Deliverable | Exit criteria |
| --- | --- | --- |
| 0 | Correctness contracts | Routing, transaction, durability, resource, cursor, fencing, lifecycle and security contracts are recorded. |
| 1 | Database kernel | Verify physical write overlap, legacy migration, partition isolation, versioned mutations, atomic idempotency, bounded admission and backup/restore. |
| 2 | Real-time runtime | Serve HTTP/WebSocket with authenticated replay, crash recovery, flow control and a bounded RAM-only event path. |
| 3 | Voice coordination | Verify interrupt-versus-commit ordering, stale-frame rejection, restart fencing, TTL and playback/context behavior. |
| 4 | WebRTC and SDKs | Verify optional DataChannels and Rust, Python, JavaScript and Flutter reconnection and interoperability. |
| 5 | AI memory and administration | Benchmark retrieval; validate lifecycle, coordinated backups and controlled tenant migration. |
| 6 | Production hardening | Publish reproducible fault, security, cross-platform, sustained load and release evidence. |
| 7 | Native Rust storage research | Compare engines against the SQLite correctness and performance baseline before adopting one. |

## Native storage and multi-model roadmap

| Phase | Deliverable | Status |
| --- | --- | --- |
| 8.0 | Native kernel with persistent B+tree, WAL, snapshots and group commit | Experimental implementation available |
| 8.1 | Indexed reads, reduced footprint and overflow storage | Substantial progress. Acceptance remains open |
| 8.2 | Native runtime acceleration, shared durability and secondary indexes | Current priority. See the [Phase 8.2 report](PHASE8_2.md) |
| 9 | Property graphs, temporal relationships and graph traversal | Experimental foundation can begin |
| 10 | Exact retrieval, HNSW, SIMD and BM25 | Experimental foundation can begin |
| 11 | Unified GraphRAG with graph, vector and structured retrieval | Planned |
| 12 | Voice-agent memory with preferences, evidence, temporal facts and extraction | Planned |
| 13 | Expand Python, Flutter, Rust and TypeScript interfaces and native bindings | Planned expansion |

SQLite remains the production default. Native backend promotion requires
matched correctness, operational, durability and performance evidence.

The current Cargo workspace has functional core and CLI crates. As interfaces
stabilize, extract storage, runtime, protocol, server and client crates where
the implementation warrants them. Keep optional voice, vector and WebRTC
modules out of the core storage dependency graph.
