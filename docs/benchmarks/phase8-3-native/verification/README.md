# Phase 8.3 verification

The test runs use the Apple Silicon development host, the checked-in lockfiles and cached dependencies. Workspace server integration tests used local loopback sockets.

| Verification | Evidence |
| --- | --- |
| Workspace default suite | [122 passed, two ignored](qualification-default.txt) |
| Workspace all-feature suite | [172 passed, three ignored](qualification-all-features.txt) |
| Workspace strict Clippy, default and all features | [Default](qualification-clippy.txt) · [All features](qualification-clippy-all.txt) |
| Workspace release build | [Build log](qualification-release.txt) |
| Native shared-WAL and secondary-index features | [71 passed](kernel-research-features.txt) |
| Embedded shared-WAL feature | [79 passed, three ignored](core-shared.txt) |
| Embedded multi-model feature | [76 passed, two ignored](core-multimodel.txt) |
| Standalone research targets | [Eight passed, one ignored](qualification-research.txt) · [Strict Clippy](qualification-research-clippy.txt) · [Fresh shared seed smoke](reseed-smoke.txt) · [Smoke data](reseed-smoke.json) |
| Checkpoint and recovery regression group | [33 passed](../checkpoint-verification.txt) |
| Shared segment startup and recovery | [11 passed](shared-kernel-startup-orphan.txt) |
| Shared backup and restore interruption | [Focused tests](qualification-shared-backup.txt) |

Ignored tests are child processes invoked by parent recovery tests. The all-feature workspace suite adds `shared_writer_process_fixture` to the two Phase 8.2 workspace children. The standalone research suite has its own subprocess fixture.

The final all-feature suite includes the grouped segment recovery regression, classified memory counters and a global catalog backup/restore covering durable voice context, graph adjacency, exact-vector retrieval, transactional secondary indexes and same-shard tenant isolation. It also pauses an admitted shared commit during backup and interrupts a format-3 restore after the first shard. The headline runtime executable was frozen before the startup-only orphan fix and classified reservations. The classified memory cases have a separate release fingerprint. [Runtime build inputs](../runtime-source.json) · [Classified build inputs](../component-profile-source.json)

Failure tests exercise modeled or process-level interruptions. The macOS dispatch probe measures synchronization calls. Physical interruption, controller and device behavior, and dedicated Linux and Windows performance remain separate validation work. [Durability contracts](../../../native/DURABILITY_CONTRACTS.md)
