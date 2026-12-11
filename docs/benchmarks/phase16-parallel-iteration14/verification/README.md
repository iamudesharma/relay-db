# Iteration 14 correctness evidence

## Native local WAL prefixes

The test stages five records with the production WAL encoder and invokes the production scanner and replay callback on every prefix of the resulting 8,412-byte stream. The three transactions have a leaf image, an image-free commit, and an overflow image with one retired page ID, respectively. The oracle uses the fixture's commit boundaries and expected sequence numbers, root IDs, retired IDs and image bytes. All 8,413 prefixes and 4,120 individually flipped payload bytes in the final transaction passed. The replay reservation was 1,024 bytes.

A validated complete image frame only extends the pending map keyed by transaction ID. A validated complete commit frame removes its transaction's pending entry and calls the apply callback. By induction on complete frames, all previously complete transactions have been applied in sequence and the remaining pending map contains exactly the images of complete frames whose commit has not been applied. Finishing at a proper prefix preserves that statement because the scanner stops before visiting the incomplete frame. An invalid checksum returns an error before the same frame can stage an image or apply a commit. This proof assumes a well-formed sequenced WAL prefix and sufficient pending metadata budget. The engine allocator assertions separately check that uncommitted complete overflow images leave the reopened allocator frontier unchanged.

The finite test checks a leaf, one overflow image, an image-free commit and a retirement record. Its negative controls change bit zero of each payload byte independently. Frame-header mutations, multiple outstanding transaction groups, physical device behavior and the shared compact WAL format have separate evidence. [Production scanner and exact-prefix test](../../../../crates/relay-storage-native/src/wal.rs) · [Allocator recovery fixture](../../../../crates/relay-storage-native/tests/recovery.rs) · [Kernel run](kernel.log)

## Native live publication and pinned snapshots

The engine stages replacement images, appends and synchronizes the WAL, publishes the new generation and then sends the success receipt. A sync error poisons the live writer. Recovery inspecting bytes that survived the sync error can subsequently install the complete transaction. The test crosses two pause points, two times to release the original pin, and three barrier outcomes across 12 schedules. Its oracle compares a new overflow value, a deletion of an existing overflow value, and an inline insertion. Each schedule takes a second snapshot while the writer is blocked. When synchronization succeeds, checkpoint runs while the second pin is live. An acknowledged write survives simulated power loss. Either the complete transaction or the previous map reopens after failed sync, depending on the injected persistence result.

The independent breadth-first model reached 110 states and checked 288 transitions for one update, two pin slots, one crash and reopen, and three sync outcomes. It finds three shortest counterexamples after a defective transition is enabled independently. Stage, append, publish before sync exposes an undurable root. Stage, append, acknowledge before sync acknowledges undurable data. Pin, stage, append, sync and replace pinned storage changes a live historical snapshot. The simulation explores the protocol state space. The Rust fixture establishes production correspondence at the listed pause points, checks both ambiguity outcomes and uses the real commit, snapshot, checkpoint and recovery paths. The device is modeled by separate volatile and durable byte buffers, with exact barriers and all-or-nothing failed sync persistence for this experiment.

With the stated fair return of a healthy I/O barrier, the writer progresses from staging to receipt. The tests release each gate explicitly and use five-second deadlines to expose blocked passes. The model has one transaction, up to two held snapshots and one crash. It leaves multi-shard order, arbitrary worker schedules, and actual storage-device power loss open. The independent tool check found no local TLC or Kani command or Loom source cache. The archived standalone Python run and Rust fault-injection runs supply the bounded evidence. [Engine](../../../../crates/relay-storage-native/src/engine.rs) · [Production fixture](../../../../crates/relay-storage-native/tests/power_model.rs) · [Model](../../../../scripts/phase16/model_local_publication_i14.py) · [Counterexample output](local-publication-model.json)

## Interrupted archive publication

The existing Native two-shard process-exit test now cuts backup and restore at two points each. Child exit occurs after the first shard and before destination completion after final output writes. At the late backup cut, the manifest already exists. Discovery and manifest reading both reject it while the incomplete marker exists. The partial restore also refuses ordinary database open. Quarantine keeps the marker and allows the same path to be retried. The restored credential authenticates and resolves to the original shard after both retries. The failure assumes a process exit with host filesystem behavior. Physical loss of directory metadata and further shared-domain cuts remain open. [Archive code and subprocess test](../../../../crates/relay-core/src/backup.rs) · [All-feature archive run](archive-all.log)

## Consolidation audit

| Policy or operation | Callers and compatibility | Result |
| --- | --- | --- |
| Final authorization before derived snapshot replacement | Collection linear and IVF rebuilds, bounded IVF delta publication, and persistent-memory linear snapshots use the same framed-file staging wrapper. Each caller previously checked its authority and called rename after the stage was synchronized and closed. Memory verifies the staged file before that check, and collection base publication removes its old overlay before the containing-directory barrier. | Three check-and-replace copies now use one crate-internal staging method. The method performs one check and one rename using a borrowed path and a stack closure. The runtime edit adds 10 physical lines across the four files, including the new signature and documentation. |
| Resolve one pending-transaction slot during WAL replay | Native kernel replay holds page-image offsets and reservation ownership in a transaction-keyed map. Both scanner behavior and empty-commit semantics are feature-independent. | One entry lookup replaces entry lookup followed by repeat hash lookup and an expect. Existing map and vector allocations and reservation sizes are preserved. The runtime edit adds zero physical lines. |

Durable jobs and workflows already share internal transaction staging and lease/claim transitions. Inbox commits carry an additional document-read fence. Tool attempts and checkpoints use distinct ownership, retry and conflict semantics. Removing those branches would require policy changes. SQLite backup and Native backup share the incomplete-marker publication path. Their inventory and persisted identity validation depend on the backend. The affected tests cover derived file compatibility, WAL recovery, archive retry and protected publication. [Derived default unit run](derived-default.log) · [All-feature disk vector run](derived-native.log) · [Power and recovery run](kernel.log)

The identical physical Rust scope grew from 88,531 to 89,603 workspace source lines and from 138,473 to 140,310 overall Rust lines. The snapshot taken at the start of the architecture subtask had 88,610 workspace source lines. The 89,587-line snapshot precedes the final checkpoint reservation regression and fix. Source counts include in-progress feature changes and inline tests, while the isolated policy edits above exclude inline tests. The initial disk test command used a nonexistent integration target and was rerun with its verified Cargo name. The negative registry checks rejected five intentionally invalid registries. [Comparable source counts](source-comparison.json) · [Final inventory](source-final.json) · [Initial Cargo target error](derived-native-initial-target-error.log) · [Registry negative controls](registry-negative-controls.json) · [Source checksums](sources.sha256) · [Test binary checksums](test-executables.sha256)

A text diff of `crates/*/src` Rust files in the two frozen package source
archives records 1,174 additions and 102 deletions. This includes physical
comments and inline tests and excludes the archives' macOS metadata.
[Archive diff counts and identities](runtime-archive-diff.json)

## Reproduction

```sh
cargo test --locked -p relay-storage-native --lib --test recovery --test power_model
cargo test --locked -p relay-core --lib derived_vector_files
cargo test --locked -p relay-core --all-features --lib backup::tests::abrupt_native_backup_and_restore_can_be_retried_at_the_same_paths
cargo test --locked -p relay-core --all-features --test phase10_1_disk
PYTHONDONTWRITEBYTECODE=1 python3 scripts/phase16/model_local_publication_i14.py
PYTHONDONTWRITEBYTECODE=1 python3 scripts/phase16/iteration12_audit.py
```
