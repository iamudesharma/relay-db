# Phase 8.5 regression results

| Executed check | Result |
| --- | --- |
| Workspace tests, default features | 130 passed, 2 ignored. [Log](workspace-default.txt) |
| Workspace tests, all features | 207 passed, 3 ignored. [Log](workspace-all-features.txt) |
| Standalone research with all targets | 15 passed, 1 ignored. These include diagnostic accounting, queue configuration, and compression fixture checks. [Log](research-tests-qualified.txt) |
| Targeted native feature combinations | Native storage 17 passed, shared WAL 5 passed and 1 ignored, multi-model 1 passed. [Native](native-only.txt) · [Shared](shared-runtime.txt) · [Models](multimodel.txt) |
| Workspace formatting, Clippy, release | Passed formatting and strict Clippy with default and all features, and built the release workspace. [Formatting](workspace-format.txt) · [Default Clippy](clippy-default.txt) · [All-feature Clippy](clippy-all-features.txt) · [Release](workspace-release.txt) |
| Standalone formatting, Clippy, release | Passed formatting and strict Clippy for all standalone targets. Built all three measurement executables in release mode. [Formatting](research-format-qualified.txt) · [Clippy](research-clippy-qualified.txt) · [Build](examples-release.txt) · [Executable hashes](executables.txt) |

The initial standalone compile failed on an indexed array literal inside the compression probe's JSON macro. The corrected example computes the size field before constructing the same graph record. The workspace and runtime source inputs are identical across those builds. Both source archives were restored and checked, and the original three-window native candidate and the two-hour capture keep their own fingerprints. [Initial build error](research-tests.txt) · [Qualified source inventory](../qualified-source-archive.txt) · [Source archives and reproduction](../README.md) · [Soak provenance](../phase84-capture-integrity.jsonl)

The workspace suite includes process-crash and injected durability failures, snapshot retirement, idempotency, packed event replay, tenant isolation and backup/restore. The ignored process fixtures are exercised by their supervising tests. Physical power-loss qualification and cross-platform results remain open.
