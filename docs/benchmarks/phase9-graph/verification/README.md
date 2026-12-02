# Phase 9 regression verification

The measured graph candidate is the six-crate v2 source archive. A second suite covers the shared checkout, which also contains the agent, MCP and Studio work. Each macOS suite used a distinct clean Cargo target, locked dependencies, one compile job and serialized test execution. Neither suite wrote to the frozen Phase 8.5 soak executable. [Graph source and SHA-256 inventory](../qualified-source-v2.json) · [Graph source archive](../qualified-source-v2.tar.gz) · [Phase 8.5 executable and two-hour outcome](../../../PHASE8_6.md)

The runner records each command, working directory, UTC interval, exit status and available Rust test totals. Targeted feature checks repeat tests that also run with all features. The totals for those configurations overlap. [Runner](../../../../scripts/verify_phase9.py) · [Frozen candidate results](v2-suite/summary.jsonl) · [Shared workspace results](live-suite/summary.jsonl)

| macOS check | Frozen six-crate v2 | Shared ten-crate workspace |
| --- | ---: | ---: |
| Workspace formatting | Passed | Passed |
| Strict Clippy, default and all features, all targets | Passed | Passed |
| Default workspace tests | 131 passed | 163 passed |
| All-feature workspace tests | 248 passed | 284 passed |
| Standalone research formatting, strict Clippy and tests | 22 tests passed | Covered on v2 |
| Isolated storage / shared-WAL / graph-query feature tests | 8 / 5 / 11 passed | Covered by all features |
| Default workspace release build | Passed | Passed |

All 14 v2 verification steps exited successfully, including the graph-enabled CLI and all 11 standalone release examples. The final check reread all 196 v2 source files and the archive. The example hashes in the verification inventory identify these final all-feature builds. The measured performance executable is separately fingerprinted in the benchmark inventory. [Final checks and hashes](final-checks.json) · [Measured release inventory](../graph-slot-finished.json)

The shared checkout's 201 inventoried build inputs matched before and after the suite. The input inventory includes the dirty working-tree sources, manifests and lockfiles. The release records fingerprint the executables. [Shared inputs before](live-inputs-before.json) · [Shared inputs after](live-inputs-after.json) · [Shared CLI release](live-workspace-release.json) · [Frozen default CLI release](default-v2-release.json)

The default workspace lists two ignored child-process entry points. The all-feature workspace lists three, and the standalone research suite lists one. The supervising tests invoke these fixtures to exercise process termination and recovery. [All-feature output](v2-suite/tests-all-features.log) · [Research output](v2-suite/research-tests.log)

To reproduce the candidate checks, run these commands from the repository root with the locked crates available locally. The network integration tests require a loopback listener.

```sh
out="$(mktemp -d)"
mkdir "$out/source"
tar -xzf docs/benchmarks/phase9-graph/qualified-source-v2.tar.gz -C "$out/source"
cd "$out/source"
CARGO_TARGET_DIR="$out/build" CARGO_INCREMENTAL=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_DEV_DEBUG=0 \
    python3 scripts/verify_phase9.py "$out/results"
```

## Recovery and resource boundaries

The macOS fixtures cover both adapters, graph model and index rollback, historical reads, current metadata after reopening, bounded work, authenticated catalogs, finalized-turn fencing and event replay. The release history probe checks 4 KiB rejection and compares complete current results at 128 KiB and 2 MiB. It uses the same executable as the published scale and quality measurements. A preliminary debug probe had reused an earlier binary through Cargo's timestamp cache. Final v2 runs used fresh target directories and recorded executable hashes. [Release probes](../release-history-probe.jsonl) · [Candidate selection](../release-source-selection.json) · [Sustained replay and reopen checks](../../phase8-6-native/SEMANTIC_CONTROLS.md)

The two legacy SQLite fixture tests construct older schemas by removing tables from a fresh database. V2 includes the fixture setup for the graph table. The following patch documents the adjustment needed only to run the same tests against the older v1 archive. [Fixture patch](legacy-fixtures.patch)

## Client interoperability

The graph-enabled v2 release CLI opened a new default SQLite database. Over the same authenticated server, Python persisted a node, JavaScript read it and committed a preference, and Dart retrieved the preference and verified atomic deletion. The test exited successfully. The JavaScript SDK graph declarations also passed strict TypeScript checking. The machine used Python 3.13.2, Node 23.11.0, TypeScript 5.8.2 and Dart 3.13.0. The earlier local Dart installation became unavailable, so this check used a workspace-local copy of that release verified against the official SDK SHA-256. [Three-client output](sdk-v2-live.log) · [Exact command, CLI fingerprint and tool versions](sdk-v2-release.json) · [Dart archive provenance](dart-toolchain.json)

The SDK check uses the graph CLI and SDK source paths in the inventory. With the Dart packages resolved via `dart pub get --offline` in `sdks/dart`, invoke the following from the extracted archive.

```sh
python3 scripts/verify_phase9_sdks.py --relaydb "$out/build/release/relaydb" \
    --python /path/to/python-with-websockets --dart /path/to/dart
```

## Linux VM coverage

The operational ARM64 Linux VM tests covered 18 backup, migration, rollback and recovery cases on the original Phase 9 source. Compiler logs, image identity and binary hashes are preserved. The successful VM ran under Docker Desktop. Starting the earlier OrbStack attempt temporarily changed the selected Docker context, which was restored to `desktop-linux`. Dedicated Linux storage, Windows and physical power-loss qualification remain open. [Operational report](../../phase8-6-native/operations/report.md) · [Linux operational logs](../../phase8-6-native/operations/linux-desktop-functional.log)

On the corrected v2 source, the existing Docker Desktop ARM64 VM passed 28 additional graph tests. They exercised indexed traversal, historical reads, the 128 KiB reopen regression, merged preferences, queued authorization, voice fencing, transactional rollback and ambiguous WAL recovery. All 196 source hashes matched before and after the run. The inventory records all six test binaries. [Linux graph output](linux-v2-graph.log) · [Source and executable hashes](linux-v2-graph-fingerprint.json)
