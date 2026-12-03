# Phase 15.2 stabilization evidence

## Native-only application release

**Implemented and verified on Apple Silicon.** The isolated Native release had zero SQLite-related normal or build dependencies, dynamic libraries, static symbols, or Cargo build artifacts. The SQLite-default dual build detected both bundled SQLite crates, static SQLite symbols, and SQLite database and active WAL headers. The extracted Native ZIP matched the audited Native executable exactly. The Phase 15.1 application independence failure remains attached to its earlier executable. [Release fingerprints](native-independence-final/summary.json) · [Native link audit](native-independence-final/native-link-audit.json) · [SQLite control link audit](native-independence-final/sqlite-link-audit.json) · [Native package](native-independence-final/native-package.json) · [Phase 15.1 evidence](../phase15-1-stabilization/independence/README.md)

Use fresh, separate target directories and a frozen source checkout. Build both candidates before timed workload controls. The compatibility build uses default features and SQLite WAL/FULL. The no-default-feature Native build is experimental. [Source hashes](candidate-source/source.json) · [Source archive](candidate-source/source.tar.gz) · [Native independence audit](../../native/NATIVE_INDEPENDENCE.md) · [Production acceptance](../../PRODUCTION_READINESS.md)

```sh
cargo build --locked --release --target-dir target/phase15-2-dual -p relay-cli \
  --features graph,native-shared-wal,studio
cargo build --locked --release --target-dir target/phase15-2-native-only -p relay-cli \
  --no-default-features --features graph,native-shared-wal,studio
sdks/python/.venv/bin/python scripts/package_release.py \
  target/phase15-2-native-only/release/relaydb aarch64-apple-darwin --native-only \
  --output target/phase15-2-local-package/native
sdks/python/.venv/bin/python scripts/phase15_2/verify_native_only.py \
  docs/benchmarks/phase15-2-stabilization/native-independence \
  --sqlite-target-dir target/phase15-2-dual --sqlite-features graph,native-shared-wal,studio \
  --native-target-dir target/phase15-2-native-only \
  --native-archive target/phase15-2-local-package/native/relaydb-0.1.0-aarch64-apple-darwin.zip
```

The authenticated Native fixture verified documents, cross-tenant isolation, structured queries, graph and vector search, lexical search, GraphRAG, persistent memory, durable voice and event replay. Four Native shard files and `catalog.native` appeared in live and restored roots. The format 4 archive used `catalog.archive` and four `shard.archive` streams. All inventories were free of SQLite database or journal signatures. Ordinary restore fenced the prior replay cursor and recovered the acknowledged events, document, voice turn and memory update. On both builds, forced process exit after an unread acknowledgement recovered two documents and two events. The original mutation retried without reapplying it, and a changed mutation with the same key returned `IDEMPOTENCY_CONFLICT`. [Native runtime report](native-independence-final/native-runtime.json) · [Live files](native-independence-final/native-running-files.json) · [Archive files](native-independence-final/native-archive-files.json) · [Restored files](native-independence-final/native-restored-files.json) · [Native lost acknowledgement](native-independence-final/native-lost-ack.json) · [SQLite lost acknowledgement](native-independence-final/sqlite-lost-ack.json)

The first proof attempt stopped when the fixture expected `checkpoint` to succeed. The existing CLI command is a SQLite maintenance surface, as are `doctor` and `migrate`. The final proof checks explicit rejection of all three commands on Native and exercises backup and recovery through the supported CLI. The stock package smoke also failed on `doctor` for Native. The opt-in Native smoke verifies Native catalog, archive and restore, and the default SQLite smoke still requires `doctor`. [Initial proof](native-independence-initial/summary.json) · [Stock packaging failure](builds/native-stock-package.log) · [Native package smoke](builds/native-opt-in-package.log) · [SQLite default smoke](builds/sqlite-default-smoke.log)

Use `--source-archive` to register the frozen source archive digest. Supply a new output directory for each attempt so failed evidence stays available. The verifier uses `otool` and `nm` on macOS or `readelf` and `nm` on Linux and requires an unstripped host release build. Keep raw results and source and release fingerprints together. The probe assesses an application binary and its filesystem behavior. Dedicated sustained workloads, deployment hardware durability and publication have separate gates. [Distribution gates](../../DISTRIBUTION.md#phase-15-release-evidence)

The existing packager can stage a local experimental Native ZIP with `--native-only`. The verifier checks its checksum and manifest, matches the contained executable digest to the audited Cargo artifact and runs the probes using the extracted bytes. The approved production archive still requires its release-matched SQLite MCP reports. [Packager](../../../scripts/package_release.py) · [Archive checks](../../../scripts/verify_release_archive.py)

## Legacy Native archive conversion

**Implemented and verified locally.** The pinned Phase 15.1 independent WAL format 2 and global WAL format 3 CLI fixtures both converted to fresh Native format 4 roots. Native-only startup required explicit conversion from the original catalog. Conversion preserved each original archive byte for byte. The Native-only executable reopened the converted and restored roots with the original authorized credential and verified the original document and idempotency receipt. Revoked credentials remained denied. Focused tests additionally verified interruption handling, active event cursors, one-time resume state and pending tenant purge recovery. Deployment-layout migration and rollback retain separate operational qualification. [Focused evidence](archive/README.md) · [Pinned release conversion capture](archive/final-release-cli.json)

```sh
sdks/python/.venv/bin/python scripts/phase15_2/verify_legacy_native_archive.py \
  --frozen target/phase15-1-frozen/relaydb \
  --compatibility target/phase15-2-dual/release/relaydb \
  --native target/phase15-2-native-only/release/relaydb
```

## Matched local controls

**SQLite passed. Native failed the zero-scheduling-miss gate.** The wrapper reuses the archived Phase 15.1 arrival driver at 60 workflows/s with its bounded queue, 20-second warmup and three-minute windows. It alternates execution order over multiple repeats and accepts the optional pinned Phase 15.1 executable as a reference. The final series ran one arm per backend. The current binaries emit opt-in catalog call and refusal counts and queue and service durations. A request can include multiple catalog calls, so these are per-request totals. The measured warm-cache HTTP windows had no catalog calls. The embedded fixture measured the separate cold and mutation paths. [Measured report, reconciliation and recovery](local-controls/report.md) · [Driver](../../../scripts/phase15_2/measure_catalog.py) · [Reference workload](../phase15-1-stabilization/local-controls/report.md)

```sh
sdks/python/.venv/bin/python scripts/phase15_2/measure_catalog.py \
  docs/benchmarks/phase15-2-stabilization/local-controls \
  --sqlite target/phase15-2-dual/release/relaydb \
  --native target/phase15-2-native-only/release/relaydb \
  --repeats 1
```

The embedded catalog control measured both backend selections from one locked dual release example. It records cold and cached authentication, grant lookup, provisioning, rotation, named subscriber updates, concurrent catalog mutation, overlapping document writes, startup, clean reopen, backup, restore, file sizes and process RSS. Both arms passed their recovery checks. [Embedded measurements](embedded-catalog/report.md)

```sh
CARGO_TARGET_DIR=target/phase15-2-dual cargo build --locked --release \
  -p relay-core --features native-shared-wal --example phase15_2_catalog
python3 scripts/phase15_2/measure_catalog_embedded.py new-embedded-catalog \
  target/phase15-2-dual/release/examples/phase15_2_catalog native
python3 scripts/phase15_2/measure_catalog_embedded.py new-embedded-catalog \
  target/phase15-2-dual/release/examples/phase15_2_catalog sqlite
```

## Permit diagnostics follow-up

The follow-up traced individual foreground and context permits and carried reader timing into spawned graph and retrieval tasks. Both backends completed every paced read. Simultaneous arrivals reproduced permit refusals and identified both holders at every rejection. Each three-minute mixed repeat completed 10,799 of 10,800 workflows with zero scheduling misses on the existing bounded-refusal profile. The original Native failure and dedicated-host acceptance remain open. [Instrumentation, results and reproduction](permit-diagnostics/report.md)

## Verification and restart correction

The final verification passed 197 default workspace tests, 363 all-feature workspace tests, 80 focused Native-only tests and 23 standalone research tests. Formatting, strict Clippy and locked release builds passed. The isolated SQLite-only command defaulted to WAL/FULL and created a SQLite catalog. Live SDK, CLI, MCP, expiry and macOS Studio covered the frozen releases. The final Native Studio attempt timed out on accessibility history once and passed on the same binaries in an isolated retry. [Default sweep](workspace-repeat/summary.jsonl) · [Final workspace checks](workspace-final/summary.jsonl) · [Standalone checks and prior attempts](workspace/summary.jsonl) · [Native-only tests](verification/native-bootstrap-tests.log) · [SQLite-only runtime check](verification/sqlite-only-runtime.json) · [Final live checks](verification/interop-final.exit) · [Native Studio retry](verification/studio-final-native-repeat.log)

A preflight review reproduced an interrupted first catalog commit by opening an empty Native engine before catalog metadata existed. The fix allows bootstrap to resume when the recovered engine is empty and the root has no shard state. The old packages, source and smoke evidence retain their original fingerprints. The waiting benchmark launcher was stopped before timed work, then the corrected releases passed the independent proof, legacy conversion and live checks. [Preflight fingerprints](prebootstrap-binaries.sha256) · [Queued benchmark correction](verification/superseded-benchmark-queue.log) · [Final archive and source](candidate-source/source.json)

## Sustained qualification

**Externally blocked.** The configured benchmark environment has no identified authorized dedicated target. Preserve the earlier shared-host failures and the serial three-minute matched controls. The SQLite 20-minute and two-hour acceptance windows require a dedicated host. Native strict zero-refusal storage qualification, deployment-layout recovery and physical power-loss testing retain independent criteria. [Phase 15.1 matched controls](../phase15-1-stabilization/local-controls/report.md) · [Current host preflight](host-preflight.json) · [Independent Native gates](../../native/PRODUCTION_READINESS.md#phase-15-native-gates)
