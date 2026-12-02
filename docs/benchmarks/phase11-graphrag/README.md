# Phase 11 evidence and reproduction

The timed release uses an archive of the runtime, SDKs and benchmark code. The first archive is preserved with its failed operator telemetry compile. The second archive fixes serialization at the trusted operator boundary. The timed mixed driver seeds tenants serially before opening the arrival windows. The earlier parallel seeding smoke encountered a generic overload. [Timed source inventory](candidate-v2/source.json) · [Timed executable and build](release.json) · [Driver hashes](workload-drivers.json) · [Rejected build](cli-release.log) · [Parallel seeding failure](mixed-smoke.console.log) · [Serial seeding smoke](mixed-smoke-serial.jsonl)

Published HotpotQA source data and model weights are supplied locally. Use the SHA-256 digests and selected case IDs in the corpus manifest. The original publisher's CMU hostname did not resolve from the qualification machine. The capture used the publisher's Hugging Face Parquet distribution. [HotpotQA dataset](https://huggingface.co/datasets/hotpotqa/hotpot_qa) · [Corpus manifest](hotpot-corpus.json)

```sh
repo="$PWD"
work="$(mktemp -d)"
mkdir "$work/src"
tar -xzf "$repo/docs/benchmarks/phase11-graphrag/candidate-v2/source.tar.gz" -C "$work/src"
cd "$work/src"
export CARGO_TARGET_DIR="$work/build" CARGO_INCREMENTAL=0
cargo build --release --locked --offline -p relay-cli -p relay-client \
  --features relay-cli/graph,relay-cli/native-shared-wal,relay-cli/studio,relay-client/graph \
  --bin relaydb --example phase11_graphrag
cd "$repo"
python3 scripts/phase11/prepare_hotpot.py /path/to/validation.parquet /path/to/e5-model.onnx \
  /path/to/e5-tokenizer.json "$work/encoded.jsonl" "$work/corpus.json"
sdks/python/.venv/bin/python scripts/phase11/hotpot_bench.py "$work/encoded.jsonl" "$work/hotpot-sqlite" \
  --relaydb "$CARGO_TARGET_DIR/release/relaydb" --backend sqlite
sdks/python/.venv/bin/python scripts/phase11/mixed.py "$work/mixed-sqlite.jsonl" \
  --relaydb "$CARGO_TARGET_DIR/release/relaydb" --backend sqlite \
  --rates 12 60 120 180 360 --seconds 20 --sustained 180
```

Run corresponding native arms with `--backend native` and separate output paths. The quality cases ran SQLite first and native second. The mixed workload ran in the reverse order. The drivers use disposable data roots and authenticated loopback requests on four physical shards. The native CLI uses global shared WAL with its configured durability defaults. Benchmark preparation uses one ONNX CPU thread and precomputes all embeddings outside database timing. The mixed fixture records operator and process metrics independently of client request latency. [Experimental scope](../../graphrag/BENCHMARKS.md)

| Backend | Raw held-out requests | Held-out summary | Pinned release interoperability |
| --- | --- | --- | --- |
| SQLite | [JSONL](hotpot-sqlite/requests.jsonl) | [JSON](hotpot-sqlite/summary.json) | [SDK, CLI and scoped MCP](interop-v3-sqlite.log) |
| Experimental native | [JSONL](hotpot-native/requests.jsonl) | [JSON](hotpot-native/summary.json) | [SDK, CLI and scoped MCP](interop-v3-native.log) |

[Ordered source and chunk parity](hotpot-parity.json)

The first mixed series let a failed `voice_advance` leave an acknowledged prior turn under the current fence. It then submitted different transcript text under that fence, causing persistent idempotency conflicts. The native 60-workflow/s sustained window recorded 649 turn conflicts. The SQLite 180-workflow/s sustained window recorded 2,591. All non-voice requests and error reasons remain in the raw captures. The corrected driver retries an ambiguous commit with its original text and resumes the interrupted advance before starting another turn. Workflows that originally failed still count as failures. The driver test covers rejected advance, ambiguous advance and ambiguous commit. To reproduce the earlier driver, apply the serial seeding overlay to candidate V2 and retain its default flags. [Initial SQLite capture](mixed-sqlite.jsonl) · [Initial native capture](mixed-native.jsonl) · [Reconciled initial results](mixed-initial-summary.json) · [Initial driver overlay](serial-seed-driver.patch) · [Recovery test](mixed-driver-test.log)

The corrected 180-workflow/s windows missed the gate. Both backends passed the matched 60-workflow/s repeat. Reproduce the latter with `--rates 60 --seconds 20 --sustained 180`. `summarize_mixed.py` checks each scheduled and accepted count and distinguishes in-window completions from drain. [180-workflow/s reconciliation](mixed-180-summary.json) · [60-workflow/s reconciliation](mixed-60-summary.json) · [Reconciliation script](../../../scripts/phase11/summarize_mixed.py)

## Final release and regression evidence

Release V3 adds explicit authority for delegated voice joins, reserves managed receipt keys, handles signed-zero property equality, and scopes MCP ingestion discovery. A preliminary V3 build found a stale constant name in evidence lookup. The corrected archive and build include the final fix. The timing captures use the unchanged V2 executable and cover the previously exercised input fields. [Final release and fingerprints](release-v3.json) · [Final source inventory](candidate-v3/source.json) · [Final build log](cli-release-v3.log) · [Rejected V3 source](candidate-v3-rejected/source.json) · [Rejected V3 build](cli-release-v3-rejected.log)

```sh
repo="$PWD"
work="$(mktemp -d)"
mkdir "$work/src"
tar -xzf "$repo/docs/benchmarks/phase11-graphrag/candidate-v3/source.tar.gz" -C "$work/src"
cd "$work/src"
export CARGO_TARGET_DIR="$work/build" CARGO_INCREMENTAL=0
rustup run stable cargo build --release --locked --offline -j 4 -p relay-cli -p relay-client -p relay-core \
  --features relay-cli/graph,relay-cli/native-shared-wal,relay-cli/studio,relay-client/graph,relay-core/native-multimodel,relay-core/native-shared-wal \
  --bin relaydb --example phase11_graphrag --example phase10_1_disk_vectors
cd "$repo"
sdks/python/.venv/bin/python scripts/phase11/verify.py --backend sqlite \
  --relaydb "$CARGO_TARGET_DIR/release/relaydb" --rust-probe "$CARGO_TARGET_DIR/release/examples/phase11_graphrag" \
  --dart /path/to/dart
```

Repeat with `--backend native`. The final probes verify source correction, deletion, exact evidence, multilingual text, temporal validity, a fenced previous turn, and authority checks on CLI and MCP. Studio uses the same capability discovery and operator telemetry. Native Studio UI rendering and installed skill execution are outside this interoperability fixture. [Initial V2 SQLite probe](interop-sqlite.log) · [Initial V2 native probe](interop-native.log) · [Strict TypeScript](typescript-final.log) · [Dart analyzer](dart-analysis.log)

The workspace gate passed 173 default and 321 all-feature tests. Standalone research passed 23 tests. The independent native feature runs passed eight storage, five shared WAL and eleven multi-model tests. Formatting, strict Clippy and the locked workspace, graph and research release builds passed. Process-crash coverage includes both authoritative vector mutations and an acknowledged GraphRAG staging job on SQLite and native. The staged job resumes and publishes with its original identity after reopening. Tests also cover backup restoration, corrupt disk snapshots, stale indexes, cross-collection managed receipt protection and delegated voice joins. [Final verification](verification.json) · [Workspace ledger](workspace/summary.jsonl) · [All-feature execution](workspace/tests-all-features.log)

The standalone benchmark enum exceeded Clippy's inline-variant size threshold after the new database counters. Its SQLite handle now lives in one box. This change is limited to the standalone `scale` example. Apply the recorded overlay when reproducing the final standalone gates from the V3 archive. The updated release example ran both SQLite and redb on a 128-row smoke fixture. [Initial lint trace](workspace/research-clippy.log) · [Standalone source overlay](research-scale.patch) · [Overlay checksums](research-scale.sha256) · [Standalone rerun ledger](research-retry/summary.jsonl) · [Release example smoke](research-scale-smoke.json)

```sh
CARGO_TARGET_DIR="$PWD/target/phase11-verification" CARGO_INCREMENTAL=0 \
  CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_DEV_DEBUG=0 \
  python3 scripts/verify_phase9.py "$PWD/target/phase11-verification-logs"
```
