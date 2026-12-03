# Regression verification

The final workspace suites ran with local loopback access for authenticated CLI, server and transport fixtures. The earlier sandboxed invocations reached the CLI test and failed when the test tried to bind localhost. Both failures are retained. [Passing workspace test ledger](workspace-loopback/summary.jsonl) · [Initial attempts and lint/research ledger](workspace/summary.jsonl)

| Check | Passed | Ignored |
| --- | ---: | ---: |
| Default workspace | 215 | 2 |
| All-feature workspace | 386 | 7 |
| Native-only original eight groups | 93 | 3 |
| Native-only persistent memory, additional group | 12 | 0 |
| Standalone native storage research | 23 | 1 |

The passing runs had zero failures. Default, all-feature and standalone research strict Clippy passed. Workspace and standalone research formatting checks passed. [Format ledger](format/summary.jsonl) · [Native-only final command and groups](native-only-final-summary.json) · [Native-only final output](native-only-final.log)

The first expanded Native-only command exposed a test reference to the dual-backend archive conversion API. Restricting that existing conversion case to dual builds enabled the expanded Native-only suite. The original Native-only restore cases and the dual conversion cases remained in their applicable test selections. [Initial compile failure](native-only.log) · [Initial command and status](native-only-summary.json)

The document planner has separate focused access-path, SQLite cursor and backend parity evidence. [Focused tests and fingerprints](../query/README.md)

## Reproduction

Run from the repository root. Provide localhost access to the workspace test commands. Each verification helper output directory must be new.

```sh
export CARGO_TARGET_DIR="$PWD/target/phase15-3-memory-vector-tests"
python3 scripts/verify_phase9.py /path/to/new-format-results --only format research-format
python3 scripts/verify_phase9.py /path/to/new-workspace-results \
  --only clippy-default tests-default clippy-all-features tests-all-features research-clippy research-tests
CARGO_TARGET_DIR="$PWD/target/phase15-2-native-tests" \
cargo test --locked --offline --jobs 1 -p relay-core --no-default-features \
  --features native-multimodel,native-shared-wal \
  --lib --test document_query --test native_budget --test native_indexes \
  --test native_purge --test native_shared_wal --test native_storage \
  --test phase10_1_disk --test phase12_persistent_memory -- --test-threads=1
```
