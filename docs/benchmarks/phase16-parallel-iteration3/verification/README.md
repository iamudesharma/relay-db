# Integrated verification

All file paths in the commands are relative to the repository root. The relay-cli
release builds include the three runtime features and the optional checksum
implementation. The capacity example uses a separate benchmark-only feature.

```sh
base=target/phase16-iteration3
out=docs/benchmarks/phase16-parallel-iteration3
features=graph,native-shared-wal,studio,durable-jobs,reactive-subscriptions,derived-vector-hw-sha
cargo build --locked --offline --release --jobs 2 --target-dir "$base-dual" \
  -p relay-cli --features "$features"
cargo build --locked --offline --release --jobs 2 --target-dir "$base-native" \
  -p relay-cli --no-default-features --features "$features"
cargo build --locked --offline --release --jobs 2 --target-dir "$base-dual" \
  -p relay-core --features native-multimodel,native-shared-wal,durable-jobs,reactive-subscriptions,derived-vector-hw-sha \
  --example phase10_1_disk_vectors --example phase15_memory_scale \
  --example phase16_document_query --example phase16_jobs
CARGO_TARGET_DIR="$PWD/$base-tests" python3 scripts/verify_phase9.py \
  "$out/verification/workspace" --only format research-format clippy-default \
  tests-default clippy-all-features tests-all-features research-clippy research-tests
cargo test --locked --offline --jobs 1 --target-dir "$base-tests" -p relay-core \
  --no-default-features \
  --features native-multimodel,native-shared-wal,durable-jobs,reactive-subscriptions,derived-vector-hw-sha \
  --lib --test document_query --test native_budget --test native_indexes \
  --test native_purge --test native_shared_wal --test native_storage \
  --test phase10_1_disk --test phase12_persistent_memory --test storage_headroom \
  --test durable_jobs -- --test-threads=1
```

The extracted package audit inspects the Cargo dependency graph, executable
symbols, dynamic libraries, build artifacts and file signatures. It exercises
authenticated operations, backup restoration and retry after a lost reply.
Separate disposable roots cover legacy Native archive conversion and existing
SDK, CLI, scoped MCP, skills and macOS Studio paths. The standalone research
suite remains separate from native-only application tests.
[Package audit](native-independence/) · [Interoperability captures](interoperability/)

| Check | Outcome |
| --- | --- |
| Default workspace | 230 passed, two ignored. |
| All-feature workspace | 420 passed, eight ignored. |
| Native-only selection | 129 passed, four ignored. The matched Iteration 2 selection had 119 passed. |
| Standalone research | 23 passed, one ignored. |
| Formatting and strict Clippy | Both workspace feature scopes and the standalone research verifiers passed. |
| Release and archives | Locked dual and SQLite-free builds, both extracted archives, legacy conversion, process recovery, scoped CLI and MCP, installed skills, SDKs and macOS Studio checks passed. |

Forty protected kernel and catalog paths match the previous source. The
protected lockfile difference adds the already pinned SHA-256 version to
`relay-core` for its optional derived execution feature. The final verification
source archive adds the mixed test and a compatibility update to the chat
example. Both preceding release captures and the benchmark executables were
checked against their manifests. [Source boundary](source-boundary.json) ·
[Lockfile overlay](lockfile-overlay.diff) · [Native test counts](native-only-summary.json) · [Prior captures](prior-captures.log)

The development attempts retain the initial context test stack failure and
the initial mixed fixture with insufficient IVF build reservation. The final
mixed test supplies the existing IVF build allowance in its disposable index
definition. Runtime-wide limits remain unchanged. The default Clippy retry
covers the Rust chat example after it learned to ignore the additive reactive
push frames. [Mixed regression](mixed-runtime-final.log) · [Initial workspace attempt](workspace/)
