#!/usr/bin/env bash
# Keep independent local package and test evidence. No publication occurs.
set -u
repo=$(cd "$(dirname "$0")/../.." && pwd)
out=${1:?new evidence directory}
mode=${2:-all}
case "$mode" in all|tests|packages) ;; *) exit 2 ;; esac
mkdir "$out" || exit 1
out=$(cd "$out" && pwd)
cd "$repo" || exit 1
export PYTHONDONTWRITEBYTECODE=1
export CARGO_TARGET_DIR="$repo/target"
features=graph,native-shared-wal,studio,workflow-event-triggers,remote-durable-workflows,agent-inbox,agent-declarative-execution,reactive-shared-evaluation,optimizer-statistics,remote-prepared-relayql,derived-vector-hw-sha
core_features=native-multimodel,native-shared-wal,workflow-event-triggers,reactive-subscriptions,optimizer-statistics,relayql,derived-vector-hw-sha,materialized-queries,agent-inbox,agent-declarative-execution
flags=(--locked --offline)
failed=0
run() {
    local name=$1 code=0
    shift
    "$@" > "$out/$name.log" 2>&1 || code=$?
    printf '%s=%d\n' "$name" "$code" >> "$out/status.txt"
    if (( code )); then failed=1; fi
}
if [[ "$mode" != packages ]]; then
    run format cargo fmt --all -- --check
    run clippy-default cargo clippy "${flags[@]}" --workspace --all-targets -- -D warnings
    run clippy-all cargo clippy "${flags[@]}" --workspace --all-targets --all-features -- -D warnings
    run tests-default cargo test "${flags[@]}" --workspace --no-fail-fast
    run tests-all cargo test "${flags[@]}" --workspace --all-features --no-fail-fast
    run tests-native cargo test "${flags[@]}" -p relay-core --no-default-features --features "$core_features" \
        --lib --test document_query --test native_budget --test native_indexes --test native_purge \
        --test native_shared_wal --test native_storage --test phase10_1_disk --test phase12_persistent_memory \
        --test storage_headroom --test durable_jobs --test durable_workflows --test agent_task_checkpoints \
        --test agent_inbox --test unified_agent_context --test agent_declarative_execution -- --test-threads=1
    lab=experiments/native-storage/Cargo.toml
    run research-format cargo fmt --manifest-path "$lab" --all -- --check
    run research-clippy cargo clippy "${flags[@]}" --manifest-path "$lab" --all-features --all-targets -- -D warnings
    run research-tests cargo test "${flags[@]}" --manifest-path "$lab" --all-features --all-targets -- --test-threads=1
    run release-default cargo build "${flags[@]}" --workspace --release
    run release-all cargo build "${flags[@]}" --workspace --release --all-features
fi
if [[ "$mode" != tests ]]; then
    dual_target="target/phase16-iteration14-dual"
    native_target="target/phase16-iteration14-native"
    if [[ ! -d "$dual_target" ]]; then
        mkdir "$dual_target" || exit 1
        run dual-cache-clone cp -cR target/release "$dual_target/"
    fi
    if [[ ! -d "$native_target" ]]; then
        run native-cache-clone cp -cR target/phase16-iteration13-native "$native_target"
    fi
    run release-dual-package cargo build "${flags[@]}" --release -p relay-cli --features "$features" \
        --target-dir "$dual_target"
    run release-native-package cargo build "${flags[@]}" --release -p relay-cli --no-default-features \
        --features "$features" --target-dir "$native_target"
    if grep -qx 'release-dual-package=0' "$out/status.txt" &&
       grep -qx 'release-native-package=0' "$out/status.txt"; then
        run frozen-source tar -czf "$out/relaydb-source.tar.gz" Cargo.toml Cargo.lock rust-toolchain.toml crates scripts
        runner="$out/package-runner.sh"
        bash scripts/phase16/verify_iteration7_release.sh --print-runner | sed \
            -e 's/Iteration 7 releases/Iteration 14 releases/' \
            -e "s@^dual_target=.*\$@dual_target=$dual_target@" \
            -e "s@^native_target=.*\$@native_target=$native_target@" \
            -e "s@^features=.*\$@features=$features@" > "$runner"
        export RELAYDB_ITERATION7_REPO="$repo"
        run package-matrix bash "$runner" "$out/package" "$out/archives" "$out/relaydb-source.tar.gz"
    else
        printf 'package-matrix=blocked_by_release_build\n' >> "$out/status.txt"
        failed=1
    fi
fi
cat "$out/status.txt"
exit "$failed"
