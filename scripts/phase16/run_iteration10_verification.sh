#!/usr/bin/env bash
# Verify Iteration 10 in the existing test caches and build locked release profiles.
set -eu
repo=$(cd "$(dirname "$0")/../.." && pwd)
out=${1:?new verification directory}
app="$repo/../voice-duplex"
: "${SHERPA_ONNX_LIB_DIR:?Sherpa library location}"
export DYLD_LIBRARY_PATH="$SHERPA_ONNX_LIB_DIR${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}"
export CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 PYTHONDONTWRITEBYTECODE=1
mkdir "$out"
out=$(cd "$out" && pwd)
cd "$repo"
export CARGO_TARGET_DIR="$repo/target/phase16-iteration3-tests"
overall=0
run() {
    local name=$1 result=0
    shift
    "$@" > "$out/$name.log" 2>&1 || result=$?
    printf '%s=%d\n' "$name" "$result" >> "$out/status.txt"
    if (( result )); then overall=1; fi
}

feature_set=graph,native-shared-wal,studio,workflow-event-triggers,remote-durable-workflows,agent-inbox,reactive-shared-evaluation,optimizer-statistics,remote-prepared-relayql,derived-vector-hw-sha
native_features=native-multimodel,native-shared-wal,workflow-event-triggers,reactive-subscriptions,optimizer-statistics,relayql,derived-vector-hw-sha,materialized-queries,agent-inbox
cargo_flags=(--locked --offline --jobs 1)
run release-dual cargo build "${cargo_flags[@]}" --release -p relay-cli --features "$feature_set" \
    --target-dir "$repo/target/phase16-iteration10-release"
run release-native cargo build "${cargo_flags[@]}" --release -p relay-cli --no-default-features \
    --features "$feature_set" --target-dir "$repo/target/phase16-iteration10-native"
run workspace python3 scripts/verify_phase9.py "$out/workspace" --only \
    format clippy-default tests-default clippy-all-features tests-all-features \
    research-format research-clippy research-tests
run native-only cargo test "${cargo_flags[@]}" -p relay-core --no-default-features \
    --features "$native_features" --lib --test document_query --test native_budget --test native_indexes \
    --test native_purge --test native_shared_wal --test native_storage --test phase10_1_disk \
    --test phase12_persistent_memory --test storage_headroom --test durable_jobs --test durable_workflows \
    --test autonomous_workflows --test declarative_query --test optimizer_statistics --test workflow_triggers \
    --test agent_task_checkpoints --test agent_inbox -- --test-threads=1
run native-tree cargo tree --locked --offline -p relay-cli --no-default-features \
    --features "$feature_set" -e normal,build
if ! grep -qx 'native-tree=0' "$out/status.txt"; then
    printf 'native_dependency_check=blocked_by_tree\n' >> "$out/status.txt"
elif grep -E 'rusqlite|libsqlite3-sys' "$out/native-tree.log"; then
    printf 'native_dependency_check=1\n' >> "$out/status.txt"
    overall=1
else
    printf 'native_dependency_check=0\n' >> "$out/status.txt"
fi
(
    cd "$app"
    export CARGO_TARGET_DIR=/private/tmp/relaydb-i8-voice-target
    run voice-format cargo fmt --all -- --check
    run voice-clippy cargo clippy "${cargo_flags[@]}" --all-features --all-targets -- -D warnings
    run voice-tests cargo test "${cargo_flags[@]}" --all-features -- --test-threads=1
    run voice-release cargo build "${cargo_flags[@]}" --release --features relaydb-memory
    run voice-review python3 scripts/test-postcall-review.py
    exit "$overall"
) || overall=1
printf 'outer_exit=%d\n' "$overall" >> "$out/status.txt"
exit "$overall"
