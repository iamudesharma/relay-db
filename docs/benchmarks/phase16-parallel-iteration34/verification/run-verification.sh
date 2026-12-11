#!/usr/bin/env bash
set -u
path=${1:-target/phase16-iteration34/checkout-verification}
mkdir -p "$path"
if [[ -e "$path/status.txt" ]]; then
    echo 'Checkout verification already started' >&2
    exit 2
fi
failed=0
step() {
    local name=$1 code=0
    shift
    printf '%s started %s\n' "$name" "$(date -u +%FT%TZ)"
    "$@" > "$path/$name.log" 2>&1 || code=$?
    printf '%s=%d\n' "$name" "$code" >> "$path/status.txt"
    printf '%s finished %d %s\n' "$name" "$code" "$(date -u +%FT%TZ)"
    if (( code )); then failed=1; fi
}
step format cargo fmt --all -- --check
step clippy-default cargo clippy --locked --offline --workspace --all-targets -- -D warnings
step clippy-all cargo clippy --locked --offline --workspace --all-features --all-targets -- -D warnings
step clippy-candidate cargo clippy --locked --offline -p relay-server --example phase16_capacity --features benchmark-rate-policy,benchmark-native-trace,native-shared-wal,native-background-checkpoints -- -D warnings
step test-default cargo test --locked --offline --workspace
step test-all cargo test --locked --offline --workspace --all-features
step release cargo build --locked --offline --workspace --release
exit "$failed"
