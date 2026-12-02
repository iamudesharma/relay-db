#!/bin/sh
# Run from the repository root. The source tree and crate archives are mounted
# read-only. Native shard files, compiler outputs and unpacked sources are private.
set -eu
check_mode=${1:-test}
case "$check_mode" in
    inventory|test) ;;
    *) exit 2 ;;
esac
test -f crates/relay-core/src/layout_migration.rs
ops_scratch=$(mktemp -d "${TMPDIR:-/tmp}/relaydb-linux-ops.XXXXXXXX")
trap 'rm -rf "$ops_scratch"' EXIT
mkdir "$ops_scratch/target" "$ops_scratch/cargo"
image=rust:1.96.0-slim-bookworm@sha256:4732ca96fd086cb9be682050c3f0176288eebaac2b80aa2bcefccfaf198e1950
docker --context "${RELAY_DOCKER_CONTEXT:-orbstack}" run --rm --platform linux/arm64 --read-only --network none \
    --cpus=1 --memory=3g --pids-limit=320 --security-opt no-new-privileges --cap-drop ALL \
    --user "$(id -u):$(id -g)" --tmpfs /tmp:rw,nosuid,nodev,size=512m \
    --mount "type=bind,source=$(pwd),target=/src,readonly" \
    --mount "type=bind,source=$ops_scratch/target,target=/build" \
    --mount "type=bind,source=$ops_scratch/cargo,target=/cargo" \
    --mount "type=bind,source=$HOME/.cargo/registry/index,target=/cargo/registry/index,readonly" \
    --mount "type=bind,source=$HOME/.cargo/registry/cache,target=/cargo/registry/cache,readonly" \
    -w /src -e CARGO_HOME=/cargo -e CARGO_TARGET_DIR=/build -e CARGO_NET_OFFLINE=true \
    -e RUSTUP_TOOLCHAIN=1.96.0-aarch64-unknown-linux-gnu -e CARGO_PROFILE_TEST_DEBUG=0 -e CARGO_INCREMENTAL=0 -e OPS_MODE="$check_mode" \
    "$image" sh -ec '
        uname -srm
        rustc -Vv
        cargo -V
        if [ "$OPS_MODE" = inventory ]; then
            cargo metadata --format-version=1 --filter-platform aarch64-unknown-linux-gnu --locked --offline >/dev/null
        else
            cargo test -j1 --locked --offline -p relay-core --features native-shared-wal,native-multimodel \
                --test layout_conversion --test native_shared_wal --test backup -- --test-threads=1
            cargo test -j1 --locked --offline -p relay-core --features native-shared-wal,native-multimodel \
                --lib interrupted_conversion_can_be_quarantined -- --test-threads=1
            find /build/debug/deps -maxdepth 1 -type f -executable \
                \( -name "layout_conversion-*" -o -name "backup-*" -o -name "native_shared_wal-*" -o -name "relay_core-*" \) \
                -exec sha256sum {} +
        fi
    '
