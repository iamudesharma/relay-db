#!/usr/bin/env bash
# Run the frozen capacity fixture serially with the original HTTP workload contract.
set -eu
repo=$(cd "$(dirname "$0")/../.." && pwd)
out=${1:?new evidence directory}
binary=${2:?frozen capacity example}
mkdir "$out"
export PYTHONDONTWRITEBYTECODE=1
shasum -a 256 "$binary" "$repo/scripts/phase16/capacity.py" \
    "$repo/crates/relay-server/examples/phase16_capacity.rs" > "$out/inputs.sha256"

host() {
    uname -srv
    sysctl hw.model hw.ncpu hw.memsize vm.swapusage
    uptime
    vm_stat
    df -h "$repo"
    ps -axo comm= | awk '/\/(cargo|rustc|llama-server)$/ { print }'
}

host > "$out/host-before.log"
overall=0
arm() {
    local name=$1 backend=$2 rate=$3
    shift 3
    local status=0
    python3 "$repo/scripts/phase16/capacity.py" "$out/$name" "$backend" "$rate" 5 \
        --binary "$binary" --policy 500 "$@" >"$out/$name.log" 2>&1 || status=$?
    printf '%s=%d\n' "$name" "$status" >> "$out/status.txt"
    if (( status )); then overall=1; fi
}

result=0
python3 "$repo/scripts/phase16/capacity.py" "$out/generator32" generator 1200 5 \
    > "$out/generator32.log" 2>&1 || result=$?
printf 'generator32=%d\n' "$result" >> "$out/status.txt"
if (( result )); then overall=1; fi
arm sqlite32 sqlite 1200 --verify-reopen
arm native32 native 1200 --verify-reopen
arm native32-group native 1200 --group-us 1000 --verify-reopen
arm native32-compact native 1200 --compact --verify-reopen
arm sqlite32-fullfsync sqlite-device 1200 --verify-reopen
arm native1-one-shard native 400 --shards 1 --records 1 --verify-reopen
arm sqlite1-one-shard sqlite 400 --shards 1 --records 1 --verify-reopen
arm native1-four-shard native 400 --records 1 --verify-reopen
arm sqlite1-four-shard sqlite 400 --records 1 --verify-reopen
arm native1-four-shard-group native 400 --records 1 --group-us 1000 --verify-reopen
host > "$out/host-after.log"
printf 'outer_exit=%d\n' "$overall" >> "$out/status.txt"
exit "$overall"
