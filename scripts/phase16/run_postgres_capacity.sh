#!/usr/bin/env bash
# Run private PostgreSQL and SQLite HTTP fixtures serially. Execute at the repository root.
set -euo pipefail

out=$(cd "${1:?expected an existing output directory}" && pwd)
sqlite=$(cd "$(dirname "${2:?expected a frozen Linux capacity fixture}")" && pwd)/$(basename "$2")
mode=${3:-measure}
case "$mode" in
    smoke) rate=128; seconds=1 ;;
    measure) rate=4800; seconds=20 ;;
    *) exit 2 ;;
esac
test -z "$(ls -A "$out")"
app_image=mem3-pc121-c:test
pg_image=postgres:16-alpine
volume="relaydb-i5-pg-$PPID-$$"
postgres="$volume-db"

cleanup() {
    docker rm -fv "$postgres" >/dev/null 2>&1 || true
    docker volume rm "$volume" >/dev/null 2>&1 || true
}
trap cleanup EXIT

ready() {
    for _ in {1..60}; do
        if [[ "$(docker inspect --format '{{.State.Status}}' "$postgres")" == exited ]]; then
            break
        fi
        if docker exec "$postgres" /bin/sh -ec 'test "$(cat /proc/1/comm)" = postgres && pg_isready -h /socket -U postgres' >/dev/null 2>&1; then
            return 0
        fi
        sleep 1
    done
    docker logs "$postgres" >&2
    return 1
}

docker image inspect "$app_image" "$pg_image" --format '{{.Id}} {{.Architecture}} {{.Os}}' > "$out/images.log"
if [[ "$mode" == measure ]]; then
    docker run --rm --network none --cpuset-cpus 0-3 --memory 8g --memory-swap 8g \
        -e PYTHONDONTWRITEBYTECODE=1 -v "$PWD:/relay:ro" -v "$out:/captures" \
        -w /relay --entrypoint python3 "$app_image" scripts/phase16/capacity.py \
        /captures/generator generator 4800 20 > "$out/generator-run.log" 2>&1
fi
docker volume create "$volume" >/dev/null
docker run --rm --network none -v "$volume:/socket" --entrypoint /bin/sh "$pg_image" -ec 'chmod 777 /socket'
docker run -d --name "$postgres" --network none --cpuset-cpus 0-3 --memory 5g --memory-swap 5g \
    -e POSTGRES_HOST_AUTH_METHOD=trust -v "$volume:/socket" "$pg_image" \
    -c listen_addresses= -c unix_socket_directories=/var/run/postgresql,/socket >/dev/null
ready

docker run --rm --network none --cpuset-cpus 0-3 --memory 3g --memory-swap 3g \
    -e PYTHONDONTWRITEBYTECODE=1 -e RELAYDB_PG_FIXTURE_SOCKET=/socket \
    -v "$volume:/socket:ro" -v "$PWD:/relay:ro" -v "$out:/captures" -w /relay \
    --entrypoint /bin/sh "$app_image" -ec '
        uname -srv
        cat /sys/fs/cgroup/cpuset.cpus.effective /sys/fs/cgroup/memory.max 2>/dev/null || true
        python3 scripts/phase16/capacity_postgres.py /captures/postgres "$1" "$2"
    ' fixture "$rate" "$seconds" > "$out/postgres-run.log" 2>&1

docker exec "$postgres" /bin/sh -ec '
    for name in cpu.stat memory.peak memory.events io.stat; do
        if test -r "/sys/fs/cgroup/$name"; then echo "$name"; cat "/sys/fs/cgroup/$name"; fi
    done
' > "$out/postgres-cgroup.log"

docker restart "$postgres" >/dev/null
ready
docker exec "$postgres" psql -At -h /socket -U postgres -c '
    SELECT (SELECT count(*) FROM fixture_documents),
           (SELECT count(*) FROM fixture_receipts),
           (SELECT count(*) FROM fixture_events)
' > "$out/postgres-reopened.tsv"
python3 - "$out" <<'PY'
import json, sys
from pathlib import Path
p = Path(sys.argv[1])
record = json.loads((p / 'postgres.json').read_text())
fields = ['documents', 'receipts', 'events']
counts = list(map(int, (p / 'postgres-reopened.tsv').read_text().strip().split('|')))
assert counts == [record['postgres_counts'][field] for field in fields]
assert record['fixture_exit'] == 0
PY
docker rm -fv "$postgres" >/dev/null

if [[ "$mode" == measure ]]; then
    docker run --rm --network none --cpuset-cpus 0-3 --memory 8g --memory-swap 8g \
        -e PYTHONDONTWRITEBYTECODE=1 -v "$PWD:/relay:ro" -v "$out:/captures" \
        -v "$sqlite:/fixture:ro" -w /relay --entrypoint /bin/sh "$app_image" -ec '
            uname -srv
            cat /sys/fs/cgroup/cpuset.cpus.effective /sys/fs/cgroup/memory.max 2>/dev/null || true
            python3 scripts/phase16/capacity.py /captures/sqlite sqlite 4800 20 --policy 500 --binary /fixture
        ' > "$out/sqlite-run.log" 2>&1
fi
