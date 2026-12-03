# Connection reuse capacity discriminator

The local screen retains the fixed-arrival driver, deterministic 32-tenant coordinates, 80/20 operation mix, 64 workers, 256 queue entries and 20 ms lateness threshold. Each short arm offers 24,000 operations at 4,800/s over five seconds. The new wrapper leaves the archived driver and schedules unchanged.

The generator arm encodes each operation in-process. Both HTTP arms use the same SHA-verified Iteration 4 macOS loopback echo fixture and validate the same synthetic replies. Keepalive reuses each worker's connection. The fresh arm closes its connection after the response and opens again on the next dispatch. Both arms pre-open the first connection per worker. Connection establishment, transfer, response processing and client scheduling remain part of the measured transport boundary. The echo returns synthetic receipts without authentication or storage work. These arms isolate which outcomes can appear before application authentication and durable storage enter the path.

```sh
fixture=target/phase16-iteration4-dual/release/examples/phase16_capacity
out=$(mktemp -d)
export PYTHONDONTWRITEBYTECODE=1
python3 scripts/phase16/capacity_connection_control.py "$out/generator" generator 4800 5
python3 scripts/phase16/capacity_connection_control.py "$out/keepalive" keepalive 4800 5 --binary "$fixture"
python3 scripts/phase16/capacity_connection_control.py "$out/fresh" fresh 4800 5 --binary "$fixture"
```

The earlier 20-second PostgreSQL and SQLite arms retain independent source and guest boundaries. The 8,257 archived driver queue drops all occurred while 64 workers were active at issue. No recorded scheduling miss could have encountered a full queue at its issue timestamp. Dedicated sustained capacity, direct SQL comparison and production promotion need their own controls. [Archived fault attribution](../phase16-iteration6-capacity/README.md) · [Original PostgreSQL application control](../phase16-parallel-iteration5/capacity/README.md)
