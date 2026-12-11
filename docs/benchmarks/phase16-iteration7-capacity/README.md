# Connection reuse capacity discriminator

The local screen retains the fixed-arrival driver, deterministic 32-tenant coordinates, 80/20 operation mix, 64 workers, 256 queue entries and 20 ms lateness threshold. Each short arm offers 24,000 operations at 4,800/s over five seconds. The new wrapper leaves the archived driver and schedules unchanged.

The generator arm encodes each operation in-process. Both HTTP arms use the same SHA-verified Iteration 4 macOS loopback echo fixture and validate the same synthetic replies. Keepalive reuses each worker's connection. The fresh arm closes its connection after the response and opens again on the next dispatch. Both arms pre-open the first connection per worker. Connection establishment, transfer, response processing and client scheduling remain part of the measured transport boundary. The echo returns synthetic receipts without authentication or storage work. These arms isolate which outcomes can appear before application authentication and durable storage enter the path.

## Results

The three isolated local arms all used the same schedule digest, `91856e86f06762cd8a47e72b2053399f24d71919f384fe041f0b3591aeabbeef`. Request p99 includes successful in-window requests and is measured from the scheduled arrival. The run completed on a shared M1 Pro with 10 logical CPUs, 16 GiB RAM and approximately 6.8 GiB of swap occupied. Five-minute load was 25.53 at the start and 24.07 at the end.

| Arm | In-window / drain | Scheduling misses | Driver queue drops | Connection errors | TCP opens, attempted / successful | Read / write p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Generator only | 23,850 / 1 | 149 | 0 | 0 | 0 / 0 | 5.603 / 6.400 ms |
| Keepalive echo | 23,999 / 1 | 0 | 0 | 0 | 64 / 64 | 0.299 / 0.439 ms |
| Fresh-connection echo | 15,891 / 0 | 5,845 | 0 | 2,264 | 18,155 / 15,891 | 30.414 / 30.905 ms |

Raw rows reconcile every offer. At issue time, none of the scheduling misses could have encountered a full queue or 64 busy workers. There were zero queued requests for every generator miss. For the fresh-connection misses the conservative upper bound was one queued request, and 5,592 of the misses occurred with zero active workers at issue. These bounds describe the moment a late arrival was processed. The preceding host and event-loop activity is outside the captured intervals. All 2,264 transport errors reconcile to unsuccessful connection opens, recorded as `OSError`. The original driver does not capture errno. [Generator summary](generator.json) · [Generator raw offers](generator.csv.gz) · [Generator miss attribution](generator.attribution.json) · [Keepalive summary](keepalive.json) · [Keepalive raw offers](keepalive.csv.gz) · [Fresh summary](fresh.json) · [Fresh raw offers](fresh.csv.gz) · [Fresh miss attribution](fresh.attribution.json)

Fresh TCP opens were sufficient to reproduce misses and connection failures in this synthetic screen. Scheduling misses also occurred without any networking, so host and generator variability remain relevant. The earlier keepalive application losses are still unresolved. Each arm ran once in sequence, and the echo adds neither application authentication nor durable execution. Repeated matched application and transport controls on dedicated hosts remain open. [Host before](host-before.log) · [Host after](host-after.log) · [Frozen driver and fixture inputs](measurement-inputs.sha256)

## Reproduction

```sh
fixture=target/phase16-iteration4-dual/release/examples/phase16_capacity
out=$(mktemp -d)
export PYTHONDONTWRITEBYTECODE=1
python3 scripts/phase16/capacity_connection_control.py "$out/generator" generator 4800 5
python3 scripts/phase16/capacity_connection_control.py "$out/keepalive" keepalive 4800 5 --binary "$fixture"
python3 scripts/phase16/capacity_connection_control.py "$out/fresh" fresh 4800 5 --binary "$fixture"
```

The earlier 20-second PostgreSQL and SQLite arms retain independent source and guest boundaries. The 8,257 archived driver queue drops all occurred while 64 workers were active at issue. No recorded scheduling miss could have encountered a full queue at its issue timestamp. Dedicated sustained capacity, direct SQL comparison and production promotion need their own controls. [Archived fault attribution](../phase16-iteration6-capacity/README.md) · [Original PostgreSQL application control](../phase16-parallel-iteration5/capacity/README.md)
