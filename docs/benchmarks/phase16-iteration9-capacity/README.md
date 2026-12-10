# Short keep-alive application capacity control

The archived `phase16_capacity` executable passed its recorded checksum. The generator, SQLite WAL/FULL and Native global-WAL arms each offered 6,000 requests at 1,200/s over five seconds. The authenticated path uses 32 tenants, four shards, 64 established connections, a 256-entry driver queue, an unchanged 20 ms lateness threshold and an 80/20 mix of point reads and 32-row writes. The application fixture uses the original benchmark-only 500 requests/s per-tenant policy. [Measured inputs](measurement-inputs.sha256) · [Earlier application and transport windows](../phase16-parallel-iteration4/capacity/README.md)

| Arm | In window | Completed in drain | Scheduling misses, drops or refusals | Read p50/p95/p99, ms | Write p50/p95/p99, ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Generator-only | 5,999 | 1 | 0 | 0.194 / 1.151 / 4.562 | 0.397 / 1.959 / 5.260 |
| SQLite authenticated HTTP | 6,000 | 0 | 0 | 0.342 / 0.748 / 3.887 | 1.127 / 2.733 / 7.463 |
| Native authenticated HTTP | 5,994 | 6 | 0 | 0.330 / 1.966 / 4.889 | 13.952 / 32.940 / 49.121 |

All 18,000 offered IDs and outcomes reconcile. Each arm had 1,200 write-shaped offers. Native drained five writes and one read within 15.030 ms of the window end. The terminal child status was zero for both authenticated arms. Timings use the scheduled arrival origin and successful in-window requests. The generator-only arm encodes the same requests without transport or database execution. All arms ran once on the same host. [Generator summary](generator.json) · [SQLite summary](sqlite.json) · [Native summary](native.json) · [Outer exit statuses](outer-status.txt)

The Native coordinator recorded 1,200 logical transactions, 791 barriers and 113,655,436 appended WAL bytes between samples around the driver. It measured 4.913 seconds busy, including 4.593 seconds in synchronization. The recorded intervals include driver setup and drain. Post-window retained WAL was 74,611,764 bytes. Peak sampled server RSS was 20.13 MiB on SQLite and 95.08 MiB on Native. Host swap-out counters held steady across every window. The CPU counters, writer queues, per-offer errors and queue delays are available in the captures. This experiment did not change write scheduling or durability policy. [Generator observations](generator.csv.gz) · [SQLite observations](sqlite.csv.gz) · [Native observations](native.csv.gz)

These are local HTTP and generator results using an older frozen executable. Recovery after reopening, higher offered rates, dedicated sustainable capacity, matched hardware durability, PostgreSQL parity and real model concurrency retain their existing qualification status. Original losses remain preserved. [Connection control and historical failures](../phase16-iteration7-capacity/README.md)

## Reproduce

```sh
fixture=target/phase16-iteration4-dual/release/examples/phase16_capacity
out=$(mktemp -d)
PYTHONDONTWRITEBYTECODE=1 python3 scripts/phase16/capacity.py "$out/generator" generator 1200 5
for backend in sqlite native; do
  PYTHONDONTWRITEBYTECODE=1 python3 scripts/phase16/capacity.py "$out/$backend" "$backend" 1200 5 \
    --binary "$fixture" --policy 500
done
```

[Capture checksums](captures.sha256)
