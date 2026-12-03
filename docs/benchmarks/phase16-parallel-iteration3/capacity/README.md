# Independent capacity diagnostic

The supplied follow-up describes 36 historical stages on a four-vCPU, 8 GiB
host, with 32 tenants capped at 100 requests per second each. The original raw
36-stage artifact was unavailable in the workspace. Existing captures remain
intact. The stages here use a separate local fixture and evidence directory.

The generator and HTTP fixture reuse the Phase 8.6 coordinate and operation
schedule. There are 32 tenants, four shards, 32,768 seeded records, 80% point
reads and 20% idempotent 32-record transactions. The isolated fixture can select
100 or a higher per-tenant request rate. Serving through the production
entry point still uses 100. The benchmark-only override is restricted to the
loopback fixture entry point and remains outside the normal CLI flags.

The driver-only control encodes the same request payloads on the same bounded
schedule. The HTTP driver separately counts missed arrivals, client queue drops,
refusals, in-window completions and the drain. The HTTP timings include network,
server and protocol work. The writer histograms and Native WAL counters are
emitted before and after each window. Process samples and macOS host statistics
are separate from container cgroup measurements. The fixture sends disposable
credentials to its child driver over a pipe. Benchmark captures exclude them.

```sh
out=docs/benchmarks/phase16-parallel-iteration3/capacity
cargo build --locked --offline --release --target-dir target/phase16-iteration3-dual \
  -p relay-server --features native-shared-wal,benchmark-rate-policy \
  --example phase16_capacity
binary=target/phase16-iteration3-dual/release/examples/phase16_capacity
python3 scripts/phase16/capacity.py "$out/generator-10000" generator 10000 15
python3 scripts/phase16/capacity.py "$out/sqlite-4800-p100" sqlite 4800 20 \
  --policy 100 --binary "$binary"
python3 scripts/phase16/capacity.py "$out/sqlite-4800-p500" sqlite 4800 20 \
  --policy 500 --binary "$binary"
python3 scripts/phase16/capacity.py "$out/sqlite-6400-p500" sqlite 6400 20 \
  --policy 500 --binary "$binary"
python3 scripts/phase16/capacity.py "$out/sqlite-4800-p500-60s" sqlite 4800 60 \
  --policy 500 --binary "$binary"
```

Authenticated HTTP, direct SQL and embedded figures have different measurement
boundaries. Equivalent PostgreSQL application endpoints, dedicated hardware,
cgroup limits and longer windows remain separate qualification work.

## Matched local 20-second results

The driver-only control dispatched all 150,000 scheduled operations at 10,000/s.
One completed in the drain. Its generator lateness p99 was 0.119 ms and its
peak queue depth was eight. This measures scheduling and serialization on this
host. Network, database and writer results are reported in separate arms.

| Engine | Offered/s | Policy per tenant | In-window/s | Read p99 | Write p99 | Scheduling misses | Rate limits | Writer refusals |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite WAL/FULL | 1,300 | 500 | 1,300.00 | 1.14 ms | 5.52 ms | 0 | 0 | 0 |
| Native global WAL | 1,300 | 500 | 1,299.75 | 3.01 ms | 64.53 ms | 2 | 0 | 0 |
| SQLite WAL/FULL | 4,800 | 100 | 3,200.00 | 0.47 ms | 5.70 ms | 0 | 32,000 | 0 |
| Native global WAL | 4,800 | 100 | 3,191.70 | 6.26 ms | 105.36 ms | 0 | 32,000 | 166 |
| SQLite WAL/FULL | 4,800 | 500 | 4,799.95 | 0.47 ms | 6.05 ms | 0 | 0 | 0 |
| Native global WAL | 4,800 | 500 | 4,774.80 | 12.76 ms | 109.11 ms | 161 | 0 | 325 |

Both 100-request policies refused 32,000 of 96,000 offered requests at 4,800/s.
With the higher policy, SQLite completed 95,999 of 96,000 in-window and the
last request in the drain. Native cleared the 99% completion threshold at the
higher offered rate, while missing the latency, refusal and zero-scheduling-miss
objectives. All returned `OVERLOADED` outcomes in the two Native 4,800/s arms
reconciled with writer rejections. The client observed its scheduling misses
before dispatch. These samples leave the cause of the scheduler stalls open.

The high-policy Native arm recorded 18,843 transactions across 2,871 shared-WAL
barriers, 5.73 ms mean sync time per barrier and 104.1 MB/s of logical WAL
appends. Serialized coordinator time totaled about 20 seconds over the window
and its drain. Peak sampled server RSS at the high offered rate was 21.95 MiB
SQLite and 103.75 MiB Native. Host swap-outs were unchanged in these arms.
The absolute measurements include the respective durability implementations.
They leave physical barrier equivalence and dedicated sustained capacity open.

## Higher-rate screen and longer repeat

SQLite at 6,400/s completed 127,961 of 128,000 in-window over 20 seconds.
There were 36 pre-dispatch scheduling misses, one writer refusal and two drain
completions. Read and write p99 were 1.45 and 10.90 ms. The driver queue peaked
at 63 of 256 slots. The screen failed the zero-miss and successful-response
criteria. The higher HTTP rates were left untested.

The 60-second repeat used 4,800/s, the highest rate to pass the short SQLite
screen. Of 288,000 offers, 287,436 completed in-window at 4,790.60/s, one
completed in the drain and 563 missed before dispatch. Every dispatched request
succeeded. Read and write p99 were 0.55 and 7.05 ms, with a driver queue peak
of eight. The schedule misses clustered in seven runs of consecutive offers.
The largest affected 227 offers and the worst observed lateness reached
53.41 ms. The overall generator lateness p99 was 0.13 ms. The longer repeat
failed the zero-miss criterion and leaves the cause of the stalls open.
[Miss grouping from the per-offer timestamps](scheduling-bursts.json)

[Raw per-arm captures and summary](summary.json)
