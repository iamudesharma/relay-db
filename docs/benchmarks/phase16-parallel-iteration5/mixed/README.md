# Bounded intelligent application fixture

The same three-stage dependency plan runs on SQLite WAL/FULL and Native global WAL. Initial admission atomically records the document and observed workflow while the test commits a fenced voice turn, publishes an IVF generation and retrieves a memory fact. The fixture drives the bounded scheduler tick, closes the database after the first job, reopens it and finishes the two remaining jobs. Ordered replay yields three workflow status notifications and one document notification per engine. The other tenant receives no workflow status. RelayQL projects the committed document. The observed single retrieval fact matches its fixture label.

The isolated executable run took 0.55 s overall. The concurrent operation group took 66.45 ms on SQLite and 57.75 ms on Native. The post-reopen group took 19.00 and 71.27 ms respectively. RelayQL itself took 0.341 and 0.170 ms. These are one fixture per engine with direct scheduler ticks and direct replay. The separate authenticated fan-out and context fixtures measure notification delivery and retrieval latency over a sustained series of requests. [Isolated test trace](isolated.log) · [Fan-out](../../phase16-iteration5-reactive/README.md) · [Context](../../phase16-iteration5-context/README.md) · [Workflow throughput](../../phase16-iteration5-workflows/README.md)

A separate repeat samples the test's private `TMPDIR` every 5 ms, summing regular-file logical lengths while each engine's temporary root exists. Peak sampled live bytes were 1,201,576 for SQLite and 1,448,756 for Native. Peak process RSS across both arms was 22,904,832 bytes and peak physical footprint was 8,389,040 bytes. Directory sampling has its own timing overhead and may miss transient peaks. The first sandboxed attempt passed the test and macOS denied its resource-counter access. [Resource repeat](resources.json) · [Resource counters](resource-time.log) · [Sandboxed counter denial](resource-time-sandboxed.log)

```sh
cargo test --locked --offline -p relay-core --all-features \
  --test phase10_1_disk autonomous_application_recovers_and_replays_document_and_workflow \
  -- --exact --nocapture
```
