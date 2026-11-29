# Benchmarks

Phase 1's concurrency integration test holds an uncommitted write in one
physical shard while another shard commits. It also verifies that a reader
sees only committed data. This is a correctness test.

The planned benchmark suite will record hardware, OS, SQLite settings and
durability profile for each run. It will compare one-file SQLite with RelayDB
at several shard counts and measure throughput, latency distributions, queue
pressure and memory under read-heavy, write-heavy and mixed load. Performance
baseline measurements are pending.
