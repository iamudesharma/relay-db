# Group commit

The committer immediately drains available queued work by priority. Entry,
estimated-byte and per-tenant limits bound grouping under the supported
configuration. Each entry owns its predicates, page effects, commit record
and outcome. A conflicting entry cannot roll back a sibling. Accepted
transactions share a single successful WAL sync. The engine reports groups,
logical transactions, appended bytes, append time and sync time, with
checkpoint barriers excluded.

The batching window is zero. The current lane order prioritizes voice,
then realtime, then bulk. Sustained demand in higher lanes can delay bulk.
Deadline-aware admission, adaptive dwell and a measured fairness contract
remain open. [Measurements](BENCHMARKS.md).

## Phase 8.1

The default window is still zero. An explicit window up to two milliseconds
can delay a queue that already contains multiple entries, and ends early for
voice work, a full group or a pending checkpoint. An isolated request starts
without a fill delay. The kernel measures WAL commit barriers separately from
all successful data and WAL syncs, including metadata and initialization.
This is a bounded backlog-triggered policy. It has no deadline prediction or
measured fairness guarantee under sustained higher-priority traffic.
