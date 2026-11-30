# Runtime latency and admission

The exact Phase 8.1 replay keeps one submitter per shard. A submitter waits
for its write before taking the next one, so this workload cannot produce
scheduler groups larger than one. The concurrent arm uses four write
submitters per shard with the same arrival generator, bounded queue, seed,
documents and retention. Both engines run each arm.

The benchmark retains scheduled-to-completion, harness queue and worker
service histograms. It reports open-loop refusals separately from runtime
errors and counts completions after the deadline as drain work. The native
group counters also report scheduler groups, requests, kernel barriers
and transactions, append and sync time. The current build adds native
callback preparation, root publication and ambiguous-group counters.
Data sync counters measure activity seen during grouped adapter calls.
Asynchronous checkpoint work can fall between those samples.

These metrics do not establish where every read-tail sample spent its time.
The existing native lookup profiler remains available at the kernel boundary.
A joined per-request profile through reactor dispatch, pager and checkpoint
interference, plus controlled read-only, overflow and checkpoint cases, is open.
