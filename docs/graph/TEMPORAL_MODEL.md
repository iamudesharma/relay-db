# Temporal graph facts

`Fact.valid_from` and optional `valid_until` describe the interval in which the application asserts a fact. An interval includes its start and excludes its end. Applications supply a consistent time unit for these signed integers and every query's `valid_at`. The interval cannot be empty. Both nodes and edges carry these bounds, source evidence and the explicit or inferred flag. An edge put can carry a supplied confidence from zero through one. Missing confidence remains absent.

`modified_at_ms` is RelayDB's recording timestamp for a version. Within each tenant partition the graph writer takes the larger of UTC Unix milliseconds and the prior recording clock plus one. All node and edge images in a logical transaction share that value. The persisted monotonic clock handles clock reversal and multiple transactions per wall-clock millisecond. Applications can save a returned recording timestamp for exact replay. A timestamp from another partition carries no ordering guarantee.

Graph queries combine two filters. The optional `recorded_at` selects the version known at that recording frontier. `valid_at` then filters the selected fact's asserted validity. Traversals apply both checks to edges and visited nodes. Omitting `recorded_at` selects current committed images. A point query exposes creation and last modification as known at its cutoff. A superseding commit later than that cutoff is hidden.

## Reading a recording timeline

A `node_history` or `edge_history` query takes a stable record ID and a result limit. It enumerates the retained revisions in descending recording order. Callers can begin without a timestamp. The response classifies each assertion as `current`, `expired` or `future` at the query's valid time. This status is independent of supersession. A superseded assertion can still describe a validity interval that includes the selected time.

```json
{
  "valid_at": 1780000000000,
  "operation": {"op": "edge_history", "id": "battery-preference", "limit": 5}
}
```

Each entry carries the actual typed record with its version, evidence, optional supplied confidence on edges, valid interval and recording interval. `modified_at_ms` starts the recording interval. `superseded_at_ms` is present when the next revision was already known at the query cutoff. A historical cutoff excludes all later assertions and later superseding timestamps.

When more retained revisions qualify, the result provides `next_before_recorded_at`. Pass it as the next operation's exclusive `before_recorded_at`. To repeat the same knowledge cutoff across pages, keep the original `recorded_at` or set it to the first page's newest recording timestamp. Each page uses its own authenticated snapshot. Concurrent retention can remove older revisions between requests. `history_truncated` indicates eviction and `creation_time_unknown` identifies an imported record with unknown original recording history. A cutoff preceding an available recording frontier returns `ResyncRequired`. A cutoff preceding a known creation time returns an empty history.

Timeline reads apply the same cancellation, grant, byte, work and response limits as traversal. An edge timeline verifies each endpoint's identity at that edge revision's recording time. If required endpoint history has expired, the request requires resynchronization. Hard graph deletion removes the per-ID history. Reading a private ID from an unrelated graph yields the same empty result as an absent ID.

## Corrections and retention

A correction to the same edge ID preserves the previous body and its evidence as a historical version. Different IDs can express conflicting claims or independent preferences at the same time. Deterministic retrieval policies decide which claim wins for a specific subject and relationship. Explicit negative or corrected claims can remain explainable by returning the selected relationship. [Query engine](QUERY_ENGINE.md)

Each node or edge retains its current image and up to sixteen prior versions. Recording intervals are half-open. Repeated writes to the same ID within one transaction archive only the preceding committed image. An older point query into an evicted interval returns `ResyncRequired`. Historical traversal also checks a collection-level adjacency frontier. It can require resynchronization once pruning has removed a required candidate edge. This conservative check prevents incomplete paths from being presented as complete. Retained versions protect their endpoints and referenced vector IDs from deletion. Hard graph deletion intentionally removes the record's retained images and historical adjacency. A later re-creation starts a new history.

Legacy native graph records predate recording timestamps. Their first upgrade image carries its observation time, an unknown original creation time and the original primary version. Queries requiring an earlier unknown version return `ResyncRequired`. Current label and scalar-property indexes serve the current recording frontier. Historical point reads and historical adjacency traversal use versioned data. Alias and vector ranking queries operate at the current recording frontier. [Storage layout](STORAGE_LAYOUT.md)

The cross-backend timeline tests check all three validity states, corrected endpoints, independent recording cutoffs, complete and partial pages, retention eviction, deletion, scope isolation, and refusal on edge or node budget exhaustion. The storage suite checks that only a committed transaction's final state enters retained history. [Test results](../benchmarks/phase9-graph/verification/query-timeline.log)
