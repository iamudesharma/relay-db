# Iteration 4 adaptive intelligent context

Adaptive execution is opt-in on the existing graph-enabled `intelligent_context`
command. It shares structured candidate reads when one complete pinned posting
range covers the requested memory source plans. Scoring, authoritative filters,
conflicting assertions and graph evidence retain their existing semantics. A
separate optional token estimate caps the memory-and-evidence envelope. [Request
contract and limits](../../memory/CONTEXT_ASSEMBLY.md#adaptive-execution-and-context-token-estimates)

## Reproduction

Run the fixed and adaptive HTTP paths on the same frozen dual release and use
separate disposable roots for each backend. The eight additional paraphrases
are fixed in the driver. They query the same authored, temporally versioned
facts as the prior composition fixture. This measures relevance preservation
under a selective subject and scalar filter on a small corpus. Independent
documents, large broad recall, runtime contention and dedicated qualification
remain separate investigations.

```sh
out=docs/benchmarks/phase16-iteration4-context
bin=target/phase16-iteration4-dual/release/relaydb
python=sdks/python/.venv/bin/python
PYTHONDONTWRITEBYTECODE=1 "$python" scripts/phase16/adaptive_context.py \
  "$out/sqlite" --binary "$bin" --backend sqlite
PYTHONDONTWRITEBYTECODE=1 "$python" scripts/phase16/adaptive_context.py \
  "$out/native" --binary "$bin" --backend native
```

The probes alternate order and use the same authenticated loopback service,
request cadence, fixed statement labels, graph links, candidate limits and
timing boundary. The driver checks source and revision concordance, orders,
independent conflicts, evidence identities and prohibited collection access.
Counters report logical snapshot reads and submitted indexed hydration keys.
Process samples are local before/after snapshots. Request tokens, authorized
source credentials and verification cursors are absent from diagnostic captures.

## Local results

Each arm completed all 40 requests and returned all 120 labeled fact instances.
Every pair preserved ordered memory revisions, independent conflicts and exact
graph evidence. Both plans retained five verified same-source alias links per
backend. The adaptive plan used the common range in all 40 requests on each
engine. Every scope-denied request was refused and the second tenant returned
zero records and links. All successful calls used one round trip and reported a
complete result.

| Engine | Execution | p50 | p95 | p99 | Indexed keys p95 | Logical reads p95 | Response bytes p95 | Estimated context tokens p95 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite WAL/FULL | Fixed | 5.46 ms | 6.43 ms | 9.53 ms | 21 | 22 | 4,028 | 1,016 |
| SQLite WAL/FULL | Adaptive | 4.54 ms | 6.35 ms | 13.05 ms | 9 | 10 | 4,032 | 1,016 |
| Native global WAL | Fixed | 3.80 ms | 5.51 ms | 6.04 ms | 21 | 22 | 4,028 | 1,016 |
| Native global WAL | Adaptive | 3.47 ms | 4.75 ms | 5.32 ms | 9 | 10 | 4,043 | 1,016 |

SQLite tail latency increased at p99. The small local sample supports a
reduction in logical discovery work and preservation of results on this scoped
fixture. General tail-latency and relevance qualification remain open. SQLite
RSS was 17.69 MiB before and 20.45 MiB after both arms. Native
RSS was 16.50 MiB before and 18.20 MiB after both arms. These are process
snapshots across both policies. The host reported zero compiler processes and
no additional swap-outs at the sampled boundaries. SQLite and Native used the
same frozen dual executable. [SQLite raw capture](sqlite/observations.jsonl) ·
[Native raw capture](native/observations.jsonl) · [Verified hashes](captures.sha256)

## Correctness verification

```sh
target=target/phase16-iteration3-tests
cargo test --locked --offline --jobs 2 --target-dir "$target" -p relay-core \
  --features native-multimodel,native-shared-wal --lib graph_memory::tests:: -- --test-threads=1
cargo test --locked --offline --jobs 2 --target-dir "$target" -p relay-core \
  --no-default-features --features native-multimodel,native-shared-wal \
  --lib graph_memory::tests:: -- --test-threads=1
cargo test --locked --offline --jobs 2 --target-dir "$target" -p relay-server \
  --features graph,native-shared-wal --test network \
  intelligent_context_uses_existing_http_scope -- --test-threads=1
tsc --strict --noEmit --module nodenext --target es2022 sdks/javascript/test/types.mts
```

The earlier compile captures retain in-progress cross-workstream dependency
failures. The completed graph-memory selection passed six tests in the dual
build and six in the Native-only build. Fixtures exercise exact historical
revisions, alias evidence, independent conflicts, candidate truncation,
empty graph quota, fallback without a shared range, and the token cap. The
authenticated HTTP test passed for both engines with loopback permission. The
restricted credential remains forbidden. TypeScript strict checking passed.
[First compile](core-dual.log) · [Second compile](core-dual-retry.log) ·
[Dual test](core-dual-current.log) · [Native-only test](core-native-only.log) ·
[Loopback test](http-loopback.log)
