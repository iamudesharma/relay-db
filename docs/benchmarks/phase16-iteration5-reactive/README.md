# Shared reactive evaluation

The opt-in shared path coalesces live predicate replay and exact-head projection
work. Different credentials retain separate live collection authorization,
resume tokens and acknowledgement. The bounded registry keeps no persisted
state. [Reactive contract](../../REACTIVE_SUBSCRIPTIONS.md)

## Verification

```sh
CARGO_INCREMENTAL=0 cargo test --locked --offline -p relay-server \
  --features native-shared-wal,reactive-shared-evaluation --test reactive_documents -- --test-threads=1
CARGO_INCREMENTAL=0 cargo test --locked --offline -p relay-server \
  --features native-shared-wal,reactive-shared-evaluation --lib reactive_socket::shared -- --test-threads=1
```

The new socket fixture uses twelve equivalent watches with two authorized
credentials, an inverse predicate, a separate tenant, and a prohibited
collection grant. It asserts one exact lookup per distinct predicate for the
same committed change, distinct cursors across tenants, and token binding to the
originating credential. Existing regressions cover restart, duplicate replay,
retention exhaustion, revocation, tenant purge, backpressure and invalidation.

## Local fan-out method

The driver compares the archived Iteration 4 release and frozen Iteration 5
candidate with matching fixture inputs. Each logical watch occupies one
physical socket. All watches target one authorized collection and one
equivalent typed predicate. Setup is paced in cohorts of 24 sockets, and
the write rate is held fixed within each matched pair. At higher watch counts
the driver uses lower per-arm rates so acknowledgement traffic stays inside the
existing per-tenant rate limit. Every write is followed by receipt and ack on all
watches before the next offered burst. Dispatch lateness remains visible. The
1, 4 and 8-watch arms use eight writes/s. The 16, 32 and 64-watch arms use four,
two and 0.8 writes/s respectively. The timings measure a lockstep diagnostic.
The one reader per shard and ordinary production permit pool remain fixed.

The driver records notification p95 and p99, setup, foreground GET tails,
sampled RSS, operator counters, failures, invalidations and retained replay.
The generator keeps all auth and checkpoint tokens private. Each server uses a
fresh disposable root. Old and new binaries retain individual fingerprints.
Run performance cases serially, after compilation finishes.

```sh
root=docs/benchmarks/phase16-iteration5-reactive
python=sdks/python/.venv/bin/python
old=target/phase16-iteration4-dual/release/relaydb
new=target/phase16-iteration5-dual/release/relaydb
PYTHONDONTWRITEBYTECODE=1 "$python" scripts/phase16/shared_reactive_fanout.py \
  "$old" sqlite baseline "$root/sqlite-baseline-8" --watches 8 --rounds 5
PYTHONDONTWRITEBYTECODE=1 "$python" scripts/phase16/shared_reactive_fanout.py \
  "$new" sqlite shared "$root/sqlite-shared-8" --watches 8 --rounds 5
```

## Local results

All 24 arms completed. Each implementation acknowledged 60 writes, replayed
all 60 retained events and delivered all 1,250 expected frames. Every archived
baseline invalidation corresponded to a memory permit refusal. Across the 12
baseline arms there were 185 invalidated watches and 185 memory permit
refusals. The candidate recorded zero of either and zero registry capacity
fallbacks. Foreground GET completed without refusals in all arms. Each
candidate arm evaluated five exact-head projections, one per fixture write.

| Backend | Sockets | Baseline → shared invalidations | Shared projection reads / reuses | Baseline notify p95 / p99 (ms) | Shared notify p95 / p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite | 1 | 0 → 0 | 5 / 0 | 2.28 / 2.28 | 2.35 / 2.35 |
| Native | 1 | 0 → 0 | 5 / 0 | 10.00 / 10.00 | 14.35 / 14.35 |
| SQLite | 4 | 2 → 0 | 5 / 15 | 4.67 / 4.81 | 4.56 / 4.62 |
| Native | 4 | 2 → 0 | 5 / 15 | 12.95 / 13.22 | 12.66 / 13.16 |
| SQLite | 8 | 6 → 0 | 5 / 35 | 5.26 / 5.40 | 5.40 / 5.47 |
| Native | 8 | 6 → 0 | 5 / 35 | 24.23 / 24.58 | 22.02 / 22.09 |
| SQLite | 16 | 13 → 0 | 5 / 75 | 7.03 / 7.14 | 7.61 / 7.89 |
| Native | 16 | 11 → 0 | 5 / 75 | 26.00 / 26.51 | 13.31 / 13.41 |
| SQLite | 32 | 25 → 0 | 5 / 155 | 7.14 / 7.24 | 8.83 / 9.25 |
| Native | 32 | 23 → 0 | 5 / 155 | 16.82 / 17.53 | 15.96 / 16.51 |
| SQLite | 64 | 50 → 0 | 5 / 315 | 11.29 / 11.72 | 8.03 / 8.33 |
| Native | 64 | 47 → 0 | 5 / 315 | 17.88 / 18.50 | 19.79 / 20.33 |

At 64 sockets each candidate recorded 10 replay reads and 630 reuses.
Live wait cycles can finish without
delivering a frame, so replay and projection reuse counts describe different
work. Foreground GET p95 at 64 sockets was 10.75 → 3.07 ms on SQLite and
3.05 → 3.69 ms on Native. Sampled RSS was 25.55 → 28.44 MiB on SQLite and
27.33 → 28.12 MiB on Native. The archived arms retained replay-correct
invalidation fallback, while the candidate delivered exact membership deltas.
Notification latency differences among releases include that workload
distinction.

The matrix used a shared macOS host with a transient unrelated compiler and
voice smoke process during early arms. The preflight and trial captures
retain the visible host state. Each point represents five committed writes,
with foreground probes paced throughout that arm. These windows establish
local behavior for one equivalent predicate and expose observed latency and
memory costs. Mixed fingerprints, sustained fan-out and dedicated-host
qualification remain open.

The baseline executable SHA-256 was
`81e0f27d59e9024e3484418542c9592a4dee79849f139efdb99018ef3a3bf962`.
The candidate executable SHA-256 was
`89fcf1c3c8e01da367089458973ff9b3bc9a35105bcf0a9df5830a9630db790d`.
Every arm records its own fingerprint and configuration.

[Iteration 4 raw fan-out baseline](../phase16-iteration4-reactive/README.md)
