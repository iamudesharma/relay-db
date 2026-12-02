# Closed 32-shard global WAL fixture

The first 32-shard global case in `shards.jsonl` failed with an overload response during fixture setup, before the measurement marker appeared. In an empty fixture, seeding visits one shard at a time. A finished shard can hold a shared segment frontier while later shards continue to append. The fixture-only helper preserves the same provisioning, write order and fixed 32-document batches, and completes a checkpoint after each shard. This makes each completed shard's frontier available for retention before seeding the next one. On a typed overload it requests a checkpoint and retries the same batch with bounded backoff.

During a diagnostic seed, the shared domain rejected a group at physical shard 28 with 536,820,756 retained bytes against a 512 MiB limit. The native process had reserved 712,730,368 bytes of its 1 GiB application budget. Checkpointing released the obstruction and the same batch succeeded. [First seed attempt](global32-first-attempt.txt) · [Retention retry evidence](global32-retention-retry-attempt.txt)

The helper closes the database, reopens it, authenticates each fixture partition and checks every ID, revision and document body in ascending order. The stored revision is the zero-based seed row index plus two, matching the normal native per-scope revision counter. It also verifies that every local WAL has no outstanding bytes and that each published frontier equals its checkpoint frontier. The helper closes the validated database before publishing the fixture path. The workload executable opens a disposable copy of that fixture. [Original capture](../shards.jsonl) · [Seed progress](global32-seed.txt) · [Verification result](global32-fixture.jsonl)

The helper verified 262,144 documents across 256 authenticated partitions. The frozen executable subsequently copied the fixture and completed the one-second smoke at 400 requests/s without refusals, expiry or worker errors. [Frozen binary smoke result](original-binary-smoke.json)

Only the isolated helper's example entry and seeding logic differ from the frozen measurement source. All 70 files recorded by the failed case matched the frozen source before applying the two-file patch. The measurement binary SHA-256 stays `7f263e841f17d8f8b7833ed35551eead8f084267a8b7c3edba491bf1698d82ed`. The helper has its own fingerprint and contributes fixture setup only. [Helper provenance](provenance.json) · [Helper patch](fixture-helper.patch) · [Build log](helper-build.txt)

## Reproduce

Apply the [runtime archive](../runtime-source.patch.gz) and the [runner delta](../runtime-runner-after-dwell.patch) to an isolated checkout of the recorded base commit. Apply `fixture-helper.patch` there with `git apply`. Set `RELAY_BENCH_FIXTURES` to the absolute fixture cache passed to the main runner, such as `$results/fixtures` in the main reproduction commands. The default below creates a cache for standalone reproduction.

```sh
cargo build --release --locked --offline --manifest-path experiments/native-storage/Cargo.toml --example phase83_fixture_seed
fixture_dir="${RELAY_BENCH_FIXTURES:-$(mktemp -d)}"
mkdir -p "$fixture_dir"
RELAY_BENCH_SEED_FIXTURE_ONLY=1 \
RELAY_BENCH_FIXTURES="$fixture_dir" RELAY_BENCH_GROUP_WIDTH=2 \
RELAY_BENCH_DWELL_US=100 RELAY_BENCH_SCHEDULE=1 RELAY_BENCH_CACHE_PAGES=4096 \
RELAY_BENCH_DIRTY_PAGES=1024 RELAY_BENCH_READERS_PER_SHARD=1 RELAY_BENCH_WRITERS_PER_SHARD=4 \
experiments/native-storage/target/release/examples/phase83_fixture_seed \
  mixed runtime83-global native 32 5 0 1300 80 uniform 32 7204
```

Use the unmodified benchmark executable and the same fixture directory for the measured workload. The helper's command-line window arguments are inherited from the existing runner, and fixture-only mode exits before scheduling arrivals.
