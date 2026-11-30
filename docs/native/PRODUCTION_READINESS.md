# Production readiness

SQLite is the production backend. The native kernel remains experimental.
Promotion requires verified backup and restore, offline migration, supported
record sizes, bounded shard memory and recovery, platform qualification,
physical power-loss validation and sustained tests with real tenant routing,
durable event replay and voice operations.

Run the native adapter and optimized Phase 7.2 SQLite at the same workload,
durability and offered rate. Test the 1.5× sustainable-throughput or 30%
lower p99 gate with acceptance, availability and storage use held comparable.
A raw key/value win cannot satisfy this contract. Promote only after explicit
approval and a tested rollback.

Phase 8.1 adds an explicit embedded native document option. Promotion still
requires service-level p99 and acceptance evidence, sustained voice parity,
globally bounded resources, catalog-aware backups and physical recovery
validation. The isolated shared log is a research feature.

Phase 8.2 removes the serial group path in the native document adapter.
Promotion still requires the sustained runtime acceptance and latency
gates, completed secondary-index and voice behavior, complete resource
accounting and catalog-aware operational recovery.
