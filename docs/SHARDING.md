# Sharding

An exclusive directory lock protects the catalog and shard lifecycle. Every
cataloged physical shard has its own SQLite WAL database and writer. Startup
verifies known shards and initializes any additional configured shards before
publishing their routes. A missing cataloged shard or invalid route fails
startup. Workers load lazily and existing routes remain stable when the
shard count changes.

A tenant has a default partition for shared data. Trusted owner code can add
named partitions with separate actor identities and keys. Placement chooses
the lowest assigned partition count divided by shard weight, with lower shard
ID breaking ties. Several tenants and several partitions of one tenant may
share one shard. Conversation placement is an application choice.

The v1 migration maps each tenant and its existing credential to its original
shard as the default partition. Tenant readers can fan out reads across their
selected partitions. Durable transactions remain partition-scoped.
[Shard lifecycle and controlled moves](PHASE5.md#shards-and-maintenance).
