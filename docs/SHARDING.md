# Sharding

An exclusive directory lock protects the catalog and shard lifecycle. Each
cataloged SQLite shard has its own WAL database and writer. Startup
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

## Organizations and users

Use one tenant for the organization. Keep organization-wide data in the
`default` partition and give users named partitions for private data. For
example, `relaydb partition-create acme alice-private alice` provisions a
partition and issues its credential. Each credential resolves to one tenant,
one partition and that partition's physical shard. Alice and Bob can use
different physical shards within Acme. A durable transaction stays in one
partition, including when two partitions share a physical shard.

Each physical shard adds its own data file and writer. SQLite and independent
Native layouts can add shards for new placements while preserving existing
routes. A shared Native WAL layout fixes its physical shard inventory and WAL
group membership at creation. Adding users and partitions uses those existing
shards. A shared WAL group uses one durability coordinator, so physical shard
parallelism and WAL sync capacity depend on the layout and storage device.
[Native durability layouts](native/DURABILITY_GROUPS.md)

Set business quotas in the application or gateway. RelayDB's default server
configuration applies no fixed per-tenant request rate. Authentication and
partition grants authorize each operation, and bounded queues, memory and
storage admission report overload when the database runs out of capacity.
