# Sharding

A directory lock prevents multiple RelayDB runtimes from opening the same
local directory. The catalog lists physical shards and maps tenant IDs to
one shard each. New tenants share shards. Placement uses the number of
assigned tenants, with the lower shard ID as the tie-breaker.

The runtime opens every cataloged shard and initializes any additional
configured shards. It publishes new shards to the catalog after initializing
their database files. A missing cataloged shard fails startup. Existing
assignments remain stable when the shard count increases or a caller reopens
with a lower configured minimum. Work against distinct shards uses distinct
writer threads and files.
