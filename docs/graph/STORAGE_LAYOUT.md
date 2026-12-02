# Graph storage layout

A graph record belongs to a tenant, logical partition and collection. Routing and credentials supply this scope. Node IDs, edge IDs and embedding IDs each have their own namespace. Equal IDs across these namespaces or across scopes identify different records. Two edges may have the same source, target and relationship type if their edge IDs differ. Node and edge responses include the authenticated tenant and partition.

## Primary records

The existing versioned document table holds collections with the internal prefixes `\0node/`, `\0edge/`, `\0vector/`, `\0alias/` and `\0merge/`. Public document operations reject NUL in collection names. An alias primary key is SHA-256 of the validated namespace, a zero separator and normalized identifier. The stored value retains its original identifier, target and supplied evidence. A merge is a redirect keyed by its source entity.

Native retains its original binary Float32 envelope. SQLite stores the same little-endian payload in a reversible hexadecimal document field. Nodes and edges carry JSON properties with document-size bounds. Each new `PutNode` accepts one to sixteen labels. Indexed property names are validated identifiers. Node creation, updates and typed node or edge puts accept up to 32 top-level properties. Nulls, booleans, numbers and strings up to 256 bytes support exact equality lookup. Nested values and longer strings remain in the primary body. Numeric lookup uses the scalar's serialized JSON representation.

## Ordered keys

Native stores the following keys in its existing tree. SQLite shard schema 10 adds a `STRICT, WITHOUT ROWID` table named `graph_keys` with primary key `(tenant_id, partition_id, key)`. Both adapters use the same inner key bytes. The first byte selects the namespace. Tenant, partition, collection and path components carry unsigned 16-bit little-endian byte lengths. A final identifier suffix permits an ordered prefix scan and exclusive cursor. The scope clock omits the collection, so all graph changes in one partition transaction agree on recording time.

| Tag | Meaning | Suffix after the scope and collection |
| --- | --- | --- |
| 41, 42 | Current outgoing and incoming adjacency | Endpoint, relationship type, edge ID |
| 43 | Current metadata and retained periods | Record kind, ID |
| 44 | Archived primary body | Record kind, ID, big-endian version |
| 45, 46 | Historical outgoing and incoming candidates | Endpoint, relationship type, edge ID |
| 47 | Current node label | Label, node ID |
| 48 | Current exact property | Field name, typed scalar encoding, node ID |
| 49 | Protected node or embedding reference count | Record kind, ID |
| 4a | Incoming canonical merge count and member index | Target ID for the count, or target ID, `members`, source ID for membership |
| 4b | Monotonic graph recording clock | Tenant and partition only |
| 4c | Earliest complete historical adjacency time | Collection only |
| 4d | Retained identity audit index or entry | `subject`, node ID or `entry`, audit ID |

Tags in the table are hexadecimal. Current and historical adjacency values contain edge IDs. The reader loads the authoritative edge and validates its direction, type, validity and endpoint visibility at the requested time. Historical indexes retain endpoint/type combinations across the record's surviving versions. This supports edge rewrites without scanning unrelated relationships.

## Opening earlier native graphs

The multimodel build upgrades old node and edge records before admitting requests on a shard. It processes nodes before edges, scans at most sixteen graph documents per page, and seeks past unrelated document collections. Each backfill batch commits new metadata with the indexes and reference counts it describes. Reopening after interruption skips completed records. A shard-global format marker records completion. An unknown marker fails opening. The primary version, audit stream and idempotency state retain their existing meanings.

Older records with no recording-time evidence report an unknown creation timestamp. Historical reads before the upgrade's first observed image can require resynchronization. Large legacy graphs can incur additional first-open work. Older native writers do not maintain these additional graph indexes. [Temporal model](TEMPORAL_MODEL.md)

Identity review evidence uses graph key tag `0x4d`. A scoped subject key lists up to sixteen audit IDs and recording times. Each scoped entry key stores one evidence body shared by its involved subjects. The same writer transaction maintains binding, undo, eviction and subject erasure. [Identity audit](ENTITY_RESOLUTION.md)

A legacy node may name an embedding that has yet to arrive. Migration preserves that ID as a dependency. Hybrid search reports the missing vector until it is supplied. Once supplied, deletion is blocked while its owner or a retained owner revision references it. New model writes require referenced vectors to exist in the shard-local transaction.

## Current-read metadata

Current reads recover recording timestamps from the existing metadata envelope and validate each retained historical entry with a streaming typed decoder. The decoder holds one entry at a time and rejects an invalid required field or more than sixteen historical entries. The reader checks its remaining scratch budget against the raw bytes and the decoding allowance. Historical lookups retain their interval selection and resynchronization checks. A full-history, reopened one-hop lookup at 128 KiB exercises both backend implementations. [Probe and outcomes](../benchmarks/phase8-6-native/SEMANTIC_CONTROLS.md#full-history-memory-reproduction)
