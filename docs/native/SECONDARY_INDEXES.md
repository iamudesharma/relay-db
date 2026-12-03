# Transactional native document indexes

With `relay-core/native-storage`, an authenticated writer can declare up to eight indexes per collection with `Tenant::define_index`. A definition names one to eight top-level JSON fields, their types, and whether the combined key must be unique. The full scope includes tenant, partition, collection, index name and generation. The adapter derives a fixed-size namespace from the length-delimited scope with SHA-256. SQLite remains the default backend.

| Kind | Stored document representation and ordering |
| --- | --- |
| Bool | JSON boolean. False precedes true. |
| Signed, Unsigned | Exact JSON integer in the corresponding 64-bit range. Numeric ordering within the declared type. |
| Float | Finite Float64, accepting JSON numbers. Signed zeros compare equal. Conversion to Float64 can round large integers. |
| Text | JSON string ordered by UTF-8 bytes. |
| Bytes | Hex string decoded to bytes and ordered lexicographically. |

Indexes are sparse. A missing or null component omits the document. An incompatible populated tuple rejects the write. Composite keys compare left to right. Non-unique tuples use the document ID as their final tie-breaker. Each encoded key is bounded by the native index codec.

Ordinary document commits maintain every active index in the same WAL transaction as the authoritative record, revision, idempotency receipt and outbox. Ordered preparation uses the prior successful group member's root and a request-local map for pending ownership changes. Repeated mutations observe earlier changes. An unchanged encoded tuple generates no index write. A conflicting unique claim rejects the whole request. A shard with no declared indexes skips schema lookup on the scheduler's prepared path. Direct snapshot writes always validate their schema predicate.

## Create, rebuild and verify

Creation freezes writes to the target collection with a retryable overload response and continues serving reads and unrelated writes. The runtime builds an alternate generation in 16-row pages at bulk priority. It persists each continuation and its index records together. The active generation switches on completion. Rebuilding retains the prior generation for existing snapshots and reuses that generation's namespace at the next rebuild. At most two completed generations per index occupy storage. Failed uniqueness or field conversion triggers paged cleanup and preserves existing active indexes.

After interruption, repeat `define_index` with the same definition to finish or clean up the recorded build. Access to a building index starts after publication. A different definition for an existing name returns a conflict. `verify_index` pins one snapshot, checks each expected key and owner, and counts the stored entries to detect extras.

## Reads

`Tenant::scan_index(collection, name, predicate)` explicitly selects the index. Supported predicates are a typed tuple prefix and a half-open typed range. Absent indexes and unsupported values fail explicitly. `IndexScan::next_page` materializes documents at the pinned root in pages of 1–100. The cursor holds a shard lease and one of the runtime's bounded search slots. Every page rechecks the credential, including revocation. Drop a cursor after use to release its slots. This interface is available in the embedded Rust API. SQL query optimization and network DDL endpoints are separate surfaces.

`native_indexes` compares composite index ordering with SQLite across a multi-page backfill, verifies bounded-range results during concurrent writes, exercises failure rollback and repeated mutations, and checks rebuild and reopening. The adapter test interrupts a paged build, resumes it after reopen, and checks unique-key conflicts across members sharing one WAL barrier. The multi-model test verifies an indexed lookup after catalog backup and restore.
