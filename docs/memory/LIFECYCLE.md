# Memory lifecycle

Voice Duplex can store an opt-in generated conversation-summary checkpoint
through its external post-call summary job. The checkpoint records a pinned
model revision, the terminal consented session version, finalized user
transcript revisions and an expiry derived from the oldest contributing
transcript. Review verifies the exact completed job result and all source
revisions, with resynchronization on concurrent partition writes. It uses the
application's explicit review path. Automatic prompt inclusion and dependency
tracking for independent persistent-memory corrections and forgetting remain
open. [Checkpoint evidence and reproduction](../benchmarks/phase16-parallel-iteration10/README.md)

Call `Tenant::persistent_memory` or the authenticated `persistent_memory` command with a logical collection, private or shared scope, and a typed operation.

| Operation | Durable result |
| --- | --- |
| `remember` | Creates the first version or starts a new version after a tombstone. An active record with the same ID causes a conflict. |
| `correct` | Requires the current version and records a correction classified separately from ordinary replacement. |
| `supersede` | Requires the current version and creates a replacement with the caller-supplied classification. |
| `forget` | Requires the current version and clears the current payload, embedding and earlier versions in one transaction. |
| `inspect` | Returns one current record if visible to the credential and still retained. |
| `history` | Returns the current version followed by authorized retained revisions in reverse order. |
| `list` | Pages current visible records by an opaque cursor. Scope and collection are reapplied at every page. |
| `recall` | Selects applicable records by validity, observed time, hard filters and optional ranking. |
| `purge_expired` | Removes expired payloads from live storage in a bounded compare-and-swap page. Continue with `next_after`. |
| `reindex` | Builds candidate postings and expiry entries for records created before indexed recall. Returns `indexed`, `next_after`, and `complete`. |

A mutation ID belongs to one owner, collection, tenant and partition. An identical replay returns the original acknowledged version, including after forgetting. Reusing it with different content returns an idempotency conflict. An optimistic version conflict can be resolved by inspecting the current version. Receipts preserve the request fingerprint and result version, and tombstones preserve monotonic versioning. Both remain available for retry and contain no memory text or embedding.

A memory can retain up to four preceding revisions within its 24 KiB state limit. Revision input is bounded by a 12 KiB request and 4,096 UTF-8 bytes of text. Structured properties support up to twelve scalar values or 2 KiB in aggregate. Related entity IDs are bounded at eight. Validity intervals use Unix milliseconds and exclude their end. A recorded-time query can only see revisions already observed at that time. Retention uses the current clock even when a query supplies historical time.

An optional `lifecycle` field uses `episodic`, `semantic`, `procedural`, or `working`. It records the application's intended use alongside the existing category and conflict key. Working records require a retention deadline. Procedural records require an explicit or correction classification. All four use existing source validation and temporal rules. A correction or supersession inherits an omitted lifecycle and an omitted working-memory deadline. An established record cannot switch lifecycle. Requests that omit the field follow existing behavior, including receipt fingerprints and query ranking.

An expired record disappears from live and historical retrieval immediately. Explicit purge examines up to four physical records per transaction. An indexed collection seeks the earliest retention deadlines first. Older collections and in-progress legacy purge cursors continue through record order. Purge cursors are opaque and a purge applies to records with authorized sources. Existing backups preserve their historical snapshots. Secure erasure of retired media follows the operator's storage policy.

New collections build their candidate postings with each shard-local write. For older collections, call `reindex` without a cursor to start or resume the saved checkpoint. Subsequent steps can use the returned `next_after`. Each step indexes a bounded page while compare-and-swap protects the authoritative rows. Its checkpoint commits with the postings. Logical memory versions and retry receipts stay stable. A stale continuation can resume from the saved checkpoint without a cursor. A mixed-version writer deployment must finish upgrading writers before enabling indexed retrieval for an existing collection, since older binaries do not maintain the postings.
