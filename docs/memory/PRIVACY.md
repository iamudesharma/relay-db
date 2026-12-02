# Memory provenance and privacy

Every operation resolves the authenticated tenant, logical partition, scope and collection before reading or writing memory. A delegated capability still needs the underlying GraphRAG or voice scope for records that reference either subsystem. The runtime checks underlying collection authorization again on each source lookup. Inspect, lists, history and recall omit records whose evidence the credential cannot access.

| Source | Verification |
| --- | --- |
| `user` and `application` | A supplied reference identifies the input. Its truth and the identity of its author remain application responsibilities. |
| `knowledge` | The exact source version must be the currently published version in an authorized GraphRAG collection. Deleted or superseded versions stop grounding existing memory immediately. |
| `conversation` | The exact session generation and turn epoch must resolve to an authorized finalized turn. Partial transcripts and audio are outside this path. |

Stored memory text is untrusted content. A verified source reference establishes the referenced record's identity and availability. The application assesses the claim itself and can retrieve authorized source text through the source's own API.

Protected namespaces are accessible through the dedicated memory API. Ordinary event replay contains public mutations. Local database administration and authorized backups have underlying storage authority. Shared scope is explicit and stays within the authenticated tenant partition.

Memory postings and ordered expiry records use protected namespaces. Forget and expiry remove their associated postings in the same shard transaction as changes to the authoritative record. Source validation continues to exclude stale or unauthorized evidence after candidate discovery. Older backups keep their original versions and may contain earlier live data. Retention and restore procedures should account for those copies.

## Tenant purge

The owner-only purge writes its durable catalog intent before cleanup on SQLite and experimental Native. It takes the existing quiesced maintenance gate and revokes live credentials and voice sessions. It clears ephemeral values and resident retrieval indexes, removes the tenant's derived vector files, and deletes the live shard records, receipts, replay history, subscriptions, grants and credentials. Native deletes in batches of at most 16 keys and clears both hashed secondary-index generations before each owning schema. An interrupted intent keeps the tenant unauthenticated and resumes on retry, startup or before an attempted live backup. A failed resume aborts backup publication. The gate can temporarily pause unrelated requests during maintenance, and unrelated data and replay cursors retain their scope.

Native retains a hashed partition-name key and a random cursor fence per purged partition and shard. A newly provisioned tenant with the same name rejects cursors from its previous incarnation. Catalog schema 8 prevents older releases from opening a live root whose purge or cursor contract they cannot honor. The catalog keeps a tenant-redacted administrative purge entry. Existing backup archives retain their original data and credentials under restore authority. Live deletion, physical page reuse, WAL reclamation and erasure of immutable archives or media have separate boundaries. [Focused purge evidence](../benchmarks/phase15-1-stabilization/purge/README.md) · [Production criteria](../PRODUCTION_READINESS.md#foundational-correctness)
