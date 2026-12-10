# Memory provenance and privacy

Every operation resolves the authenticated tenant, logical partition, scope and collection before reading or writing memory. A delegated capability still needs the underlying GraphRAG or voice scope for records that reference either subsystem. The runtime checks underlying collection authorization again on each source lookup. Inspect, lists, history and recall omit records whose evidence the credential cannot access.

| Source | Verification |
| --- | --- |
| `user` and `application` | A supplied reference identifies the input. Its truth and the identity of its author remain application responsibilities. |
| `knowledge` | The exact source version must be the currently published version in an authorized GraphRAG collection. Deleted or superseded versions stop grounding existing memory immediately. |
| `conversation` | The exact session generation and turn epoch must resolve to an authorized finalized turn. Partial transcripts and audio are outside this path. |
| `reviewed_transcript` | The exact Voice Duplex user transcript and candidate artifact must remain accessible and the owning terminal session must still carry recording consent. Publication also checks the committed candidate workflow job. |

Stored memory text is untrusted content. A verified source reference establishes the referenced record's identity and availability. The application assesses the claim itself and can retrieve authorized source text through the source's own API.

## Reviewed transcript publication

Voice Duplex requires human confirmation before issuing the existing `persistent_memory` write with a `reviewed_transcript` source. The source includes the session, principal, configured voice agent, transcript and artifact IDs and revisions, and proposal ID. The caller must have writer access to the destination and read access to the Voice Duplex source collections. The private collection name binds the authenticated tenant, source principal, and configured voice agent. The existing private scope also binds the authenticated database agent identity.

RelayDB verifies the exact finalized user quotation and the selected proposal's category, key, classification and polarity. It independently checks the completed candidate workflow's artifact ID, version and canonical body digest. The memory and its receipt commit within the same tenant partition as the four source version checks. SQLite checks revisions inside its write transaction. Native attaches the source versions as existing conditional batch expectations. An intervening edit or deletion aborts publication without changing the source or creating a second memory. A retry with the original mutation identity can recover an acknowledged version. The reviewer credential is checked before entering the shard write. Catalog credential revocation and a started shard write have separate transaction boundaries.

Every later lookup revalidates the consented session and the retained transcript and artifact revisions. Source loss or consent withdrawal makes the memory unavailable for current and historical retrieval. The completed workflow job is evidence for initial publication, and its terminal retention does not revoke an already-reviewed transcript. Set the memory's retention deadline to the Voice Duplex source policy deadline. Forget removes the live payload and history using the ordinary memory operation. Previously completed backups preserve the source and retention policy at their snapshot. Publication requires a build with durable workflow support.

Protected namespaces are accessible through the dedicated memory API. Ordinary event replay contains public mutations. Local database administration and authorized backups have underlying storage authority. Shared scope is explicit and stays within the authenticated tenant partition.

Memory postings and ordered expiry records use protected namespaces. Forget and expiry remove their associated postings in the same shard transaction as changes to the authoritative record. Source validation continues to exclude stale or unauthorized evidence after candidate discovery. Older backups keep their original versions and may contain earlier live data. Retention and restore procedures should account for those copies.

## Tenant purge

The owner-only purge writes its durable catalog intent before cleanup on SQLite and experimental Native. It takes the existing quiesced maintenance gate and revokes live credentials and voice sessions. It clears ephemeral values and resident retrieval indexes, removes the tenant's derived vector files, and deletes the live shard records, receipts, replay history, subscriptions, grants and credentials. Native deletes in batches of at most 16 keys and clears both hashed secondary-index generations before each owning schema. An interrupted intent keeps the tenant unauthenticated and resumes on retry, startup or before an attempted live backup. A failed resume aborts backup publication. The gate can temporarily pause unrelated requests during maintenance, and unrelated data and replay cursors retain their scope.

Native retains a hashed partition-name key and a random cursor fence per purged partition and shard. A newly provisioned tenant with the same name rejects cursors from its previous incarnation. Catalog schema 8 prevents older releases from opening a live root whose purge or cursor contract they cannot honor. The catalog keeps a tenant-redacted administrative purge entry. Existing backup archives retain their original data and credentials under restore authority. Live deletion, physical page reuse, WAL reclamation and erasure of immutable archives or media have separate boundaries. [Focused purge evidence](../benchmarks/phase15-1-stabilization/purge/README.md) · [Production criteria](../PRODUCTION_READINESS.md#foundational-correctness)
