# Memory consolidation

RelayDB groups related assertions by subject, category and conflict key. This identity is supplied by the application. Recall suppresses exact repeated facts from the same evidence source in assembled context and surfaces eligible conflicting assertions. A deterministic preference order uses classification, recency and polarity. Semantic and lexical relevance help choose groups while preserving source references and persistent record identities.

Applications can schedule review by paging a collection, inspecting candidate histories, and submitting explicit `correct` or `supersede` requests with the current version and a stable mutation ID. Model-generated summaries and consolidated assertions can be submitted as application-supplied memory. A model caller should carry the source reference and classification into the new version. Errors on conflicting versions require reading the current version before trying the proposed change again.

The implemented path supports review and a single-record conditional commit. Automatic duplicate merging, background inference, and atomic consolidation across memory IDs or partitions remain qualification work. [Typed lifecycle](LIFECYCLE.md) · [Source verification](PRIVACY.md)

## Opt-in expiry schedule

The existing RelayDB server can run one bounded expiry page per 30-second tick. Add up to 32 explicit scopes to the trusted server JSON configuration. A credential ID identifies an existing catalog writer and is separate from the secret API key. The server re-resolves identity, role and scope for every page. A revoked credential stops the scope's work until it is configured with an authorized replacement.

```json
{
  "persistent_memory_expiry": [
    {
      "credential_id": "0123456789abcdef0123456789abcdef",
      "collection": "decisions",
      "scope": "private"
    }
  ]
}
```

Scopes advance round-robin on one maintenance permit. The job uses the same authorization, transaction, cursor and source rules as manual `purge_expired`. An interrupted page retries the same position. A restart begins again from the first pending expiry, so durable completed deletes are naturally skipped. Shutdown stops scheduling new pages. Operator metrics expose configured scope count, pages, completed passes, removed revisions, retries, authorization failures and other errors. Purge uses the ordered expiry index for covered collections. Legacy collections can use resumable `reindex` first. [Reindex and retention](LIFECYCLE.md)

The schedule performs expiry cleanup. Policy-driven merging, derived-index rebuild orchestration, compaction, and backup verification schedules remain separate work.

## Conservative review boundaries

Recall can suppress a repeated assertion only when its subject, category, conflict key, text, polarity, classification, properties, related entities, validity, retention and evidence identity agree. Independent evidence and opposing assertions remain distinct. Both original record IDs retain their separate inspection and lifecycle behavior. A bounded query can leave the candidate set incomplete, so its result alone cannot establish that a group is safe to merge.

For an explicit correction, record the authorized evidence and expected record version with the proposed mutation. Retrying the same decision uses the original mutation ID and payload. A changed payload with that ID is rejected. A stale version on a new decision requires a fresh inspection and review. Durable revisions and receipts support this single-record workflow. The exact-source review below adds durable progress for finding candidates. Applying a batch of destructive decisions or rewriting graph references still requires a separate verified policy.

The Phase 15.3 shared-corpus cases verified those boundaries over authenticated HTTP. On both backends, the same correction replayed its original version after reopen, altered replay returned `IDEMPOTENCY_CONFLICT`, and outdated versioned review returned `VERSION_CONFLICT`. Direct recall kept independent confirmation and contradiction while suppressing the repeated same-evidence assertion. A separate graph guard supported the other equivalent ID, which exposed the need to account for explicit references when interpreting context deduplication. [Verified cases and raw captures](../benchmarks/phase15-3-stabilization/memory/README.md)

## Opt-in durable exact-source review

Add a `consolidation_review` job name to an entry in the existing `persistent_memory_expiry` configuration list. That entry runs exact-source review under its configured writer and scope. Entries without the field keep their expiry behavior. Use a separate entry when a collection needs both operations. The same 32-entry limit and one-page-per-tick schedule apply.

```json
{
  "persistent_memory_expiry": [
    {
      "credential_id": "0123456789abcdef0123456789abcdef",
      "collection": "decisions",
      "scope": "private",
      "consolidation_review": "review-2026-12"
    }
  ]
}
```

The reviewer examines up to four authoritative memory states and at most eight earlier group members per state. It uses the existing ordered conflict-group index and the same equality conditions as context consolidation. Only currently valid, retained observations with a verified or explicitly supplied source count. An authorized exact repeat needs agreement on the original source and every assertion field used for context deduplication. Distinct evidence, contradictory facts and record IDs stay intact. An unindexed or over-budget peer set is counted as deferred. [Review policy and limits](../../crates/relay-core/src/persistent_memory/consolidation.rs)

The job persists one checkpoint under the authenticated scope with totals, cursor and a digest chaining committed decision pages. The record contains no memory text or source bodies. A version-conditional checkpoint commit prevents repeated pages when a reply is lost or a worker stops after commit. Restarting with the same job name resumes from the durable cursor. A completed job name performs no further writes. A new job name starts a new pass and retains the earlier audit checkpoint until tenant cleanup. Operator metrics expose applied pages and completed reviews. The embedded `review_persistent_memory` method returns the durable progress. [Scheduler and metrics](../../crates/relay-server/src/persistent_expiry.rs)

Each page records the versions it observed. New writes can sort before an existing cursor and are included in a later explicitly configured pass. The audit digest records review work and supplies no current identity mapping. Recall and graph eligibility still use their authoritative checks, so forgetting and expiry take effect independently of completed reviews. Automated deletion or identity rewriting remains open until there is a policy and a way to preserve external graph references. [Lifecycle](LIFECYCLE.md) · [Privacy](PRIVACY.md)

Both final releases completed all 3,900 workflows in the matched 65-second foreground diagnostic while executing expiry and review. Each completed one review page, kept both exact-source records at revision one, removed only the configured expired record, and verified acknowledged writes and retained replay after reopen. [Measured workloads and recovery](../benchmarks/phase15-3-stabilization/continuation/maintenance/README.md)
