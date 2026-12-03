# Scoped entity identity

A graph node ID identifies one record within its tenant, partition and collection. Applications can bind product SKUs, external IDs, or human-entered aliases to that record. `bind_alias` writes the binding and its evidence in the same model transaction as other graph or document changes. The pair of namespace and normalized identifier is unique within the graph. The reserved namespace `id` performs canonical ID resolution.

The `alias` namespace folds ASCII case, trims surrounding whitespace and collapses interior whitespace to a single space. External namespaces preserve exact bytes, including case. For example, `sku/Ab9` and `sku/ab9` can identify different products. Key derivation uses a namespace separator and a digest. The binding still supplies its source ID and audit evidence. Each lookup uses the authenticated graph scope.

## Candidate identification

`detect_duplicates` takes a string property, a spelling, a bounded candidate source and a limit. It normalizes names of up to 256 bytes using the alias rules. An application can narrow candidates with a label or an indexed scalar such as a supplier ID before comparing names. Matching names return separate records for review. Applications can also supply their IDs to `rank_entities` for exact vector comparison against a particular model version. Similarity and matching names alone have no write effects.

## Explicit consolidation

`merge_entity` records the reviewed source ID, canonical target ID, and evidence. Both endpoints must exist in the same graph. The planner rejects cycles, self-merges and chains. Current resolution returns the canonical record, and `resolve_evidence` returns the source ID, target ID, alias evidence when applicable, and merge evidence when applicable. The provenance lookup checks the validity of both identified records. Delegating identity resolution to a mutable URL, external model or remote catalog is unnecessary.

Original edges keep their original endpoint IDs. `get_node` and explicit-ID traversals address that exact identity. A workflow consolidating relationships across a reviewed duplicate pair can traverse the source and target IDs explicitly. This preserves the identity carried by a historical statement or prior event. Merge and alias operations appear in the transactional event stream. The identity audit retains their review evidence. `delete_alias` removes a binding and `unmerge_entity` reverses a source redirect. Removing references precedes node deletion. Existing retained events and backups have their own retention lifetimes. [Transactions](TRANSACTIONS.md) · [Security](SECURITY.md)

Current preference and product-context queries apply reviewed merges. A merged customer’s outgoing statements are considered together. Product candidates resolve to a single canonical product, whose properties determine price and availability. Relationship checks examine all its reviewed member records. An excluded feature or brand matches either spelling of the reviewed identity. Returned edges keep their original IDs and a current context can include merge evidence. Bounded historical plans using `recorded_at` keep exact recorded endpoints. They cannot apply a later identity decision retrospectively.

## Retained identity review evidence

The scoped `identity_audit` query accepts a subject node ID and a limit. It returns the newest retained changes first. A merge or unmerge is indexed for both source and canonical target. An alias bind or removal is indexed for its bound node. Each entry has a stable audit ID, the transaction recording time, operation, participating IDs, applicable alias namespace/identifier and the original binding evidence. Undo retains the review evidence supplied for the binding being removed. The field describes that binding's provenance. The system records the removing operation separately and accepts no independent reviewer identity or reason in the existing undo API.

```json
{"valid_at": 0, "operation": {"op": "identity_audit", "id": "brand-42", "limit": 16}}
```

Audits describe committed operations. Fact valid time does not filter them. Set `recorded_at` to limit results to changes known by a recording cutoff. Events in one logical transaction share a timestamp and retain their mutation order. The audit index is updated atomically with the binding and outbox. Replaying a committed idempotency key returns its original receipt. A rolled-back mutation adds no audit entry.

One evidence image is shared by the two subject indexes. Each subject retains at most 16 entries. Eviction by either participant removes that same entry from both indexes and marks the affected indexes as pruned. `history_truncated` reports prior eviction relevant to the cutoff. `has_more` means the supplied limit omitted additional retained entries. Hard deleting a subject removes its index, the shared evidence bodies and the corresponding entries from every affected peer. Identity bindings must be undone before deleting a referenced node. Reusing a deleted node ID starts a fresh audit history. Earlier retained backups and the stream's operation identifiers have independent retention.

Identity audit retention begins with writes on a build that implements it. Prior changes can no longer be reconstructed from operation-only stream entries. When a pre-existing active binding is removed on this build, its currently stored review evidence can be recorded at removal. Authorized readers of the collection can read active and retained review evidence. [Erasure and authorization](SECURITY.md)

The same fixture checks SQLite and native for atomic rollback, retry, event ordering within an undo batch, cutoff visibility, tenant isolation, paired-index eviction and erasure on hard deletion. [Identity audit regression suite](../benchmarks/phase9-graph/verification/identity-query-isolated.log)
