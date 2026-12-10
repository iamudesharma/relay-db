# Iteration 13 runtime simplification

## Source-count scope

The inventory uses the same command and path categories for both snapshots. It counts tracked and visible non-ignored Rust files in the working checkout, including physical blank and comment lines. Shared files can contain conditional runtime branches and inline tests. Optional features, backend-specific code, generated tables, compatibility, test targets, examples and historical research have separate path categories. Compressed historical source archives are outside the Rust-source totals. The initial snapshot is the working state before the deadline and cursor work, so it includes pre-existing uncommitted Iteration 12 changes.

```sh
PYTHONDONTWRITEBYTECODE=1 python3 scripts/phase16/iteration12_audit.py --inventory
```

| Physical Rust source | Before | After |
| --- | ---: | ---: |
| Workspace crate `src` | 86,741 | 88,531 |
| Shared runtime category | 41,812 | 42,313 |
| Optional runtime category | 15,914 | 17,100 |
| Backend-specific runtime category | 21,535 | 21,638 |
| Migration and compatibility | 1,448 | 1,448 |
| Generated tables | 1,647 | 1,647 |
| Test-source category | 33,597 | 34,290 |
| Examples and benchmarks | 6,758 | 6,808 |
| Historical research | 12,877 | 12,877 |
| Integration and support, including standalone checker source | 0 | 352 |
| Total Rust source | 135,588 | 138,473 |

These checkout snapshots include the other Iteration 13 implementations. The workspace `src` total overlaps categories where those files carry inline tests or conditional code. [Before](before.json) · [After](after.json) · [Owned source fingerprints before](tracks-def-before.txt) · [Owned source fingerprints after](tracks-def-after.txt)

## Shared event replay policy

SQLite's watermark and read-ring paths and the Native shard's replay path shared rules for stream identity, replay cursor bounds and four-field event filtering. Both replay adapters now pass their bounds and stream identity to one shared validator. Stream-ID production uses one digest as well. SQLite supplies its optional partition generation as bytes. Native validates the persisted purge fence's fixed size before passing it to the shared digest. An identity with no fence uses the original byte layout in each backend. SQLite handles its signed interval. Native resolves the signed wire sequence through the nonnegative unsigned boundary. The SQLite ring and Native replay share the matcher. SQLite's fallback SQL uses bound predicates.

| Policy | Previous implementations | Current callers |
| --- | ---: | --- |
| Stream digest and fence composition | 2 | SQLite position plus Native event position and Native transaction preparation |
| Replay position and stream identity checks | 2 | SQLite replay and Native replay |
| In-memory field selection | 2 | SQLite change ring and Native event scan |

The affected caller and helper spans total 351 lines before and 354 after under the same counting rule. This moves six semantic policy copies into three shared implementations. The production deadline gate split for mechanical verification is a separate change. It adds a typed atomic adapter so the actual gate can be scheduled independently. The production deadline span totals 100 lines before and 149 after, excluding the new nested deadline feature and test code.

The integration fixture exercises changing tenant-specific histories, three page limits, seven identity mutations and invalid boundary positions. It checks all 16 conjunctions of collection, record, conversation and topic filters, once with the SQLite ring available and again after reopening to use durable history. Native exercises both sessions through its scoped snapshot replay. The SQLite v3 upgrade fixture checks that earlier unlabeled events and cursors remain readable.
