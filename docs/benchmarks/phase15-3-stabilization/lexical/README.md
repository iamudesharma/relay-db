# Authenticated lexical capacity control

The two serial cases used the same frozen releases, 5,183 SciFact articles and 300 judged queries. The driver added service bulletins in English, Spanish, French, German, Russian and Greek and one exact-phrase and identifier control per language. A repeated token exercises a large posting list. The inspection used the existing 96 MiB collection ceiling. [Phase methodology](../../../PHASE15_3_FEATURE_STABILIZATION.md) · [Driver and commands](../README.md#serial-local-workloads) · [Process ledger](../local-processes.log)

| Outcome | Native | SQLite WAL/FULL |
| --- | ---: | ---: |
| Ingest, 17,189 records | 9.52 s | 9.58 s |
| Rebuild, 17,189 records | `OVERLOADED` | `OVERLOADED` |
| Ingest, 7,189 records | 4.07 s | 4.13 s |
| Rebuild, 7,189 records | 779 ms | 788 ms |
| Charged bytes after 7,189-record build | 94,375,337 | 94,375,337 |
| Observed process RSS at build (MiB) | 88.64 | 76.31 |
| Judged Recall@10 | 0.781 | 0.781 |
| Authenticated judge query p50 / p95 / p99 | 3.10 / 5.79 / 6.59 ms | 4.09 / 5.92 / 6.48 ms |
| Query for 2,006-document posting list | 4.68 ms | 2.74 ms |
| Rebuild after restart following deletion | 708 ms | 762 ms |

Both engines returned the same ordered top ten for all 300 judged queries at 7,189 records. Six exact phrases and six punctuation-bearing identifiers ranked their known target first. A second tenant returned no matching private identifiers. Overlapping update and delete reads returned one complete admissible state. Reads after acknowledgement and after restart excluded the deleted identifier and found the retained identifier. [Native successful raw capture](native-2000.jsonl) · [SQLite successful raw capture](sqlite-2000.jsonl)

At 17,189 records, both engines accepted ingestion and then refused construction. The wire error does not identify the specific exhausted allocation. The current resident catalog reserves HNSW capacity per configured record even when this fixture stores zero vectors. Posting, reverse-reference and temporary analyzer charges also count toward the collection budget. At 7,189 records the charged total is 6,287,959 bytes below the ceiling. Report that charge independently of the stage RSS samples. The larger result did not reach the judge queries. [Native larger raw capture](native.jsonl) · [SQLite larger raw capture](sqlite.jsonl) · [Native refusal](native.stderr.log) · [SQLite refusal](sqlite.stderr.log) · [Catalog memory budgeting](../../../../crates/relay-core/src/retrieval/catalog.rs)

The archive's original 5,183-article ordering parity and compact-memory reduction remain documented separately. These multilingual additions and the authenticated path change the comparison. The measured 17,189-record refusal leaves larger resident qualification open and supplies a bounded screen for future lexical scaling. [Archived evidence and segment trade-offs](../../../fulltext/SCALABILITY.md)
