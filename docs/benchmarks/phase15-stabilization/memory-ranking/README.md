# Memory ranking and context-size diagnostic

This diagnostic compares one fixed selection rule with Phase 15 indexed memory recall. The same authenticated recall response feeds both profiles. The prototype keeps a returned record when it has at least one lexical match, negative polarity, or membership in an emitted conflict. It preserves the order of retained records. The application applies this rule after receiving the complete API response. Phase 15 ranking and production defaults remain unchanged. [Driver](../../../../scripts/phase15/memory_ranking_probe.py) · [Executable and driver hashes](fingerprints.sha256)

Six development cases and twelve holdout cases use disjoint authored topics. Each query has a current valid-time scope, one exact subject and property predicate, a textual topic and a synthetic two-dimensional embedding. The judgments include paraphrase-only positives, lexical matches that fail to answer the query, separate negative constraints, and explicit-versus-inferred conflicts. A cross-subject record and an expired record with matching text test hard scope and time filtering. Each backend returned complete baseline responses for all eighteen cases. No parameters were chosen from holdout outcomes.

| Split and selection | Relevant / returned | Micro recall | Micro precision | Mean nDCG@4 | Serialized record bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Development, baseline | 8 / 15 | 1.000 | 0.533 | 1.000 | 9,494 |
| Development, lexical filter plus protections | 6 / 7 | 0.750 | 0.857 | 0.845 | 4,520 |
| Holdout, baseline | 19 / 34 | 1.000 | 0.559 | 0.933 | 21,446 |
| Holdout, lexical filter plus protections | 14 / 17 | 0.737 | 0.824 | 0.693 | 10,950 |

Both backends produced these scores. The holdout filter kept six of six curated negative records and every returned conflict member, with zero out-of-scope or expired results. Five relevant paraphrases were removed, and one paraphrase survived because it belonged to a contradiction. The 48.9% reduction measures re-encoded record arrays after client filtering. It implies no network or runtime speedup. Baseline loopback p95 was 2.37 ms SQLite and 2.30 ms native across the twelve shared-host holdout queries. The small authored sample isolates a failure mode of the lexical cutoff. Production-scale relevance and context selection remain open. [SQLite summary](sqlite/summary.json) · [Native summary](native/summary.json) · [SQLite raw](sqlite/requests.jsonl) · [Native raw](native/requests.jsonl)

## Reproduction

The cases and judgments are embedded in the driver. Run each backend serially and use a fresh output path. The fixture starts its own disposable database and authenticated loopback service.

```sh
for backend in sqlite native; do
  sdks/python/.venv/bin/python scripts/phase15/memory_ranking_probe.py \
    "target/phase15-memory-ranking-$backend" \
    --binary target/phase15-frozen/relaydb --backend "$backend"
done
```
