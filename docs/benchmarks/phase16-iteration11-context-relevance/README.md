# Evidence-balanced intelligent context

The optional `ranking: "evidence_balanced"` ranks verified fact groups before
the existing output cap. It blends compatible cosine similarity, relative
lexical score, a graph link to the exact retrieved revision and verified memory
provenance. Both arms use adaptive discovery on the same authenticated memory
and graph views. Case ordering alternates the comparison arms. The default
uses lexical-first ranking. [Request contract](../../memory/CONTEXT_ASSEMBLY.md#evidence-balanced-ranking)

## Independent conversational evaluation

The four authored development cases and 16 distinct holdout cases use four
relevant records each and deterministic four-dimensional authored vectors.
Five holdouts ask for historical revisions. The fixture includes paraphrases,
independent conflicting evidence, competing entities, exact same-source
duplicates, expired and forgotten records, and misleading lexical, semantic
and graph signals. The corpus and vectors are synthetic and supplied in the
driver. The development gate improved Recall@3 from 0.0625 to 0.6250. The
untouched holdouts then ran serially on Native and SQLite using that same frozen
debug executable. [Driver and labels](../../../scripts/phase16/intelligent_context_relevance.py) ·
[Development capture](sqlite-development/summary.json) · [Binary and input hashes](development-inputs.sha256)

| Metric on each backend | Default | Evidence-balanced |
| --- | ---: | ---: |
| Recall@3 | 0.0781 | 0.6563 |
| Precision@3 | 0.1042 | 0.8750 |
| MRR@3 | 0.1042 | 0.8125 |
| nDCG@3 | 0.0733 | 0.8240 |
| Recall@10 | 1.0000 | 1.0000 |
| Precision@10 | 0.4000 | 0.4000 |
| MRR@10 | 0.2646 | 0.8125 |
| nDCG@10 | 0.5792 | 0.9029 |
| Historical Recall@3 | 0.0500 | 0.6500 |
| Labeled graph evidence coverage at ten | 1.0000 | 1.0000 |
| Stale, unsupported provenance or forbidden records | 0 | 0 |

Each authorized trace contained 12 candidates, including all four labeled
current or historical facts. Both ranks returned ten candidates and reported
the response cutoff. At three, the default displaced 59 of 64 labeled facts
below the cutoff on each backend. The alternative displaced 22. Each arm
returned the 16 expected conflict groups. Same-source duplicates were
suppressed while corroboration with independent sources remained eligible.
Graph-only credentials were forbidden and isolated tenants returned no
records. The candidate traces retain scores and placements for analysis.
[SQLite holdout](sqlite-holdout/observations.jsonl) · [Native holdout](native-holdout/observations.jsonl)

| Backend | Rank | HTTP median / max (ms) | Response median / max (bytes) | Logical reads median / max |
| --- | --- | ---: | ---: | ---: |
| SQLite WAL/FULL | Default | 10.07 / 22.10 | 9477 / 9708 | 13 / 14 |
| SQLite WAL/FULL | Evidence-balanced | 9.93 / 17.03 | 9516 / 9728 | 13 / 14 |
| Native global WAL | Default | 8.65 / 11.46 | 9488 / 9698 | 13 / 14 |
| Native global WAL | Evidence-balanced | 8.81 / 10.78 | 9518 / 9739 | 13 / 14 |

These are single-host debug observations with uncontrolled OS caches and
authored vectors. Production-corpus quality, concurrent latency, and a
corpus-scale embedding evaluation remain open. Both subprocesses exited 0.
[SQLite summary](sqlite-holdout/summary.json) · [Native summary](native-holdout/summary.json) ·
[Outer statuses](outer-status.txt)

## Verification and reproduction

All seven targeted graph-memory tests passed. They exercise exact revision
and alias handling, conflict ordering, authorization, evidence resync and
the new pre-cutoff ranking path. [Tests](graph-memory-tests.log)

```sh
CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
  cargo test --locked --offline --jobs 1 -p relay-core \
  --features native-multimodel,native-shared-wal --lib graph_memory::tests -- \
  --test-threads=1
CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 \
  cargo build --locked --offline --jobs 1 -p relay-cli --features graph,native-shared-wal
```

Copy the debug CLI to a new frozen path and record its hash before timing.
Use a fresh, existing output parent and run the arms serially.

```sh
bin=target/phase16-iteration11-context-executables/relaydb-context-dev-v1
driver=scripts/phase16/intelligent_context_relevance.py
python=sdks/python/.venv/bin/python
out=/path/to/new-output
"$python" -B "$driver" "$out/sqlite-development" --split development --backend sqlite --binary "$bin"
for backend in native sqlite; do
  "$python" -B "$driver" "$out/$backend-holdout" --split holdout --backend "$backend" --binary "$bin"
done
```
