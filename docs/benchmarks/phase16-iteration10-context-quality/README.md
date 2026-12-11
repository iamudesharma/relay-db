# Conversational context relevance

Eight independently authored conversation cases use the existing finalized
turn and persistent-memory APIs. Each subject includes a corrected preference,
an independently supplied corroborating record and a relevant negative fact.
The fixture also includes forgotten, expired and out-of-scope records, and two
eligible same-subject distractors that repeat the query wording. It uses
authored eight-dimensional embeddings. The comparison measures the authenticated
database context response. Audio and inference have separate voice evidence.

Fixed and adaptive selection receive the same graph, lexical, semantic and
structured inputs and token budget. Gold relevance requires the exact
authoritative revision and provenance. The driver validates returned graph
references and checks a graph-only credential and a separate tenant. It also
screens a fixed offline weighting of returned records using lexical score,
semantic similarity, source verification and correction or negative status.
That reorder retains the candidate set and leaves server ranking and conflict
records untouched.

## Matched local results

All 32 authenticated requests completed. Each backend and execution mode
returned five eligible records per case and recovered all 24 labeled records
and graph evidence links. Each recovered the eight expected conflicts. The
retired revisions, forgotten memories and out-of-scope records stayed excluded
in the observed responses. Both graph-only credentials were refused and both
isolated tenants received empty contexts. All contexts were complete.

| Backend | Fixed p50 / max (ms) | Adaptive p50 / max (ms) | Fixed / adaptive logical reads | Fixed / adaptive largest payload (bytes) |
| --- | ---: | ---: | ---: | ---: |
| SQLite WAL/FULL | 3.023 / 7.153 | 2.455 / 5.947 | 22 / 10 | 5,605 / 5,612 |
| Native global WAL | 1.790 / 3.480 | 1.657 / 1.704 | 22 / 10 | 5,617 / 5,623 |

Each cell covers eight queries per execution mode on retained Iteration 9
executables. The p50 uses the nearest-rank order statistic. Each mode used at
most 1,543 estimated context tokens. Both execution modes ranked the two
literal distractors above relevant records in every case, giving Recall@3
0.333 and nDCG@3 0.235. The weighted post-retrieval experiment moved one
relevant record earlier and reached nDCG@3 0.469, with the same Recall@3. The
result isolates a ranking problem on the authored fixture. It leaves ranking
promotion and larger independent application relevance qualification open.
[SQLite requests](sqlite/observations.jsonl) · [Native requests](native/observations.jsonl)
· [Input fingerprints](inputs.sha256) · [Exit status](outer-status.txt)

## Reproduce

Run against retained, fingerprinted Iteration 9 executables. The driver makes
its own disposable authenticated loopback servers and fails on any nonzero
server exit. Choose a new output path for each backend and run serially after
compilation and other timed work have stopped.

```sh
bin=target/phase16-iteration9-passage-executables
for backend in sqlite native; do
  sdks/python/.venv/bin/python -B scripts/phase16/conversation_context_quality.py \
    "<output-directory>/$backend" --backend "$backend" --binary "$bin/relaydb-$backend"
done
```

[Relevance driver](../../../scripts/phase16/conversation_context_quality.py)
· [Earlier adaptive context evidence](../phase16-parallel-iteration5/README.md)
