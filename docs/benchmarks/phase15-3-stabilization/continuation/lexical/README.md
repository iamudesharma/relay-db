# Phase 15.3 lexical capacity continuation

The original private HTTP fixture rebuilt 7,189 documents and refused 17,189 under the same 96 MiB ceiling on SQLite WAL/FULL and Native. The corpus combines 5,183 SciFact articles, 300 judged queries and authored service bulletins in six languages. The exact-identifier, phrase, tenant isolation, mutation and reopen controls use the same fixture. [Original HTTP runs and failed captures](../../lexical/README.md)

## Component profile

An ignored Rust test runs the production catalog constructor and loader over the exact document bodies and ordered IDs from the existing fixture. The in-memory source omits backend I/O, transport and admission. Compare charged capacities across these profiles. Profile time and retained bytes cannot substitute for end-to-end latency or process RSS. [Profile test](../../../../../crates/relay-core/src/retrieval/catalog/lexical_capacity_tests.rs)

| Profile | Configured documents | Indexed documents | Metadata bytes | Positional and identifier bytes | Vector bytes | Total retained bytes | Result |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Original | 7,189 | 7,189 | 15,144,402 | 67,063,407 | 12,167,528 | 94,375,337 | Ready |
| Original | 17,189 | 4,846 | 10,073,717 | 60,718,518 | 28,796,072 | 99,588,307 | Overloaded |
| Deferred graph and compact scalar metadata | 7,189 | 7,189 | 8,123,392 | 67,063,407 | 0 | 75,186,799 | Ready |
| Deferred graph and compact scalar metadata | 17,189 | 16,672 | 20,704,148 | 79,050,585 | 0 | 99,754,733 | Overloaded |
| Candidate with shared lexical document keys | 7,189 | 7,189 | 8,123,392 | 66,451,789 | 0 | 74,575,181 | Ready |
| Candidate with shared lexical document keys | 17,189 | 17,189 | 21,401,434 | 77,981,357 | 0 | 99,382,791 | Ready |

The initial 7,189-document profile reproduces the original HTTP retained charge exactly. In the failed larger control, an empty HNSW allocation occupies 28,796,072 bytes. The first candidate reduces this charge to zero for a document catalog without a searchable embedding and stores only the same filterable scalar fields in exact-sized slices. That candidate still exhausts headroom at 16,672 rows. Sharing the existing interned identifier across the two lexical document maps saves 1,575,618 charged bytes at the full larger size. The final larger profile leaves 448,265 bytes below the internal nonvector limit, which also accounts for fixed catalog allowances. The 7,189-document retained charge drops by 21.0%. [Original component profile](profile-baseline.log) · [Failed intermediate profile](profile-deferred-graph-metadata.log) · [Candidate component profile](profile-current.log)

| Candidate 17,189-document text component | Bytes |
| --- | ---: |
| Posting-list capacity | 37,611,268 |
| Reverse references | 14,548,994 |
| Repeated token positions | 7,956,550 |
| Term dictionary | 7,879,055 |
| Document map entries | 5,500,480 |
| Exact identifiers and their postings | 4,485,010 |
| Peak single-document analysis allowance, temporary | 1,037,832 |

The load continues to check the existing analysis and buffer-growth allowances. A first searchable embedding triggers the full existing graph allocation only if the collection budget can cover it. An oversized transition invalidates the resident generation and uses the existing bounded fallback. Tests exercise deferred first-vector visibility, transition refusal and exact fallback, typed scalar and range eligibility, explicit null, Unicode phrase matching, and replacement and deletion with an identifier that is also another document's ID. [Catalog implementation](../../../../../crates/relay-core/src/retrieval/catalog.rs) · [Lexical implementation](../../../../../crates/relay-core/src/retrieval_text.rs)

The final targeted run passed 12 lexical and tokenizer tests and seven authenticated tenant API integration tests. The tenant tests exercised both backends. The tokenizer controls compared every Unicode scalar with the SQLite oracle and checked exact ordinals inside compound token sequences. [Text and tokenizer test output](retrieval-text.log) · [Tenant API test output](integration-current.log)

## Authenticated loopback replay

Both final binaries qualified this exact fixture at 7,189 and 17,189 documents. All four arms rebuilt and verified the catalog, completed all 300 judged queries per arm, then rebuilt after restart. Run order was Native then SQLite at 7,189 documents, and SQLite then Native at 17,189. The ten host samples showed zero compiler processes and zero new swap-outs, with 791 swap-ins and a maximum one-minute load of 4.86 on ten logical CPUs. These are single-arm observations on the shared developer host. [Commands and host samples](series.jsonl) · [Source hashes](../source/source.json) · [Binary hashes](../candidate.sha256)

| Documents | Backend | Build / reopen rebuild (ms) | Retained index bytes | Build RSS / footprint (MiB) | Judged p50 / p95 / p99 (ms) | Recall@10 |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 7,189 | Native | 786 / 701 | 74,575,181 | 80.78 / 74.02 | 3.48 / 5.62 / 6.41 | 0.781 |
| 7,189 | SQLite WAL/FULL | 794 / 766 | 74,575,181 | 68.20 / 61.55 | 3.05 / 5.64 / 6.52 | 0.781 |
| 17,189 | SQLite WAL/FULL | 1,209 / 882 | 99,382,791 | 79.89 / 76.81 | 2.93 / 5.81 / 7.38 | 0.763 |
| 17,189 | Native | 807 / 799 | 99,382,791 | 102.09 / 87.95 | 3.41 / 5.57 / 6.42 | 0.763 |

All 300 ordered top-ten lists agree between backends at each size. Both 7,189-document runs also preserve all 300 archived rankings exactly. Increasing the corpus to 17,189 documents changes BM25 collection statistics and retrieval relevance. The older implementation produced no judged results at that size. Query latencies above use nearest-rank percentiles across the 300 successful judged requests per arm. RSS and footprint are process samples immediately after rebuilding. The 96 MiB ceiling applies to the per-collection index reservation. [Computed metrics and ordering comparisons](summary.json)

All six phrases and six exact identifiers returned the expected records in each arm. The second tenant saw no private matches. Overlapping update and delete reads returned an allowed snapshot. After acknowledgement and again after restart, the deleted identifier remained absent and retained identifiers remained searchable. The 12,006-document posting returned results in 3.39 ms Native and 4.42 ms SQLite. Raw captures include process I/O and file footprint at ingest, build and reopen. [Native 7,189](native-2000.jsonl) · [SQLite 7,189](sqlite-2000.jsonl) · [Native 17,189](native-12000.jsonl) · [SQLite 17,189](sqlite-12000.jsonl)

Use the frozen release paths after checking their hashes. Choose a new output directory for each replay. The series ledger preserves the exact argument arrays, values and per-case exit codes.

```sh
shasum -a 256 -c docs/benchmarks/phase15-3-stabilization/continuation/candidate.sha256
mkdir -p target/phase15-3-lexical-replay
for fixture in native-2000 sqlite-2000 sqlite-12000 native-12000
do
  backend=${fixture%-*}
  additional=${fixture#*-}
  case "$backend" in
    native) target=phase15-3-cont-native ;;
    sqlite) target=phase15-3-cont-dual ;;
  esac
  sdks/python/.venv/bin/python scripts/phase15_3/lexical_scale.py \
    "target/phase15-3-lexical-replay/$fixture.jsonl" \
    --binary "target/$target/release/relaydb" --backend "$backend" \
    --scifact target/phase10-text/datasets/scifact --additional "$additional"
done
```

## Reproduce the component profile

Run these commands from the repository root after obtaining the SciFact corpus with the hashes in the original HTTP fixtures.

```sh
mkdir -p target/phase15-3-lexical-profile
sdks/python/.venv/bin/python - <<'PY'
import json
from pathlib import Path
import sys

sys.path.insert(0, 'scripts/phase15_3')
from lexical_scale import corpus

dataset = Path('target/phase10-text/datasets/scifact')
profile = Path('target/phase15-3-lexical-profile')
for count in (2000, 12000):
    with (profile / f'records-{count}.jsonl').open('w') as output:
        for row in corpus(dataset, count):
            print(json.dumps(row, ensure_ascii=False), file=output)
PY
RELAYDB_LEXICAL_PROFILE_CORPUS="$PWD/target/phase15-3-lexical-profile" \
  cargo test --locked --offline --jobs 2 -p relay-core \
  --features native-multimodel,native-shared-wal --lib \
  lexical_capacity_profile -- --ignored --nocapture
cargo test --locked --offline --jobs 2 -p relay-core \
  --features native-multimodel,native-shared-wal --lib retrieval_text -- --test-threads=1
cargo test --locked --offline --jobs 2 -p relay-core \
  --features native-multimodel,native-shared-wal --test phase10_search -- --test-threads=1
```
