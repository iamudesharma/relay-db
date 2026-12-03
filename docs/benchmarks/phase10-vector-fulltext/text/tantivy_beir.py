"""Matched in-memory Tantivy baseline. Uses Python's SQLite unicode61 to reproduce positions."""
import csv
import json
from pathlib import Path
import sqlite3
import sys
from time import perf_counter_ns
import tantivy


def records(path):
    with path.open() as rows:
        yield from map(json.loads, rows)


def main():
    root = Path(sys.argv[1])
    with (root / "qrels/test.tsv").open() as data:
        judged = {r["query-id"] for r in csv.DictReader(data, delimiter="\t")}
    queries = {r["_id"]: r["text"] for r in records(root / "queries.jsonl") if r["_id"] in judged}
    assert len(queries) == len(judged)
    tokenizer = sqlite3.connect(":memory:")
    tokenizer.executescript("CREATE VIRTUAL TABLE sample USING fts5(t,tokenize='unicode61');"
                            "CREATE VIRTUAL TABLE tokens USING fts5vocab(sample, 'instance')")
    def terms(text):
        tokenizer.execute("DELETE FROM sample")
        tokenizer.execute("INSERT INTO sample(t) VALUES(?)", (text,))
        return [row[0] for row in tokenizer.execute("SELECT term FROM tokens ORDER BY offset")]

    start = perf_counter_ns()
    builder = tantivy.SchemaBuilder()
    builder.add_text_field("id", stored=True, tokenizer_name="raw")
    builder.add_text_field("body", tokenizer_name="preanalyzed", index_option="position")
    schema = builder.build()
    index = tantivy.Index(schema)
    index.register_tokenizer("preanalyzed", tantivy.TextAnalyzerBuilder(tantivy.Tokenizer.whitespace()).build())
    writer = index.writer(heap_size=50_000_000, num_threads=1)
    n = source = 0
    for row in records(root / "corpus.jsonl"):
        body = row["title"] + " " + row["text"]
        doc = tantivy.Document(id=row["_id"], body=" ".join(terms(body)))
        writer.add_document(doc)
        n += 1
        source += len(body.encode())
    writer.commit()
    writer.wait_merging_threads()
    index.reload()
    searcher = index.searcher()
    assert searcher.num_docs == n
    print(json.dumps(dict(stage="build", method="tantivy", docs=n, input_bytes=source,
                          elapsed_ns=perf_counter_ns()-start, writer_budget=50_000_000, version=tantivy.__version__,
                          sqlite=sqlite3.sqlite_version)))
    for qid, text in sorted(queries.items()):
        begin = perf_counter_ns()
        terms_ = sorted(set(terms(text)))
        query = tantivy.Query.boolean_query([(tantivy.Occur.Should, tantivy.Query.term_query(schema, "body", t))
                                             for t in terms_])
        hits = searcher.search(query, limit=10).hits
        ids = [searcher.doc(address).get_first("id") for _, address in hits]
        print(json.dumps(dict(stage="query", qid=qid, top=ids, elapsed_ns=perf_counter_ns()-begin)))


if __name__ == "__main__":
    main()
