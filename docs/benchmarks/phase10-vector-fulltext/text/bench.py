"""Evaluate a predeclared holdout with a fresh in-memory text index per process."""
import argparse
import csv
import datetime
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import subprocess
import sys


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def utc():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def summarize(rows, labels):
    times = sorted(row["elapsed_ns"] / 1e6 for row in rows)
    keys = [1, 5, 10]
    metrics = {name: 0.0 for name in ["mrr10", "ndcg10", "precision10", *[f"recall{k}" for k in keys]]}
    assert len(labels) == len(rows) == len({r["qid"] for r in rows})
    for row in rows:
        gold, hits = labels[row["qid"]], row["top"]
        assert len(hits) == len(set(hits)) <= 10
        rel = [gold.get(h, 0) for h in hits]
        for k in keys:
            metrics[f"recall{k}"] += sum(r > 0 for r in rel[:k]) / len(gold)
        metrics["precision10"] += sum(r > 0 for r in rel) / 10
        metrics["mrr10"] += next((1 / i for i,r in enumerate(rel, 1) if r > 0), 0)
        def dcg(seq):
            return sum((2**r - 1) / math.log2(i + 2) for i, r in enumerate(seq))
        metrics["ndcg10"] += dcg(rel) / dcg(sorted(gold.values(), reverse=True)[:10])
    return {**{k: v/len(rows) for k,v in metrics.items()}, "queries":len(rows),
            "p50_ms":times[math.ceil(len(rows)*.50)-1],"p95_ms":times[math.ceil(len(rows)*.95)-1],
            "p99_ms":times[math.ceil(len(rows)*.99)-1]}


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("corpus", type=Path)
    cli.add_argument("example", type=Path)
    cli.add_argument("tantivy_python", type=Path)
    cli.add_argument("output", type=Path)
    args = cli.parse_args()
    output=args.output
    output.mkdir(parents=True,exist_ok=False)
    qrels=args.corpus/"qrels/test.tsv"
    labels={}
    with qrels.open() as file:
        for r in csv.DictReader(file,delimiter="\t"):
            if int(r['score'])>0:
                labels.setdefault(r['query-id'],{})[r['corpus-id']]=int(r['score'])
    source = [Path("Cargo.lock"),Path("crates/relay-core/examples/phase10_fulltext.rs"),Path("crates/relay-core/src/retrieval_text.rs"),
              *sorted(Path("crates/relay-core/src/retrieval_text").glob("*.rs")),Path(__file__),Path(__file__).with_name("tantivy_beir.py")]
    manifest = {"utc":utc(),"git_head":subprocess.check_output(["git","rev-parse","HEAD"],text=True).strip(),
                "machine":platform.uname()._asdict(),"rustc":subprocess.check_output(["rustc","-Vv"],text=True),
                "binary":str(args.example),"binary_sha256":sha(args.example),
                "source_sha256":{str(p):sha(p) for p in source},"corpus_sha256":{p.name:sha(p) for p in [args.corpus/"corpus.jsonl",args.corpus/"queries.jsonl",qrels]},
                "order":["relay","fts5","fts5-rank","tantivy","tantivy","fts5-rank","fts5","relay"],"k":10}
    (output/"configuration.json").write_text(json.dumps(manifest,indent=2)+"\n")
    with (output/"summary.jsonl").open("x",buffering=1) as summary:
        for i, backend in enumerate(manifest["order"],1):
            argv = ([str(args.tantivy_python),str(Path(__file__).with_name("tantivy_beir.py")),str(args.corpus)] if backend=="tantivy"
                    else [str(args.example),backend,str(args.corpus)])
            raw=output/f"{i}-{backend}.jsonl"
            with raw.open("xb") as stdout, (output/f"{i}-{backend}.stderr").open("xb") as stderr:
                started=utc()
                proc=subprocess.Popen(argv,stdout=stdout,stderr=stderr)
                _,status,usage=os.wait4(proc.pid,0)
                proc.returncode=os.waitstatus_to_exitcode(status)
            rows=[json.loads(line) for line in raw.read_text().splitlines()]
            result={"method":backend,"trial":i,"argv":argv,"exit_code":proc.returncode,"started":started,"ended":utc(),
                    "rss_peak_bytes":usage.ru_maxrss*(1 if sys.platform=="darwin" else 1024),
                    "user_s":usage.ru_utime,"sys_s":usage.ru_stime,"raw_sha256":sha(raw)}
            if proc.returncode==0:
                result.update(summarize(rows[1:], labels))
                result["build"]=rows[0]
            print(json.dumps(result),file=summary)
            print(backend,i,proc.returncode,result.get("ndcg10"),flush=True)


if __name__=="__main__":
    main()
