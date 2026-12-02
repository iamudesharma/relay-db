"""Reproduce the matched SciFact memory and BM25 timing comparison."""
import argparse
import csv
import datetime as dt
import hashlib
import json
import os
import platform
from pathlib import Path
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).parents[2] / "docs/benchmarks/phase10-vector-fulltext/text"))
from bench import summarize


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("tantivy_python", type=Path)
    parser.add_argument("dataset", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--candidate-budget", type=int, default=72)
    args = parser.parse_args()
    args.output.mkdir(parents=True)
    qrels = args.dataset / "qrels/test.tsv"
    labels = {}
    with qrels.open() as file:
        for row in csv.DictReader(file, delimiter="\t"):
            if int(row["score"]) > 0:
                labels.setdefault(row["query-id"], {})[row["corpus-id"]] = int(row["score"])
    source = Path("crates/relay-core/src")
    dependencies = [Path("Cargo.lock"), Path(__file__), Path("crates/relay-core/examples/phase10_fulltext.rs"),
                    source/"retrieval_text.rs", *sorted((source/"retrieval_text").glob("*.rs"))]
    (args.output/"manifest.json").write_text(json.dumps({
        "host": platform.platform(), "compiler": subprocess.check_output(["rustc", "-Vv"], text=True),
        "candidate":str(args.candidate), "binary_sha256":digest(args.candidate),
        "phase10_control_sha256":digest(args.baseline),
        "inputs": {str(path):digest(path) for path in (args.dataset/"corpus.jsonl", args.dataset/"queries.jsonl", qrels)},
        "source_sha256":{str(f):digest(f) for f in dependencies},
    }, indent=2)+"\n")
    tantivy = Path(__file__).parents[2]/"docs/benchmarks/phase10-vector-fulltext/text/tantivy_beir.py"
    control = (args.baseline, "relay", args.dataset)
    compact = (args.candidate, "relay", args.dataset)
    fts5 = (args.candidate, "fts5-rank", args.dataset)
    tan = (args.tantivy_python, tantivy, args.dataset)
    first = [("phase10", control, 512), ("compact", compact, args.candidate_budget), ("fts5", fts5, 48), ("tantivy", tan, 48)]
    reconciled = []
    with (args.output/"summary.jsonl").open("x", buffering=1) as summary:
        for i, (name, cmd, budget) in enumerate(first + list(reversed(first)), start=1):
            env = {**os.environ, "RELAYDB_TEXT_BUDGET_MIB":str(budget)}
            argv = list(map(str,cmd))
            name_id = f"{i}-{name}"
            raw = args.output/f"{name_id}.jsonl"
            started = dt.datetime.now(dt.timezone.utc).isoformat()
            with raw.open("xb") as out, (args.output/f"{name_id}.stderr").open("xb") as err:
                proc = subprocess.Popen(argv, env=env, stdout=out, stderr=err)
                _, status, usage = os.wait4(proc.pid, 0)
            proc.returncode = os.waitstatus_to_exitcode(status)
            result={"name":name,"argv":argv,"budget_mib":budget,"started":started,
                    "ended":dt.datetime.now(dt.timezone.utc).isoformat(),"exit":proc.returncode,
                    "rss_peak_bytes":usage.ru_maxrss*(1 if sys.platform=="darwin" else 1024),
                    "source":raw.name,"sha256":digest(raw)}
            if proc.returncode==0:
                build, *rows = map(json.loads, raw.read_text().splitlines())
                result.update(summarize(rows, labels), build=build)
                if name in {"compact","phase10"}:
                    reconciled.append({row["qid"]:row["top"] for row in rows})
            print(json.dumps(result), file=summary)
            print(name, i, proc.returncode, result.get("p95_ms"), flush=True)
    if len(reconciled)==4:
        assert all(rows==reconciled[0] for rows in reconciled), "BM25 order changed"
        (args.output/"parity.json").write_text(json.dumps({"identical_top_ten":len(labels),"trials":4})+"\n")


if __name__=="__main__":
    main()
