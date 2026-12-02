"""Join raw exact and ANN result IDs and report latencies and held-out recall."""
import argparse
from collections import defaultdict
import json
import math
from pathlib import Path
import statistics


def rows(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def percentile(values, q):
    values = sorted(values)
    return values[math.ceil(len(values) * q)-1]


def group_name(case, number):
    if case.startswith("esci"):
        return "heldout"
    if number < 16:
        return "phase10_replay"
    return "development" if number < 32 else "heldout"


def main():
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("raw",type=Path)
    args=cli.parse_args()
    runs=[row for row in rows(args.raw/"outcomes.jsonl") if row["kind"]=="relay" and row["exit"]==0]
    for run in runs:
        case=run["name"]
        raw=rows(args.raw/f"{case}.jsonl")
        exact={(r["q"],r["basis_points"]):r for r in raw if r.get("kind")=="exact"}
        by=defaultdict(list)
        for engine,path in (("relay",args.raw/f"{case}.jsonl"),("faiss",args.raw/f"{case}-faiss.jsonl")):
            if not path.exists():
                continue
            for row in rows(path):
                if row.get("kind")!="ann":
                    continue
                key=engine,row["basis_points"],row["ef"],group_name(case,row["q"])
                by[key].append(row)
        for (engine,bp,ef,split), candidates in sorted(by.items()):
            gt=[exact[r["q"],bp] for r in candidates]
            contribution=[len(set(a["ids"]).intersection(b["ids"]))/max(1,len(b["ids"])) for a,b in zip(candidates,gt)]
            print(json.dumps({"case":case,"engine":engine,"split":split,"basis_points":bp,"ef":ef,
                  "queries":len(gt),"eligible":candidates[0]["eligible"],"recall10":statistics.mean(contribution),
                  "full_k_queries":sum(len(r["ids"])==10 for r in candidates),
                  "exact_p95_ms":percentile([r["ns"] for r in gt],.95)/1e6,
                  "ann_p95_ms":percentile([r["ns"] for r in candidates],.95)/1e6}))


if __name__=="__main__":
    main()
