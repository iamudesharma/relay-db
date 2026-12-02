"""Reconcile scored vector results from raw per-query IDs and time samples."""
import argparse
import json
import math
import re
import statistics
from pathlib import Path

def records(path):
    return [json.loads(line) for line in path.read_text().splitlines()]

def p95(values):
    return sorted(values)[math.ceil(.95*len(values))-1]

def assess(exact,rows):
    output=[]
    for filt in [False,True]:
        for ef in sorted({r["ef"] for r in rows}):
            matches=[r for r in rows if r["filter"]==filt and r["ef"]==ef]
            if not matches:continue
            by_k={}
            for k in [1,5,10,100]:
                if k>matches[0]["k"]:continue
                scores=[];precisions=[];mrr=[];dcg=[]
                for r in matches:
                    ids=r["ids"][:k]
                    target=exact[(r["query"],filt)][:k]
                    rel=set(target)
                    scores.append(len(set(ids)&rel)/len(rel))
                    precisions.append(len(set(ids)&rel)/k)
                    mrr.append(next((1/(i+1) for i,v in enumerate(ids) if v in rel),0))
                    ideal=sum(1/math.log2(i+2) for i in range(len(rel)))
                    dcg.append(sum(1/math.log2(i+2) for i,v in enumerate(ids) if v in rel)/ideal)
                by_k[k]=dict(recall=statistics.mean(scores),precision=statistics.mean(precisions),mrr=statistics.mean(mrr),ndcg=statistics.mean(dcg))
            bad=sum(i%100!=7 for r in matches for i in r["ids"]) if filt else 0
            output.append(dict(filter=filt,ef=ef,k=matches[0]["k"],queries=len(matches),
                hard_violations=bad,short=sum(len(r["ids"])<r["k"] for r in matches),
                p50_ms=statistics.median(r["ns"] for r in matches)/1e6,p95_ms=p95([r["ns"] for r in matches])/1e6,quality=by_k))
    return output

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("directory",type=Path)
    a=p.parse_args();d=a.directory;out=[]
    for case in records(d/"matrix/outcomes.jsonl"):
        name=case["case"];rr=records(d/"matrix"/(name+".jsonl"))
        exact={(r["query"],r["filter"]):r["ids"] for r in rr if r["event"]=="exact"}
        row=dict(case=name,status=case["exit_code"],**rr[0])
        if not exact:row.update(admitted=False);out.append(row);continue
        timelog=(d/"matrix"/(name+".stderr")).read_text()
        row.update(admitted=True,ranking=assess(exact,[r for r in rr if r["event"]=="ann"]),
           exact_all_p95_ms=p95([r["ns"] for r in rr if r["event"]=="exact" and not r["filter"]])/1e6,
           exact_selective_p95_ms=p95([r["ns"] for r in rr if r["event"]=="exact" and r["filter"]])/1e6,
           rss_max=int(re.search(r"(\d+)\s+maximum resident set size",timelog)[1]))
        for key in ["built","snapshot","mutations"]:
            row[key]=next(r for r in rr if r["event"]==key)
        out.append(row)
    ref=records(d/"matrix/esci-10000-384.jsonl")
    truth={(r["query"],r["filter"]):r["ids"] for r in ref if r["event"]=="exact"}
    for name in ["pgvector","qdrant-final","faiss"]:
        path=d/f"external-{name}.jsonl"
        if not path.exists():continue
        rows=records(path)
        results=[r for r in rows if r["event"]=="ann"]
        assert len(results)==256,name
        out.append(dict(case="external-"+name,ranking=assess(truth,results),
          config=[r for r in rows if r["event"] in ["config","engine","built","footprint"]]))
    for r in out:print(json.dumps(r))

if __name__=="__main__":main()
