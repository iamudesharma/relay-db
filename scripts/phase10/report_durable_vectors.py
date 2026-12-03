"""Reconcile durable collection samples against the isolated exact ground truth."""
import argparse
import json
import math
import re
import statistics
from pathlib import Path

def rows(p):return [json.loads(l) for l in p.read_text().splitlines()]
def pct(samples,p):return sorted(samples)[math.ceil(len(samples)*p)-1]

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("capture",type=Path);p.add_argument("reference",type=Path)
    a=p.parse_args()
    truth={(r["query"],r["filter"]):r["ids"][:10] for r in rows(a.reference) if r["event"]=="exact"}
    for result in rows(a.capture/"outcomes.jsonl"):
        name=result["backend"];rr=rows(a.capture/(name+".jsonl"));log=(a.capture/(name+".log")).read_text()
        rec={"backend":name,"exit_code":result["exit_code"]}
        if result["exit_code"]!=0:
            rec["last_event"]=rr[-1] if rr else None
            print(json.dumps(rec));continue
        ingest=next(x for x in rr if x["event"]=="ingest")
        rec.update(rows=ingest["rows"],ingest_rows_s=ingest["rows"]*1e9/ingest["ns"],
            commit_p95_ms=pct(ingest["commit_ns"],.95)/1e6,events=ingest["event_delta"],
            max_rss=int(re.search(r"(\d+)\s+maximum resident set size",log)[1]))
        rec["index"]={x["phase"]:dict(ms=x["ns"]/1e6,ready=x["state"]["ready"],rows=x["state"]["records"],
           bytes=x["state"]["retained_bytes"]) for x in rr if x["event"]=="index"}
        rec["queries"]=[]
        for mode in ["exact","hnsw"]:
            for filtered in [False,True]:
                trials=[x for x in rr if x["event"]=="query" and x["case"]==mode and x["filter"]==filtered]
                assert len(trials)==32
                bad=sum(n%100!=7 for x in trials for n in x["ids"]) if filtered else 0
                assert not bad
                quality=statistics.mean(len(set(x["ids"])&set(truth[(x["query"],filtered)]))/10 for x in trials)
                if mode=="exact" and quality!=1:raise ValueError((name,mode,filtered,"exact mismatch",quality))
                rec["queries"].append(dict(mode=mode,filtered=filtered,queries=len(trials),
                   p50_ms=statistics.median(x["ns"] for x in trials)/1e6,p95_ms=pct([x["ns"] for x in trials],.95)/1e6,
                   recall_at_10=quality,violations=bad,plans=sorted({x["plan"] for x in trials})))
        rec["streamed"]=[x for x in rr if x.get("case","").startswith("stream_")]
        storage=[x for x in rr if x["event"]=="storage"]
        before=storage[0];after=storage[1]
        if name=="native":
            rec["ingest_data_wal_bytes"]=sum(after["native"][k]-before["native"][k] for k in ["data_write_bytes","wal_append_bytes"])
        else:
            rec["ingest_vfs_bytes_all_classes"]=sum(after["sqlite_vfs"]["successful_xwrite_bytes_by_class"])-sum(before["sqlite_vfs"]["successful_xwrite_bytes_by_class"])
        rec["vector_input_bytes"]=ingest["vector_input_bytes"]
        rec["final_bytes_before_close"]=storage[-1]["file_bytes"]
        rec["freshness"]=next(x for x in rr if x["event"]=="verified")
        print(json.dumps(rec))
if __name__=="__main__":main()
