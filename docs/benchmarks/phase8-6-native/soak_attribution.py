"""Summarize saved quarter-window occupancy/backlog and compare 64-slot host context."""
from pathlib import Path
from statistics import median
import json

def cases(p):
    with p.open() as f:
        next(f)
        for line in f:
            row=json.loads(line)
            if row["type"]=="mixed":
                yield row

def main():
    here=Path(__file__).resolve().parent
    old=here.with_name("phase8-5-native")
    for p in [old/"read-queue-candidate-1200s.jsonl",old/"read-queue-candidate-repeats-1200s.jsonl",here/"soak-64-7200s.jsonl"]:
        for row in cases(p):
            v=row["result"]
            loads=[s["host_load_1_5_15"][0] for s in row["process_samples"] if "host_load_1_5_15" in s]
            print(json.dumps({"capture":p.name,"trial":row["trial"],"duration_s":v["seconds"],
                              "load1_sample_count":len(loads),"load1_median":median(loads) if loads else None,
                              "load1_max":max(loads,default=None),"queue_refused":{l:v[l]["queue_refused"] for l in ("read","write")},
                              "generator_p99_ms":{l:v[l]["generator_lag"]["p99_us"]/1000 for l in ("read","write")}}))
    c=json.loads((here/"soak-capacity.jsonl").read_text())
    m=json.loads((here/"soak-memory.jsonl").read_text())
    origin=m["approximate_process_quarter_alignment_offset_ms"]
    row,=cases(here/"soak-64-7200s.jsonl")
    for q in range(4):
        low=q*1_800_000
        high=low+1_800_000
        windows=[s for s in c["samples"] if low <= s["start_ms"] < high]
        proc=[s for s in row["process_samples"] if low <= s["elapsed_ms"]-origin < high]
        fields=("coordinator_busy_occupancy","physical_sync_ms_per_barrier","pressure_writeback_ms","shard_transaction_stage_ms",
                "read_outstanding_peak","write_outstanding_peak","transactions_per_barrier","write_completions_per_second")
        print(json.dumps({"quarter":q+1,"windows":len(windows),"load1_median":median(s["host_load_1_5_15"][0] for s in proc),
                          "median":{k:median(s[k] for s in windows if s.get(k) is not None) for k in fields},
                          "windows_with_128_or_more_outstanding_writes":sum(s["write_outstanding_peak"]>=128 for s in windows)}))

if __name__=="__main__":
    main()
