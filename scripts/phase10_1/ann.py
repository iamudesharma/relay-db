"""Compare compact search planning and the uniform-vector recall failure."""
import argparse
from collections import deque
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import platform
import struct
import subprocess
import sys
from time import perf_counter_ns

# Benchmark dependencies only. The runtime never imports these packages.
import numpy as np


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def uniform(path, first, count, dim):
    with path.open("wb") as out:
        for offset in range(0, count, 1024):
            stop = min(offset + 1024, count)
            state = (np.arange(first + offset, first + stop, dtype=np.uint64) + 1) * np.uint64(0x9e3779b97f4a7c15)
            vectors = np.empty((stop-offset, dim), dtype="<f4")
            for col in range(dim):
                state ^= state >> 12
                state ^= state << 25
                state ^= state >> 27
                bits = ((state * np.uint64(0x2545f4914f6cdd1d)) >> 40).astype(np.int32)
                vectors[:, col] = (bits - (1<<23))/(1<<23)
            out.write(vectors.tobytes())


def timeline():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def reachability(edges, start):
    pending = deque([start])
    visited = {start}
    while pending:
        for candidate in edges[pending.popleft()]:
            if candidate not in visited:
                visited.add(candidate)
                pending.append(candidate)
    return len(visited)


def topology(edges, levels, entry, corpus, reverse):
    degree = [len(edge) for edge in edges]
    forward = [sum(slot in edges[neighbor] for neighbor in edge) for slot, edge in enumerate(edges)]
    distances = []
    diversity = []
    norm_sq = lambda rows: np.linalg.norm(rows, axis=1, keepdims=True)
    for slot in range(0, len(edges), max(1, len(edges)//512)):
        indices = list(edges[slot])
        if len(indices)<2:
            continue
        if reverse:
            query = corpus[len(edges)-1-slot]
            neighbors = corpus[len(edges)-1-np.asarray(indices)]
        else:
            query = corpus[slot]
            neighbors = corpus[indices]
        unit = neighbors/norm_sq(neighbors)
        distances.extend((unit @ (query/np.linalg.norm(query))).tolist())
        diversity.extend((unit @ unit.T)[np.tril_indices(len(indices), -1)].tolist())
    return {"entry":entry,"highest_level":int(max(levels)),"rows_by_level":[int(sum(levels>=l)) for l in range(int(max(levels))+1)],
            "mean_base_degree":float(np.mean(degree)),"min_degree":min(degree),
            "max_degree":max(degree),"reciprocal_fraction":sum(forward)/sum(degree),
            "reachable_from_entry":reachability(edges,entry),
            "sample_edge_cosine":float(np.mean(distances)), "sample_neighbor_pair_cosine":float(np.mean(diversity))}


def relay_topology(path, corpus, reverse):
    edges = []
    levels = []
    with path.open("rb") as raw:
        head = raw.read(69)
        assert head[:8]==b"RLYHNS01"
        dim,m,_,_,rows = struct.unpack("<IIIII",head[49:])
        period = m.bit_length()-1
        for slot in range(rows):
            mixed = (slot*0x9e3779b9+0x85ebca6b)&0xffffffff
            level = min(8, (((mixed & -mixed).bit_length()-1 if mixed else 32)//period))
            levels.append(level)
            raw.seek(1+4*dim,1)
            edges.append({x for x in struct.unpack("<"+"I"*(2*m),raw.read(8*m)) if x!=0xffffffff})
            raw.seek(level*m*4,1)
        assert len(raw.read())==32
    entry = levels.index(max(levels))
    return topology(edges,np.array(levels),entry,corpus,reverse)


def run_faiss(path, corpus, queries, m, construction, reverse):
    import faiss
    faiss.omp_set_num_threads(1)
    rows = np.array(corpus[::-1] if reverse else corpus,dtype=np.float32)
    q = np.array(queries,dtype=np.float32)
    faiss.normalize_L2(rows)
    faiss.normalize_L2(q)
    dim = rows.shape[1]
    idx = faiss.IndexHNSWFlat(dim,m,faiss.METRIC_INNER_PRODUCT)
    idx.hnsw.efConstruction=construction
    start=perf_counter_ns()
    idx.add(rows)
    with path.open("x", buffering=1) as out:
        def emit(**data): print(json.dumps(data),file=out)
        emit(stage="build", records=idx.ntotal,dim=dim,m=m,ef_construction=construction,
             order="reverse" if reverse else "ascending",build_ns=perf_counter_ns()-start,faiss_version=faiss.__version__)
        for n in range(len(q)):
            for ef in [32,96,512,1024]:
                idx.hnsw.efSearch=ef
                start=perf_counter_ns()
                _,ids=idx.search(q[n:n+1],10)
                duration=perf_counter_ns()-start
                selection=[int(corpus.shape[0]-1-i if reverse else i) for i in ids[0] if i>=0]
                emit(stage="query",kind="ann",q=n,basis_points=10000,eligible=idx.ntotal,
                     ef=ef,ns=duration,ids=selection)
        offsets=faiss.vector_to_array(idx.hnsw.offsets)
        all_neighbors=faiss.vector_to_array(idx.hnsw.neighbors)
        base=idx.hnsw.nb_neighbors(0)
        edges=[{int(slot) for slot in all_neighbors[at:at+base] if slot>=0} for at in offsets[:-1]]
        emit(stage="topology",**topology(edges,faiss.vector_to_array(idx.hnsw.levels)-1,idx.hnsw.entry_point,corpus,reverse))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("input", type=Path, help="Existing Phase 10 ESCI vectors")
    parser.add_argument("scratch", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--only", choices=("esci","uniform"), default=None)
    parser.add_argument("--case", action="append", help="Run a subset of case names")
    args=parser.parse_args()
    args.output.mkdir(parents=True)
    args.scratch.mkdir(parents=True,exist_ok=True)
    vectors=args.scratch/"uniform-100k-384.f32"
    queries=args.scratch/"uniform-queries-384.f32"
    if args.only!="esci":
        uniform(vectors,0,100000,384)
        uniform(queries,1<<32,64,384)
    esci=args.input/"esci-products.f32"
    esci_queries=args.input/"esci-heldout.f32"
    source=[Path(__file__), Path("experiments/native-storage/examples/phase10_1_planner.rs"),
            *Path("crates/relay-core/src/retrieval_vector").glob("*.rs"),
            Path("experiments/native-storage/Cargo.lock")]
    manifest={"started":timeline(),"host":platform.platform(),"rustc":subprocess.check_output(["rustc","-Vv"],text=True),
         "binary":str(args.binary),"binary_sha256":digest(args.binary),
         "sources":{str(f):digest(f) for f in source},"source_data":{str(f):digest(f) for f in
             [esci,esci_queries,vectors,queries] if f.exists()},
         "splits":{"uniform":{"historical_replay":[0,16],"development":[16,32],"heldout":[32,64]},
                   "esci":{"heldout":[32,64]}},
         "basis_points":[1,10,100,500,1000,2500,5000,10000]}
    (args.output/"manifest.json").write_text(json.dumps(manifest,indent=2)+"\n")
    cases=([("esci-10k",esci,esci_queries,10000,32,32,12,64,"scan","ascending"),
            ("esci-100k",esci,esci_queries,100000,32,32,12,64,"scan","ascending")] if args.only!="uniform" else [])
    if args.only!="esci":
        cases += [("uniform-100k",vectors,queries,100000,0,64,12,64,"broad","ascending"),
                  ("uniform-100k-m24",vectors,queries,100000,0,64,24,128,"broad","ascending"),
                  ("uniform-100k-reversed",vectors,queries,100000,0,64,12,64,"broad","reverse")]
    if args.case:
        cases=[case for case in cases if case[0] in args.case]
        assert len(cases)==len(set(args.case)), "unknown case"
    with (args.output/"outcomes.jsonl").open("x", buffering=1) as outcomes:
        for name,source,needle,count,first,n,m,ef,mode,order in cases:
            print(timeline(),name,flush=True)
            snap=args.scratch/f"{name}.snapshot"
            command=list(map(str,[args.binary,count,384,source,needle,first,n,m,ef,mode,order,snap]))
            start=timeline()
            with (args.output/f"{name}.jsonl").open("x") as out, (args.output/f"{name}.stderr").open("x") as err:
                proc=subprocess.Popen(command,stdout=out,stderr=err)
                _,status,usage=os.wait4(proc.pid,0)
            proc.returncode=os.waitstatus_to_exitcode(status)
            print(json.dumps({"name":name,"kind":"relay","argv":command,"started":start,"ended":timeline(),
                              "exit":proc.returncode,"peak_rss":usage.ru_maxrss if sys.platform=="darwin" else usage.ru_maxrss*1024}),file=outcomes)
            if proc.returncode==0:
                corpus=np.memmap(source,dtype="<f4",mode="r",shape=(count,384))
                graph=relay_topology(snap,corpus,order=="reverse")
                (args.output/f"{name}-topology.json").write_text(json.dumps(graph,indent=2)+"\n")
                snap.unlink()
                if name.startswith("uniform"):
                    print(timeline(),name,"Faiss",flush=True)
                    start=timeline()
                    q=np.memmap(needle,dtype="<f4",mode="r",shape=(n,384))
                    try:
                        run_faiss(args.output/f"{name}-faiss.jsonl",corpus,q,m,ef,order=="reverse")
                        status=0
                    except Exception as exc:
                        (args.output/f"{name}-faiss.stderr").write_text(str(exc)+"\n")
                        status=1
                    print(json.dumps({"name":name,"kind":"faiss","started":start,"ended":timeline(),"exit":status}),file=outcomes)
    print(timeline(),"complete",flush=True)

if __name__=="__main__":
    main()
