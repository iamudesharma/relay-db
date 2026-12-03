"""Compare scalar quantizers and full-precision reranking on held-out E5 embeddings."""
import argparse
import hashlib
import json
import time
from pathlib import Path
import numpy as np

def digest(path):
    with path.open("rb") as f:return hashlib.file_digest(f,"sha256").hexdigest()

def top(previous, scores, offset, k):
    slots=np.arange(offset,offset+len(scores),dtype=np.int64)
    scores=np.concatenate((previous[0],scores))
    slots=np.concatenate((previous[1],slots))
    order=np.lexsort((slots,-scores))[:k]
    return scores[order],slots[order]

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("data",type=Path);p.add_argument("output",type=Path)
    p.add_argument("--rows",type=int,default=10000)
    a=p.parse_args()
    dim=384;n=a.rows
    raw=np.memmap(a.data/"esci-products.f32",dtype="<f4",mode="r").reshape(-1,dim)[:n]
    hold=np.memmap(a.data/"esci-heldout.f32",dtype="<f4",mode="r").reshape(-1,dim)[:32]
    table=np.array([i.bit_count() for i in range(256)],dtype=np.uint8)
    with a.output.open("x") as out:
        def emit(**fields):print(json.dumps(fields),file=out,flush=True)
        emit(event="configuration",rows=n,dim=dim,block_rows=512,queries=32,numpy=np.__version__,k=10,rerank_pool=100)
        for codec in ("f32","f16","i8","binary"):
            dtype={"f32":"<f4","f16":"<f2","i8":"i1","binary":"u1"}[codec]
            width=dim//8 if codec=="binary" else dim
            path=a.data/f"esci-{n}-{codec}.bin"
            def encode(batch):
                if codec=="binary":return np.packbits(batch>=0,axis=1)
                if codec=="i8":
                    scale=np.maximum(np.max(np.abs(batch),axis=1),1e-12)/127
                    return np.rint(batch/scale[:,None]).clip(-127,127).astype(dtype)
                return batch.astype(dtype)
            with path.open("xb") as f:
                t=time.perf_counter_ns()
                for first in range(0,n,512):f.write(encode(raw[first:first+512]).tobytes())
                f.flush()
                import os
                os.fsync(f.fileno());build=time.perf_counter_ns()-t
            codes=np.memmap(path,dtype=dtype,mode="r").reshape(n,width)
            emit(event="built",codec=codec,build_sync_ns=build,bytes=path.stat().st_size,sha256=digest(path))
            for i,q in enumerate(hold):
                t=time.perf_counter_ns()
                q64=q.astype(np.float64);norm=np.linalg.norm(q64);bits=np.packbits(q>=0)
                current=np.empty(0),np.empty(0,dtype=np.int64)
                for first in range(0,n,512):
                    block=codes[first:first+512]
                    if codec=="binary":
                        scores=-(table[np.bitwise_xor(block,bits)].sum(axis=1,dtype=np.int32))
                    else:
                        decoded=block.astype(np.float64)
                        denom=np.linalg.norm(decoded,axis=1)*norm
                        scores=(decoded@q64)/np.maximum(denom,1e-30)
                    current=top(current,scores,first,100)
                search_ns=time.perf_counter_ns()-t
                t=time.perf_counter_ns()
                candidates=current[1]
                full=raw[candidates].astype(np.float64)
                scores=(full@q64)/(np.linalg.norm(full,axis=1)*norm)
                order=np.lexsort((candidates,-scores))[:10]
                emit(event="query",codec=codec,query=i,ns=search_ns,rerank_ns=time.perf_counter_ns()-t,
                     ids=candidates[:10].tolist(),reranked=candidates[order].tolist())
            writer=np.memmap(path,dtype=dtype,mode="r+").reshape(n,width)
            t=time.perf_counter_ns()
            # Reencode 128 actual changed records after all ranking samples.
            writer[:128]=encode(raw[128:256]);writer.flush()
            emit(event="updates",codec=codec,rows=128,write_flush_ns=time.perf_counter_ns()-t)
            del codes,writer

if __name__=="__main__":main()
