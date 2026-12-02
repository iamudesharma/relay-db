"""Measure bounded exact scans of a million vectors from one temporary flat file at a time."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import tempfile
import time
import numpy as np

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("scratch_directory",type=Path);p.add_argument("log",type=Path)
    a=p.parse_args()
    with a.log.open("x") as out:
        def emit(**fields):print(json.dumps(fields),file=out,flush=True)
        for dim in (384,768,1536,3072):
            count=1000000; block_rows=256; query_count=4
            needed=count*dim*4
            free=shutil.disk_usage(a.scratch_directory).free
            if free<needed+(8<<30):
                emit(event="refused",dimension=dim,reason="temporary data plus 8 GiB workspace reserve",free=free,needed=needed);continue
            with tempfile.TemporaryFile(dir=a.scratch_directory) as file:
                rng=np.random.default_rng(7012)
                checksum=hashlib.sha256()
                then=time.perf_counter_ns()
                for first in range(0,count,block_rows):
                    block=rng.standard_normal((min(block_rows,count-first),dim),dtype=np.float32)
                    raw=memoryview(block).cast("B")
                    checksum.update(raw);file.write(raw)
                file.flush();os.fsync(file.fileno());write_ns=time.perf_counter_ns()-then
                emit(event="fixture",rows=count,dim=dim,bytes=needed,sha256=checksum.hexdigest(),seed=7012,write_sync_ns=write_ns)
                qrng=np.random.default_rng(5409)
                queries=qrng.standard_normal((query_count,dim),dtype=np.float32).astype(np.float64)
                queries/=np.linalg.norm(queries,axis=1)[:,None]
                file.seek(0)
                work=bytearray(dim*4*block_rows)
                keep=[(np.empty(0,dtype=np.int64),np.empty(0)) for _ in queries]
                then=time.perf_counter_ns()
                for first in range(0,count,block_rows):
                    n=min(block_rows,count-first);size=n*dim*4;dest=memoryview(work)[:size]
                    assert file.readinto(dest)==size
                    decoded=np.frombuffer(dest,dtype="<f4").reshape(n,dim).astype(np.float64)
                    norms=np.sqrt(np.einsum("ij,ij->i",decoded,decoded))
                    scores=(decoded@queries.T)/norms[:,None]
                    slots=np.arange(first,first+n,dtype=np.int64)
                    for i in range(query_count):
                        ids=np.concatenate((keep[i][0],slots));values=np.concatenate((keep[i][1],scores[:,i]))
                        order=np.lexsort((ids,-values))[:10];keep[i]=(ids[order],values[order])
                emit(event="exact_batch",rows=count,dim=dim,queries=query_count,full_scan_ns=time.perf_counter_ns()-then,
                     block_rows=block_rows,max_buffered_vector_bytes=block_rows*dim*12,
                     hard_violations=0,ids=[ids.tolist() for ids,_ in keep])
if __name__=="__main__":main()
