"""Match a 10K real embedding fixture across isolated external engines."""
import argparse
import contextlib
import hashlib
import http.client
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import tempfile
import time

import numpy as np

def log(file, event, **fields):
    print(json.dumps(dict(event=event, **fields)), file=file, flush=True)

def pg(directory, db, q, emit):
    import psycopg2
    binary = Path(subprocess.check_output(["pg_config", "--bindir"], text=True).strip())
    data = directory / "pgdata"
    sock = directory / "sock"
    sock.mkdir(mode=0o700)
    with (directory/"pg-init.log").open("w") as init:
        subprocess.run([binary/"initdb", "-A", "trust", "--no-locale", "-D", data], check=True, stdout=init)
    port = 41617
    opts = f"-k {sock} -p {port} -c listen_addresses='' -c shared_buffers=64MB -c maintenance_work_mem=128MB -c max_parallel_maintenance_workers=0"
    subprocess.run([binary/"pg_ctl", "-l", directory/"pg-server.log","-D",data,"-o",opts,"-w","start"],check=True,stdout=subprocess.DEVNULL)
    try:
        with contextlib.closing(psycopg2.connect(dbname="postgres", host=str(sock), port=port)) as conn:
            conn.autocommit=True
            with conn.cursor() as cur:
                cur.execute("CREATE EXTENSION vector")
                cur.execute("SELECT version(), extversion FROM pg_extension WHERE extname='vector'")
                log(emit,"engine",versions=cur.fetchone(),transport="private unix socket",shared_buffers_mib=64,maintenance_work_mem_mib=128)
                cur.execute("CREATE TABLE vectors(id integer PRIMARY KEY, bucket integer NOT NULL, v vector(384) NOT NULL)")
                t=time.perf_counter_ns()
                copy_path=directory/"vectors.tsv"
                with copy_path.open("w") as out:
                    for i,v in enumerate(db):
                        print(i,i%100,"["+ ",".join(map(str,v.tolist())) +"]",sep="\t",file=out)
                with copy_path.open() as inp:cur.copy_from(inp,"vectors",columns=("id","bucket","v"))
                ingest_ns=time.perf_counter_ns()-t
                t=time.perf_counter_ns()
                cur.execute("CREATE INDEX ann ON vectors USING hnsw (v vector_cosine_ops) WITH (m=12, ef_construction=64)")
                cur.execute("ANALYZE vectors")
                cur.execute("SELECT pg_relation_size('ann'),pg_total_relation_size('vectors'),current_setting('fsync'),current_setting('synchronous_commit')")
                log(emit,"built",ingest_ns=ingest_ns,build_ns=time.perf_counter_ns()-t,index_total_bytes_sync=cur.fetchone())
                cur.execute("SET hnsw.iterative_scan='strict_order'")
                for i,query in enumerate(q):
                    v="["+ ",".join(map(str,query.tolist())) +"]"
                    for filtered in [False,True]:
                        sel=(" WHERE bucket=7" if filtered else "")
                        for ef in [32,96,192,512]:
                            k=10 if ef<100 else 100
                            cur.execute("SET hnsw.ef_search=%s",(ef,))
                            sql=f"SELECT id FROM vectors{sel} ORDER BY v <=> %s::vector LIMIT %s"
                            if i==0 and ef==96:
                                cur.execute("EXPLAIN (FORMAT JSON) "+sql,(v,k))
                                log(emit,"plan",filter=filtered,plan=cur.fetchone()[0])
                            t=time.perf_counter_ns();cur.execute(sql,(v,k));hits=[x[0] for x in cur.fetchall()]
                            log(emit,"ann",query=i,filter=filtered,ef=ef,k=k,ns=time.perf_counter_ns()-t,ids=hits)
    finally:
        subprocess.run([binary/"pg_ctl","-D",data,"-w","-m","fast","stop"],check=True,stdout=subprocess.DEVNULL)

def freeport():
    with socket.socket() as s:
        s.bind(("127.0.0.1",0))
        return s.getsockname()[1]

def qdrant(directory, db, q, emit, binary):
    port, grpc=freeport(),freeport()
    while grpc==port:grpc=freeport()
    key=secrets.token_urlsafe(32)
    cfg=dict(SERVICE__HOST="127.0.0.1",SERVICE__HTTP_PORT=str(port),SERVICE__GRPC_PORT=str(grpc),
        SERVICE__API_KEY=key,STORAGE__STORAGE_PATH=str(directory/"storage"),STORAGE__SNAPSHOTS_PATH=str(directory/"snapshots"),
        STORAGE__OPTIMIZERS__MAX_OPTIMIZATION_THREADS="1",TELEMETRY_DISABLED="true",STORAGE__PERFORMANCE__MAX_SEARCH_THREADS="1")
    env={**os.environ,**{"QDRANT__"+k:v for k,v in cfg.items()}}
    with (directory/"qdrant.log").open("w") as out:
        server=subprocess.Popen([str(binary.resolve()),"--disable-telemetry"],env=env,cwd=directory,stdout=out,stderr=out)
        connection=http.client.HTTPConnection("127.0.0.1",port,timeout=20)
        def request(method,path,payload=None):
            data=json.dumps(payload).encode() if payload is not None else None
            connection.request(method,path,data,{"Content-Type":"application/json","api-key":key})
            response=connection.getresponse();out=response.read()
            if response.status>=400: raise RuntimeError((response.status,out.decode()[:500]))
            return json.loads(out)
        root="/collections/phase10"
        try:
            for _ in range(200):
                try:
                    info=request("GET","/");break
                except OSError:
                    connection.close()
                    if server.poll() is not None: raise RuntimeError("Qdrant startup failed")
                    time.sleep(.1)
            else: raise RuntimeError("Qdrant startup timed out")
            log(emit,"engine",version=info,transport="loopback authenticated HTTP JSON",binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest())
            request("PUT",root,dict(vectors=dict(size=384,distance="Cosine"),shard_number=1,
                hnsw_config=dict(m=12,ef_construct=64,full_scan_threshold=10,max_indexing_threads=1),
                optimizers_config=dict(indexing_threshold=0,default_segment_number=1),on_disk_payload=False))
            t=time.perf_counter_ns()
            for first in range(0,len(db),128):
                points=[dict(id=i,vector=db[i].tolist(),payload={"bucket":i%100}) for i in range(first,min(first+128,len(db)))]
                request("PUT",root+"/points?wait=true",{"points":points})
            ingest_ns=time.perf_counter_ns()-t
            t=time.perf_counter_ns()
            request("PUT",root+"/index?wait=true",{"field_name":"bucket","field_schema":"integer"})
            request("PATCH",root,dict(optimizers_config=dict(indexing_threshold=1)))
            for _ in range(500):
                status=request("GET",root)["result"]
                if status["indexed_vectors_count"]==len(db) and status["status"]=="green":break
                time.sleep(.5)
            else: raise RuntimeError(("index did not finish",status))
            log(emit,"built",ingest_ns=ingest_ns,build_ns=time.perf_counter_ns()-t,collection=status)
            for i,query in enumerate(q):
                for filtered in [False,True]:
                    for ef in [32,96,192,512]:
                        k=10 if ef<100 else 100
                        body=dict(query=query.tolist(),params={"hnsw_ef":ef},limit=k,with_payload=False,with_vector=False)
                        if filtered:body["filter"]={"must":[{"key":"bucket","match":{"value":7}}]}
                        t=time.perf_counter_ns();resp=request("POST",root+"/points/query",body)
                        hits=[x["id"] for x in resp["result"]["points"]]
                        log(emit,"ann",query=i,filter=filtered,ef=ef,k=k,ns=time.perf_counter_ns()-t,server_seconds=resp.get("time"),ids=hits)
            total=sum(p.stat().st_size for p in (directory/"storage").rglob("*") if p.is_file())
            log(emit,"footprint",file_bytes=total,process_rss_kib=int(subprocess.check_output(["ps","-o","rss=","-p",str(server.pid)],text=True).strip()))
        finally:
            connection.close()
            if server.poll() is None:server.terminate(); server.wait(timeout=30)

def faiss_cpu(directory, db, q, emit):
    import faiss
    faiss.omp_set_num_threads(1)
    # Faiss inner product requires normalized inputs for cosine.
    rows=np.array(db,dtype=np.float32,copy=True)
    faiss.normalize_L2(rows)
    queries=np.array(q,dtype=np.float32,copy=True);faiss.normalize_L2(queries)
    idx=faiss.IndexHNSWFlat(rows.shape[1],12,faiss.METRIC_INNER_PRODUCT)
    idx.hnsw.efConstruction=64
    t=time.perf_counter_ns();idx.add(rows)
    log(emit,"engine",version=faiss.__version__,transport="embedded single-thread CPU",durability="derived index only")
    log(emit,"built",build_ns=time.perf_counter_ns()-t)
    path=directory/"index.faiss";faiss.write_index(idx,str(path));log(emit,"footprint",file_bytes=path.stat().st_size)
    selected=np.arange(7,len(rows),100,dtype=np.int64)
    for i,query in enumerate(queries):
        for filtered in [False,True]:
            for ef in [32,96,192,512]:
                k=10 if ef<100 else 100
                params=faiss.SearchParametersHNSW();params.efSearch=ef
                if filtered:params.sel=faiss.IDSelectorBatch(selected)
                t=time.perf_counter_ns();_,slots=idx.search(query[None,:],k,params=params);hits=[int(s) for s in slots[0] if s>=0]
                log(emit,"ann",query=i,filter=filtered,ef=ef,k=k,ns=time.perf_counter_ns()-t,ids=hits)

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("engine",choices=["pgvector","qdrant","faiss"])
    p.add_argument("data",type=Path);p.add_argument("out",type=Path)
    a=p.parse_args()
    corpus=np.memmap(a.data/"esci-products.f32",dtype="<f4",mode="r").reshape(-1,384)[:10000]
    queries=np.memmap(a.data/"esci-heldout.f32",dtype="<f4",mode="r").reshape(-1,384)[:32]
    with tempfile.TemporaryDirectory(prefix="rdb10vec-",dir="/private/tmp") as tmp, a.out.open("x") as out:
        td=Path(tmp)
        log(out,"config",engine=a.engine,count=len(corpus),queries=len(queries),dim=384,m=12,ef_construction=64)
        try:
            if a.engine=="pgvector":pg(td,corpus,queries,out)
            elif a.engine=="qdrant":qdrant(td,corpus,queries,out,a.data/"qdrant-bin/qdrant")
            else:faiss_cpu(td,corpus,queries,out)
        except Exception:
            for source in td.glob("*.log"):
                # Qdrant console does not log the per-process API key.
                shutil.copyfile(source,a.out.with_suffix("."+source.name))
            raise
if __name__=="__main__":main()
