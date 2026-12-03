"""Authenticated exact, HNSW, BM25 and fusion retrieval using public shopping judgments."""
import argparse
import asyncio
from collections import defaultdict
from datetime import datetime,timezone
import hashlib
import json
import math
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
from time import perf_counter_ns

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from phase10_quality import RelayClient, digest, line

MODEL='multilingual-e5-small'
VERSION='614241f622f53c4eeff9890bdc4f31cfecc418b3'
COL='esci'
GRADES={'E':3,'S':2,'C':1,'I':0}
METHODS=('bm25','exact','hnsw','rrf','normalized')


def records(path):
    with path.open() as source: yield from map(json.loads,source)


async def seed(client,args,dataset,log):
    definition=dict(op='define_search_index',value=dict(model=MODEL,model_version=VERSION,dimensions=384,
                        source='nodes',metric='cosine',max_records=dataset['products']+2,max_index_bytes=64*1024*1024))
    receipt=await client.graph_transact(COL,[definition],idempotency_key='define')
    assert receipt['committed']
    pending=[]
    batch=0
    async def commit():
        nonlocal batch
        batch+=1
        start=perf_counter_ns()
        receipt=await client.graph_transact(COL,pending,idempotency_key='products-'+str(batch),priority='bulk')
        assert receipt['committed']
        elapsed=perf_counter_ns()-start
        print(json.dumps(dict(stage='ingestion',batch=batch,records=len(pending)//2,elapsed_ns=elapsed)),file=log)
        pending.clear()
        await asyncio.sleep(.03)
    for p in records(args.inputs/'products.jsonl'):
        id_=p['product_id']
        vid='v-'+id_
        pending += [dict(op='upsert_vector',value=dict(id=vid,values=p['vector'],metadata=dict(model=MODEL,model_version=VERSION))),
                    dict(op='put_node',value=dict(node=dict(id=id_,fact=dict(valid_from=0,valid_until=None,evidence='esci/'+id_,inferred=False),
                        properties=dict(text=p['title'] or '',identifiers=[id_],embedding_id=vid)),labels=['Product']))]
        if len(pending)==24: await commit()
    if pending: await commit()
    for op in ['rebuild','verify']:
        start=perf_counter_ns()
        state=await client.command(dict(op='search',collection=COL,request=dict(op=op)))
        print(json.dumps(dict(stage=op,elapsed_ns=perf_counter_ns()-start,state=state)),file=log)
        assert state['state']['ready'] and state['state']['vectors']==dataset['products']


def score(hits,labels):
    grades=[GRADES.get(labels.get(h),0) for h in hits]
    positives=sum(g in ('E','S') for g in labels.values())
    def dcg(v): return sum((2**g-1)/math.log2(k+2) for k,g in enumerate(v))
    ideal=dcg(sorted([GRADES[x] for x in labels.values()],reverse=True)[:10])
    return dict(ndcg10=dcg(grades)/ideal if ideal else 0,recall10=sum(g>=2 for g in grades)/positives if positives else 0,
                precision10=sum(g>=2 for g in grades)/10,mrr10=next((1/(i+1) for i,g in enumerate(grades) if g>=2),0),
                exact_grade_at1=int(bool(grades) and grades[0]==3),unjudged=sum(h not in labels for h in hits),
                has_relevant=bool(positives),has_nonzero_grade=bool(ideal))


async def evaluate(cli,args,dataset,log):
    secret=json.loads(subprocess.check_output([*cli,'tenant-create','esci-qa']))['api_key']
    server=subprocess.Popen([*cli,'serve','--listen','127.0.0.1:0'],stderr=subprocess.PIPE,stdout=subprocess.DEVNULL,text=True)
    try:
        client=RelayClient('http://'+line(server,'stderr').split()[-1],secret)
        await seed(client,args,dataset,log)
        for ix,row in enumerate(records(args.inputs/'queries.jsonl')):
            labels={j['product_id']:j['label'] for j in row['judgments']}
            for pool in ('judged','union') if ix%2==0 else ('union','judged'):
                order=METHODS[ix%5:] + METHODS[:ix%5]
                for method in order:
                    await asyncio.sleep(.04)
                    q=dict(valid_at=0,mode='hnsw' if method=='hnsw' else 'exact',limit=10,rank_window=32,ef=64,timeout_ms=1500)
                    if pool=='judged': q['filter']=dict(ids=sorted(labels))
                    if method!='bm25': q['vector']=dict(model=MODEL,model_version=VERSION,distance='cosine',embedding=row['embedding'])
                    if method not in ('exact','hnsw'): q['text']=dict(text=row['query'],mode='terms')
                    if method=='normalized': q['fusion']='normalized'
                    start=perf_counter_ns()
                    try:
                        reply=await client.command(dict(op='search',collection=COL,request=dict(op='query',query=q)))
                    except Exception as err:
                        print(json.dumps(dict(stage='error',qid=row['query_id'],pool=pool,method=method,error=str(err))),file=log)
                        raise
                    elapsed=perf_counter_ns()-start
                    ids=[h['id'] for h in reply['hits']]
                    assert len(ids)==len(set(ids))<=10
                    authorized_scope=all(h.get('evidence')=='esci/'+h['id'] for h in reply['hits'])
                    print(json.dumps(dict(stage='query',qid=row['query_id'],pool=pool,method=method,elapsed_ns=elapsed,
                        plan=reply['plan'],incomplete=reply['incomplete'],eligible=reply['eligible'],hits=ids,quality=score(ids,labels),
                        hard_violations=sum(h not in labels for h in ids) if pool=='judged' else 0,
                        evidence_verified=authorized_scope)),file=log)
    finally:
        if server.poll() is None:
            server.send_signal(signal.SIGINT)
            server.wait(timeout=20)


def summarize(args):
    groups=defaultdict(list)
    cases={}
    for r in records(args.output/'requests.jsonl'):
        if r['stage']!='query': continue
        key=(r['pool'],r['method'])
        groups[key].append(r)
        cases[r['pool'],r['method'],r['qid']]=r
    assert len(cases)==64*len(METHODS)*2
    report={}
    for (pool,method),rows in groups.items():
        assert len(rows)==64 and all(r['evidence_verified'] for r in rows)
        n=len(rows)
        ms=sorted(r['elapsed_ns']/1e6 for r in rows)
        data={name:sum(r['quality'][name] for r in rows)/n for name in ('ndcg10','recall10','precision10','mrr10','exact_grade_at1')}
        data.update(p50_ms=ms[math.ceil(n*.5)-1],p95_ms=ms[math.ceil(n*.95)-1],
                    unjudged_hits=sum(r['quality']['unjudged'] for r in rows),
                    hard_violations=sum(r['hard_violations'] for r in rows),
                    plans=sorted({r['plan'] for r in rows}),eligible_range=[min(r['eligible'] for r in rows),max(r['eligible'] for r in rows)],
                    zero_positive_queries=sum(not r['quality']['has_relevant'] for r in rows),queries=n,
                    all_hits=sum(len(r['hits']) for r in rows),incomplete_count=sum(r['incomplete'] for r in rows))
        if method=='hnsw':
            fractions=[]
            for r in rows:
                truth=cases[pool,'exact',r['qid']]['hits']
                fractions.append(len(set(truth)&set(r['hits']))/len(truth))
            data['ann_recall_at10_vs_exact']=sum(fractions)/len(fractions)
        report.setdefault(pool,{})[method]=data
    (args.output/'summary.json').write_text(json.dumps(report,indent=2)+'\n')


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--relaydb',required=True,type=Path);p.add_argument('--backend',required=True,choices=['sqlite','native'])
    p.add_argument('inputs',type=Path);p.add_argument('output',type=Path)
    args=p.parse_args()
    args.output.mkdir(parents=True,exist_ok=False)
    cp=Path('docs/benchmarks/phase10-vector-fulltext/shopping/corpus.json')
    dataset=json.loads(cp.read_text())
    assert all(digest(args.inputs/f)==h for f,h in dataset['prepared_sha256'].items())
    (args.output/'configuration.json').write_text(json.dumps(dict(backend=args.backend,argv=sys.argv,binary_sha256=digest(args.relaydb),
          source_sha256=digest(Path(__file__)),prepared_manifest_sha256=digest(cp),start=datetime.now(timezone.utc).isoformat()),indent=2)+'\n')
    with tempfile.TemporaryDirectory(prefix='relaydb-esci-') as tmp, (args.output/'requests.jsonl').open('x',buffering=1) as log:
        cfg=Path(tmp)/'server.json'
        cfg.write_text(json.dumps(dict(data_dir=str(Path(tmp)/'db'),initial_shards=4,readers_per_shard=1)))
        cli=[str(args.relaydb.resolve()),'--config',str(cfg)]
        if args.backend=='native': cli+=['--native-storage','--global-wal']
        subprocess.run([*cli,'init'],capture_output=True,check=True)
        asyncio.run(evaluate(cli,args,dataset,log))
    summarize(args)
    print('Completed',args.backend,'retail catalog controls')

if __name__=='__main__':
    main()
