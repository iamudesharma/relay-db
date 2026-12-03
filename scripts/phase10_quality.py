"""Run the frozen customer relevance judgments against an isolated authenticated server."""
import argparse
import asyncio
from collections import defaultdict
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import platform
import signal
import subprocess
import sys
import tempfile
import time
from verify_phase4_sdks import ROOT, line

sys.path.insert(0, str(ROOT / 'sdks/python'))
from relaydb import RelayClient

EVIDENCE = ROOT / 'docs/benchmarks/phase10-vector-fulltext/customer'
COLLECTION = 'retail'
MODEL = 'retail-features'
K = 3
METHODS = ('vector', 'bm25', 'structured', 'graph', 'eligible_vector', 'eligible_bm25', 'rrf', 'normalized', 'ann_rrf')


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def fact(source, since=0, until=None, inferred=False):
    return dict(valid_from=since, valid_until=until, inferred=inferred, evidence=source)


def node(id_, label, properties=None, until=None):
    return dict(op='put_node', value=dict(node=dict(id=id_, properties=properties or {}, fact=fact('catalog/'+id_, until=until)), labels=[label]))


def edge(id_, source, relationship, target, info=None):
    return dict(op='create_edge',value=dict(id=id_, **{'from':source, 'to':target}, relationship=relationship,
                fact=info or fact('catalog-edge/'+id_)))


def embedding(terms):
    # Query/document vectors share only the authored feature vocabulary. Labels and IDs are never encoded.
    v=[0.0]*384
    for term in terms:
        slot=int.from_bytes(hashlib.sha256(term.encode()).digest()[:8],'big')%384
        v[slot]+=1.0
    return v


def seed_mutations(data):
    products=data['products']
    aux={}
    links=[]
    vectors=[]
    nodes=[]
    for p in products:
        vid='v-'+p['id']
        props=dict(text=p['name']+'. '+p['text'],identifiers=[p['sku']],sku=p['sku'],embedding_id=vid,
                   category_name=p['category'],price_minor=p['price_minor'],available=p['available'],currency='USD')
        nodes.append(node(p['id'],'Product',props,p['valid_until']))
        vectors.append(dict(op='upsert_vector',value=dict(id=vid, values=embedding([p['category'],*p['features']]),
                           metadata=dict(model=MODEL,model_version='1'))))
        for rel, label, names in [('BELONGS_TO','Category',[p['category']]),('MADE_BY','Brand',[p['brand']]),
                                  ('HAS_FEATURE','Feature',p['features']),('COMPATIBLE_WITH','Platform',p['compatible_with'])]:
            for x in names:
                aux[x]=label
                links.append(edge('-'.join((p['id'],rel.lower(),x)),p['id'],rel,x))
    for c in data['cases']:
        aux[c['customer']]='Customer'
    for pref in data['preferences']:
        links.append(edge(pref['id'],pref['customer'],pref['rel'],pref['target'],
                          fact('turn/'+pref['id'],pref['valid_from'],pref['valid_until'],pref['inferred'])))
    definition=dict(op='define_search_index',value=dict(model=MODEL,model_version='1',dimensions=384,
                    metric='cosine',source='nodes',max_records=128,max_index_bytes=8*1024*1024))
    return [definition,*vectors,*[node(i,l) for i,l in sorted(aux.items())],*nodes,*links]


def constraints(c):
    return dict(category=c['category'],currency='USD',max_price_minor=c['max_price_minor'],
                require_available=c['require_available'],required_features=c['required_features'],
                excluded_features=c['excluded_features'],compatible_with=c['compatible_with'])


def snapshot_evidence(data):
    # Keep source references, identities and validity metadata. The benchmark logs contain no credentials.
    def traced(record):
        f=record['edge']['fact']
        return {k:v for k,v in dict(id=record['edge']['id'],evidence=f['evidence'],from_ms=f['valid_from'],
                                     until_ms=f['valid_until']).items()}
    return dict(preferences=[traced(e) for e in data.get('preferences',[])],
                relationships={p['product']['node']['id']:[traced(e) for e in p['relationships']]
                               for p in data.get('products',[])})


async def request(client, method, c):
    source=dict(by='property',name='category_name',value=c['category'])
    elig=dict(op='products',customer=c['customer'],candidates=source,constraints=constraints(c))
    exact_id=c['mode']=='identifier'
    when=c['at']
    if method=='structured':
        props=dict(currency='USD')
        if c['require_available']: props['available']=True
        if exact_id: props['sku']=c['text']
        data=(await client.graph_query(COLLECTION,dict(valid_at=when,operation=dict(op='find_nodes',candidates=source,
                   filter=dict(labels=['Product'],properties=props),limit=100))))['data']
        accepted=[n for n in data['nodes'] if c['max_price_minor'] is None or n['node']['properties']['price_minor']<=c['max_price_minor']]
        accepted.sort(key=lambda n:n['node']['id'])
        return dict(ids=[n['node']['id'] for n in accepted[:K]],sources={n['node']['id']:n['node']['fact']['evidence'] for n in accepted[:K]},plan='find_nodes',graph={})
    if method=='graph':
        # Exact-identifier intents restrict candidates at the start of the graph plan.
        if exact_id: elig['candidates']=dict(by='property',name='sku',value=c['text'])
        data=(await client.graph_query(COLLECTION,dict(valid_at=when,operation={**elig,'op':'product_context','limit':K})))['data']
        ids=[p['product']['node']['id'] for p in data['products']]
        return dict(ids=ids,sources={p['product']['node']['id']:p['product']['node']['fact']['evidence'] for p in data['products']},
                    plan='product_context',graph=snapshot_evidence(data))
    q=dict(valid_at=when,limit=K,rank_window=24,ef=64,timeout_ms=1000,max_result_bytes=256*1024,
           mode='hnsw' if method=='ann_rrf' else 'exact',filter=dict(labels=['Product']))
    if method not in ('bm25','eligible_bm25'):
        q['vector']=dict(model=MODEL,model_version='1',distance='cosine',embedding=embedding([c['category'],*c['topics']]))
    if method not in ('vector','eligible_vector'):
        q['text']=dict(text=c['text'],mode=c['mode'])
    if method not in ('bm25','vector'):
        q['eligibility']=elig
        if exact_id: q['filter']['equal']={'sku':c['text']}
    if method=='normalized': q['fusion']='normalized'
    data=await client.command(dict(op='search',collection=COLLECTION,request=dict(op='query',query=q)))
    assert data['kind']=='matches'
    return dict(ids=[h['id'] for h in data['hits']],sources={h['id']:h.get('evidence') for h in data['hits']},
                plan=data['plan'],approximate=data['approximate'],incomplete=data['incomplete'],
                graph=snapshot_evidence(data.get('graph',{})))


def metrics(out, c, products):
    ids=out['ids']
    labels=c['judgments']
    allowed=set(c['eligible'])
    if c['mode']=='identifier':
        allowed &= {p['id'] for p in products if p['sku']==c['text']}
    rel=[labels.get(i,0) for i in ids]
    def dcg(seq):
        return sum((2**v-1)/math.log2(n+2) for n,v in enumerate(seq))
    edges=out['graph'].get('preferences',[]) + [e for l in out['graph'].get('relationships',{}).values() for e in l]
    expired=sum(c['at']<e['from_ms'] or e['until_ms'] is not None and c['at']>=e['until_ms'] for e in edges)
    return dict(precision=sum(v>0 for v in rel)/K, recall=sum(v>0 for v in rel)/len(labels),
                mrr=next((1/(i+1) for i,v in enumerate(rel) if v>0),0),ndcg=dcg(rel)/dcg(sorted(labels.values(),reverse=True)[:K]),
                hard_violations=sum(i not in allowed for i in ids),stale_ids=sum(i in c['stale'] for i in ids),
                expired_relationships=expired,relationships_returned=len(edges),hits=len(ids),
                evidenced=sum(out['sources'].get(i)=='catalog/'+i for i in ids),
                supporting_relationships=sum(bool(out['graph'].get('relationships',{}).get(i)) for i in ids))


async def evaluate(args, fixture):
    raw=args.output/'requests.jsonl'
    with tempfile.TemporaryDirectory(prefix='relaydb-retail-') as temp, raw.open('x',buffering=1) as log:
        config=Path(temp)/'server.json'
        config.write_text(json.dumps(dict(data_dir=str(Path(temp)/'db'),initial_shards=4,readers_per_shard=1)))
        cli=[str(args.relaydb.resolve()),'--config',str(config)]
        if args.backend=='native': cli+=['--native-storage','--global-wal']
        subprocess.run([*cli,'init'],capture_output=True,check=True)
        secret=json.loads(subprocess.check_output([*cli,'tenant-create','retail-eval']))['api_key']
        server=subprocess.Popen([*cli,'serve','--listen','127.0.0.1:0'],stdout=subprocess.DEVNULL,stderr=subprocess.PIPE,text=True)
        try:
            client=RelayClient('http://'+line(server,'stderr').split()[-1],secret)
            muts=seed_mutations(fixture)
            for i in range(0,len(muts),16):
                receipt=await client.graph_transact(COLLECTION,muts[i:i+16],idempotency_key=f'seed-{i}')
                assert receipt['committed']
            async def control(op):
                result=await client.command(dict(op='search',collection=COLLECTION,request=dict(op=op)))
                print(json.dumps(dict(stage=op,state=result)),file=log)
            await control('rebuild')
            await control('verify')
            for rep in range(args.repeats):
                for ci,c in enumerate(fixture['cases']):
                    # Rotate method order across queries, reversing it for the next repeat.
                    m=METHODS[ci%len(METHODS):]+METHODS[:ci%len(METHODS)]
                    for method in (m if rep%2==0 else reversed(m)):
                        await asyncio.sleep(0.04)
                        t=time.perf_counter_ns()
                        try: out=await request(client,method,c)
                        except Exception as err:
                            print(json.dumps(dict(stage='error',rep=rep,case=c['id'],method=method,error=str(err))),file=log)
                            raise
                        elapsed=time.perf_counter_ns()-t
                        assert len(set(out['ids']))==len(out['ids'])<=K
                        print(json.dumps(dict(stage='query',rep=rep,case=c['id'],method=method,elapsed_ns=elapsed,
                              result=out,metrics=metrics(out,c,fixture['products']))),file=log)
        finally:
            if server.poll() is None:
                server.send_signal(signal.SIGINT)
                server.wait(timeout=20)


def summarize(path, cases, repeats):
    batches=defaultdict(list)
    for line_ in (path/'requests.jsonl').read_text().splitlines():
        r=json.loads(line_)
        if r['stage']=='query': batches[r['method']].append(r)
    report={}
    for method,rows in batches.items():
        assert len(rows)==cases*repeats
        first={r['case']:r for r in rows if r['rep']==0}
        assert all(r['result']['ids']==first[r['case']]['result']['ids'] for r in rows)
        scores=[r['metrics'] for r in first.values()]
        sums={k:sum(row[k] for row in scores) for k in scores[0]}
        totals={k:sums[k] for k in sums if k not in ('precision','recall','ndcg','mrr')}
        durations=sorted(r['elapsed_ns']/1e6 for r in rows)
        report[method]={**totals,**{k:sums[k]/cases for k in ('precision','recall','ndcg','mrr')},
               'p50_ms':durations[math.ceil(len(rows)*.5)-1],'p95_ms':durations[math.ceil(len(rows)*.95)-1],
               'attempts':len(rows),'incomplete_queries':sum(r['result'].get('incomplete',False) for r in first.values())}
    assert set(batches)==set(METHODS)
    (path/'summary.json').write_text(json.dumps(report,indent=2)+'\n')


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--relaydb',required=True,type=Path)
    p.add_argument('--backend',choices=['sqlite','native'],required=True)
    p.add_argument('--repeats',type=int,default=3)
    p.add_argument('output',type=Path)
    args=p.parse_args()
    args.output.mkdir(parents=True,exist_ok=False)
    source=EVIDENCE/'retail-holdout.json'
    assert digest(source)==json.loads((EVIDENCE/'holdout-freeze.json').read_text())['sha256']
    fingerprint={'args':sys.argv,'source_sha256':digest(Path(__file__)),'fixture_sha256':digest(source),
                 'binary_sha256':digest(args.relaydb),'sdk_sha256':digest(ROOT/'sdks/python/relaydb/__init__.py'),
                 'backend':args.backend,'repeats':args.repeats,'methods':METHODS,'machine':platform.uname()._asdict(),
                 'start':datetime.now(timezone.utc).isoformat()}
    (args.output/'configuration.json').write_text(json.dumps(fingerprint,indent=2)+'\n')
    data=json.loads(source.read_text())
    asyncio.run(evaluate(args,data))
    summarize(args.output,len(data['cases']),args.repeats)
    print(f"{args.backend} completed {len(data['cases'])} cases, {len(METHODS)} methods, {args.repeats} repeats",flush=True)

if __name__=='__main__':
    main()
