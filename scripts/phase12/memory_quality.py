"""Measure five equivalent-eligibility memory profiles through the live runtime."""
import argparse
import asyncio
import json
from pathlib import Path
import random
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'phase11'))
from runtime import Paced, database, sha

AT = 1000
LIMIT = 3
FAMILIES = ('positive', 'negative', 'temporary', 'correction', 'forgotten', 'conflict',
            'ambiguous', 'project_change', 'missing')
TOPICS = ('ceramic housing', 'bounded backfill', 'industrial battery', 'decimal rounding',
          'noisy fan', 'passive adapter', 'network guard', 'window join', 'durable receipt')
MODEL = {'model': 'heldout-synthetic', 'version': '1'}
SCHEMA = 'phase12-memory-quality-v2'
PROFILES = ('history', 'vector', 'graph', 'temporal', 'unified')


def compact(value):
    return json.dumps(value, separators=(',', ':'), ensure_ascii=False).encode('utf-8')


def write(out, **value):
    print(compact(value).decode('utf-8'), file=out, flush=True)


def graph_records(response):
    assert response['data']['kind'] == 'paths'
    records = []
    for path in response['data']['paths']:
        edge, = path['edges']
        records.append({'id': path['nodes'][-1], 'version': edge['properties']['memory_version'],
                        'ref': edge['edge']['fact']['evidence']})
    return records


def fixture(case, family, topic, rng):
    subject = 'policy-' + case
    category = 'procedural' if family == 'project_change' else 'preference'
    axis = [1.0] + [0.0] * 7
    def row(id_, text, vector, **changes):
        input_ = dict(category=category, subject=subject, key=id_, text=text,
                      properties={'audience':'production'}, related_entities=['anchor'],
                      valid_from_ms=1, source={'kind':'user','reference':f'{case}-{id_}-v1'},
                      embedding={**MODEL, 'values':vector})
        return dict(id=id_, version=1, input={**input_, **changes})
    remembered = [
        row('decoy', 'A distracting record about routine rotation.', axis),
        row('other', 'Another workspace uses ' + topic, axis, subject='other-workspace'),
        row('staging', 'Staging uses ' + topic, axis, properties={'audience':'test'}),
    ]
    gold = []
    if family != 'missing':
        current = row('current', 'Use ' + topic + ' in this project.',
                      [.8, rng.uniform(.2,.35)] + [0.] * 6, key='decision', polarity='positive')
        remembered.append(current)
        gold.append('current')
    if family in ('negative', 'conflict', 'project_change'):
        remembered.append(row('exclusion', 'Exclude the incompatible ' + topic + ' alternative.',
                              [.45,.65] + [0.] * 6, polarity='negative',
                              key='decision' if family == 'conflict' else 'exclusion',
                              classification='inferred' if family == 'conflict' else 'explicit'))
        gold.append('exclusion')
    if family == 'temporary':
        remembered.append(row('expired', 'The temporary rule was ' + topic, axis, valid_until_ms=AT))
    if family == 'forgotten':
        remembered.append(row('erased', 'Discarded decision ' + topic, axis))
    revision = None
    if family in ('correction', 'project_change'):
        revision = dict(current['input'], text='The amended decision uses ' + topic + ' with the new limit.',
                        valid_from_ms=AT, classification='correction',
                        source={'kind':'user','reference':f'{case}-current-v2'})
    filters = dict(subject=subject if family != 'missing' else 'unknown', category=category,
                   properties={'audience':'production'}, valid_at_ms=AT)
    return remembered, revision, gold, filters, {**MODEL, 'values':axis}


async def trial(paced, case, family, topic, rng, out):
    client = paced.client
    rows, revision, gold, filters, embedding = fixture(case, family, topic, rng)
    collection = 'memory-' + case
    originals = {r['id']:r for r in rows}
    current = originals.copy()
    async def memory(request):
        return await paced.call(client.persistent_memory, collection, request)
    for row in rows:
        await memory({'op':'remember','id':row['id'],'mutation_id':'create-' + row['id'],'input':row['input']})
    if revision:
        await memory({'op':'supersede' if family == 'project_change' else 'correct', 'id':'current',
                      'mutation_id':'replace','expected_version':1,'input':revision})
        current['current'] = dict(id='current',version=2,input=revision)
    if family == 'forgotten':
        await memory({'op':'forget','id':'erased','mutation_id':'forget','expected_version':1})
        del current['erased']
    allowed = {}
    excluded = {id_: 'forgotten' for id_ in originals.keys() - current.keys()}
    for id_, row in current.items():
        value = row['input']
        if (value['subject'] != filters['subject'] or value['category'] != filters['category']
                or value['properties'] != filters['properties']):
            excluded[id_] = 'scope'
        elif not value['valid_from_ms'] <= AT < value.get('valid_until_ms', AT + 1):
            excluded[id_] = 'valid_time'
        else:
            allowed[id_] = {'version': row['version'], 'ref': value['source']['reference']}
    assert set(gold) <= allowed.keys()
    expected_conflicts = [{'subject': filters['subject'], 'category': filters['category'],
                           'key': 'decision', 'preferred_id': 'current', 'competing_ids': ['exclusion']}
                          ] if family == 'conflict' else []
    write(out, kind='case', case=case, family=family, allowed=allowed, excluded=excluded,
          gold=gold, expected_conflicts=expected_conflicts, filters=filters)
    voice = (await paced.call(client.command, {'op':'voice_open','session_id':case,'conversation_id':case,
                                              'ttl_seconds':3600}))['fence']
    for index,row in enumerate([*rows, *([current['current']] if revision else [])]):
        transcript = json.dumps({'id':row['id'],'version':row['version'],'text':row['input']['text']})
        await paced.call(client.command, {'op':'voice_commit','fence':voice,
                                         'turn':{'transcript':transcript,'generated':'Recorded.'}})
        voice = await paced.call(client.command, {'op':'voice_advance','fence':voice,'request_id':f'advance-{index}'})
    def fact(reference, valid_from=1, valid_until=None):
        return {'valid_from':valid_from,'valid_until':valid_until,'evidence':reference,'inferred':False}
    def node(id_, f):
        return {'op':'put_node','value':{'node':{'id':id_,'properties':{},'fact':f},'labels':['MemoryEvidence']}}
    mutations = [node('anchor',fact(case))]
    for id_,row in current.items():
        f = fact(row['input']['source']['reference'],row['input']['valid_from_ms'],row['input'].get('valid_until_ms'))
        mutations.extend([node(id_,f),{'op':'put_edge','value':{'edge':{'id':'link-'+id_, 'from':'anchor',
                           'to':id_,'relationship':'RELATES_TO','fact':f},
                           'properties':{'memory_version':row['version']},'confidence':None}}])
    await paced.wait()
    await client.graph_transact(collection,mutations,idempotency_key='graph-authored-' + case)
    async def graph():
        return await client.graph_query(collection, {'valid_at':AT,'operation':{'op':'neighbors','start':'anchor',
                                      'step':{'direction':'outgoing','relationship':'RELATES_TO'},'limit':12}})
    for profile in PROFILES:
        await paced.wait()
        start = time.perf_counter_ns()
        conflicts = []
        graph_guard = None
        guard_response = None
        complete = None
        lexical_plan = None
        if profile == 'history':
            response = await client.command({'op':'voice_manage','request':{'action':'context','session_id':case,'budget_bytes':8192}})
            assert response['kind'] == 'context'
            turns = [json.loads(item['transcript']) for item in response['data']['turns']]
            upstream = [{'id': turn['id'], 'version': turn['version'], 'ref': None}
                        for turn in turns]
            results = [record for record in upstream if record['id'] in allowed
                       and record['version'] == allowed[record['id']]['version']][:LIMIT]
        elif profile == 'graph':
            response = await graph()
            upstream = graph_records(response)
            results = [record for record in upstream if record['id'] in allowed
                       and record['version'] == allowed[record['id']]['version']][:LIMIT]
        else:
            query = dict(filters,limit=LIMIT,max_bytes=16384,max_tokens=8192,timeout_ms=500)
            if profile == 'vector':
                query['embedding'] = embedding
            if profile == 'unified':
                guard_response = await graph()
                graph_guard = graph_records(guard_response)
                query.update(text=topic,embedding=embedding)
            response = await client.persistent_memory(collection, {'op':'recall','query':query})
            assert response['kind'] == 'context'
            upstream = [{'id': r['id'], 'version': r['version'], 'ref': r['source'].get('reference')}
                        for r in response['records']]
            results = upstream
            if graph_guard is not None:
                scoped = {(record['id'], record['version']) for record in graph_guard}
                results = [record for record in upstream if (record['id'], record['version']) in scoped]
            conflicts = response['conflicts']
            complete = response['complete']
            lexical_plan = response['lexical_plan']
        elapsed = time.perf_counter_ns() - start
        size = len(compact(response))
        write(out, kind='query', case=case, family=family, profile=profile, elapsed_ns=elapsed,
              upstream=upstream, records=results, conflicts=conflicts, graph_guard=graph_guard,
              context_bytes=size, application_response_bytes=size + (len(compact(guard_response))
                                                                      if guard_response else 0),
              complete=complete, lexical_plan=lexical_plan)


async def run(a):
    with a.output.open('x') as out, database(a.relaydb,a.backend) as db, db.running():
        write(out, kind='configuration', schema=SCHEMA, backend=a.backend, binary_sha256=sha(a.relaydb),
              driver_sha256=sha(Path(__file__)), cases=a.cases, seed=a.seed, limit=LIMIT, profiles=PROFILES,
              families=FAMILIES, request_interval_ms=18, shards=4, readers_per_shard=1)
        rng = random.Random(a.seed)
        paced = Paced(db.clients['bench'], interval=.018)
        for i in range(a.cases):
            await trial(paced,f'case-{i:02}',FAMILIES[i % len(FAMILIES)],rng.choice(TOPICS),rng,out)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output',type=Path)
    parser.add_argument('--relaydb',type=Path,required=True)
    parser.add_argument('--backend',choices=('sqlite','native'),required=True)
    parser.add_argument('--cases',type=int,default=45)
    parser.add_argument('--seed',type=int,default=982027)
    args = parser.parse_args()
    if args.cases < 1:
        parser.error('--cases must be positive')
    asyncio.run(run(args))


if __name__ == '__main__':
    main()
