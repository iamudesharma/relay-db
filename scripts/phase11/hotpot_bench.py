"""Evaluate attributed evidence with independent HotpotQA labels."""
import argparse
import asyncio
from collections import defaultdict
import json
from math import log2
from pathlib import Path
import platform
import time

from runtime import Paced, database, sha, upload

MODEL = {'model': 'multilingual-e5-small', 'model_version': '614241f6', 'dimensions': 384}
MODES = ('structured', 'bm25', 'vector', 'graph', 'graph_vector', 'hybrid')
K = 3


def write(out, value):
    print(json.dumps(value, ensure_ascii=True, separators=(',', ':')), file=out, flush=True)


def percentile(values, p):
    return sorted(values)[max(0, (len(values) * p + 99) // 100 - 1)] if values else None


def evaluate(case, matches):
    articles = {a['source_id']: a for a in case['articles']}
    ids = [e['source_id'] for e in matches]
    assert len(ids) == len(set(ids))
    text = {}
    for evidence in matches:
        source = evidence['source_id']
        assert evidence['version'] == 1 and evidence['locator'].endswith('/' + source)
        assert evidence['quote'] in articles[source]['text'] and evidence['quote'].strip()
        text[source] = evidence['quote']
    gold = {source for source, _ in case['gold']}
    hit = [u in gold for u in ids]
    exact = sum(articles[source]['sentences'][offset].strip() in text.get(source, '')
                for source, offset in case['gold'])
    return {'record_ids': ids, 'chunk_ids': [e['chunk_id'] for e in matches], 'recall': sum(hit)/len(gold),
            'precision': sum(hit)/K, 'mrr': next((1/(i+1) for i, yes in enumerate(hit) if yes), 0),
            'ndcg': sum(1/log2(i+2) for i, yes in enumerate(hit) if yes) /
                    sum(1/log2(i+2) for i in range(min(K, len(gold)))),
            'supporting_sentence_recall': exact/len(case['gold']), 'supporting_sentences': len(case['gold']),
            'evidence_precision': sum(hit)/max(1, len(ids)), 'unsupported_evidence': 0}


async def trial(paced, case, out):
    collection = 'hotpot-' + case['id']
    definition = dict(MODEL, source='nodes', max_records=64, max_index_bytes=4 << 20)
    await paced.graph(collection, 'configure', definition=definition)
    for article in case['articles']:
        source = article['source_id']
        links = [{'from': source, 'to': target, 'relationship': 'REFERS_TO', 'valid_from': 0,
                  'classification': 'inferred'} for target in article['mentions']]
        data = {'text': article['text'], 'embedding': article['embedding'], 'identifiers': [source],
                'entities': [source], 'relationships': links}
        await upload(paced, collection, source, [data], title=article['title'],
                     locator=f"hotpotqa/validation/{case['id']}/{source}")
    build = await paced.search(collection, 'rebuild')
    assert build['state']['ready']
    v = {k: value for k, value in MODEL.items() if k != 'dimensions'}
    v['embedding'] = case['embedding']
    v['distance'] = 'cosine'
    text = {'text': case['question'], 'mode': 'terms'}
    anchors = case['anchors']
    graph = {'mode': 'graph', 'entities': anchors, 'depth': 2}

    async def context(retrieval, records=K, expansion=None):
        limits = {'max_records': records, 'max_bytes': 65536, 'max_tokens': 8192, 'timeout_ms': 500}
        query = {'valid_at': 0, 'retrieval': retrieval, 'limits': limits}
        if expansion:
            query['expansion'] = expansion
        await paced.wait()
        began = time.perf_counter_ns()
        result = await paced.client.graphrag(collection, {'op': 'context', 'query': query})
        return result, time.perf_counter_ns() - began

    if anchors:
        candidates, candidate_ns = await context(graph, 10)
        graph_ids = [e['chunk_id'] for e in candidates['evidence']]
    else:
        graph_ids, candidate_ns = [], 0
    requests = [
        ('structured', {'mode': 'structured', 'filter': {'properties': {'source_id': anchors[0] if anchors else 'unresolved'}}}, None),
        ('bm25', {'mode': 'lexical', 'text': text}, None),
        ('vector', {'mode': 'vector', 'mode_hint': 'exact', 'vector': v}, None),
        ('graph', graph, None),
        ('graph_vector', {'mode': 'vector', 'mode_hint': 'exact', 'vector': v, 'filter': {'ids': graph_ids}}, None),
        ('hybrid', {'mode': 'hybrid', 'mode_hint': 'exact', 'vector': v, 'text': text},
         {'entities': anchors, 'depth': 2} if anchors else None),
    ]
    for mode, retrieval, expansion in requests:
        if mode == 'graph' and not anchors:
            write(out, {'kind': 'query', 'case': case['id'], 'profile': mode, 'available': False,
                        **evaluate(case, [])})
            continue
        # Collect the authorized response, then use the independently supplied labels.
        result, ns = await context(retrieval, expansion=expansion)
        evidence = result['evidence']
        if mode == 'graph_vector':
            assert all(row['chunk_id'] in graph_ids for row in evidence)
        write(out, {'kind': 'query', 'case': case['id'], 'profile': mode, 'available': True,
                    'elapsed_ns': ns, 'candidate_expansion_ns': candidate_ns if mode == 'graph_vector' else 0,
                    'plan': result['plan'], 'paths': len(result['paths']), 'anchors': len(anchors),
                    'watermark': result['watermark'], 'complete': result['complete'],
                    'estimated_tokens': result['estimated_tokens'], **evaluate(case, evidence)})
    await paced.search(collection, 'release')


def summarize(path):
    groups = defaultdict(list)
    for line in path.read_text().splitlines():
        row = json.loads(line)
        if row['kind'] == 'query':
            groups[row['profile']].append(row)
    assert set(groups) == set(MODES)
    return {profile: {'cases': len(rows), 'available': sum(r['available'] for r in rows),
                      **{key: sum(r[key] for r in rows)/len(rows)
                         for key in ('recall', 'precision', 'mrr', 'ndcg', 'supporting_sentence_recall', 'evidence_precision')},
                      'latency_p95_ms': percentile([(r['elapsed_ns'] + r['candidate_expansion_ns'])/1e6
                                                   for r in rows if r['available']], 95),
                      'returned_evidence': sum(len(r['record_ids']) for r in rows),
                      'unsupported_evidence': sum(r['unsupported_evidence'] for r in rows),
                      'incomplete': sum(not r.get('complete', False) for r in rows)}
            for profile, rows in groups.items()}


async def run(a):
    data = [json.loads(line) for line in a.prepared.read_text().splitlines()]
    if a.cases:
        data = data[:a.cases]
    a.output.mkdir(parents=True, exist_ok=False)
    raw = a.output / 'requests.jsonl'
    with raw.open('x') as out, database(a.relaydb, a.backend) as db, db.running():
        write(out, {'kind': 'configuration', 'backend': a.backend, 'platform': platform.platform(),
                    'executable_sha256': sha(a.relaydb), 'corpus_sha256': sha(a.prepared),
                    'cases': [r['id'] for r in data], 'k': K, 'shards': 4, 'readers_per_shard': 1})
        paced = Paced(db.clients['bench'])
        for case in data:
            await trial(paced, case, out)
    summary = summarize(raw)
    (a.output/'summary.json').write_text(json.dumps(summary, indent=2)+'\n')


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('prepared', type=Path)
    p.add_argument('output', type=Path)
    p.add_argument('--relaydb', type=Path, required=True)
    p.add_argument('--backend', choices=['sqlite', 'native'], required=True)
    p.add_argument('--cases', type=int, help='short smoke only')
    asyncio.run(run(p.parse_args()))


if __name__ == '__main__':
    main()
