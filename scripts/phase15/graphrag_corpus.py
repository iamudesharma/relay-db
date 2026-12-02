"""Scale frozen English HotpotQA labels to one shared GraphRAG collection."""

import argparse
import asyncio
from collections import Counter
from hashlib import sha256
import json
from math import log2
from pathlib import Path
import platform
import sys
from time import perf_counter_ns

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'phase11'))
from hotpot_bench import K, MODEL, percentile, write
from runtime import Paced, database, sha, upload
from relaydb import ProtocolError

COLLECTION = 'shared-hotpot'
MODES = ('bm25', 'vector', 'hybrid')


def shared_sources(cases):
    catalog = {}
    for case in cases:
        for article in case['articles']:
            source = article['source_id']
            prior = catalog.get(source)
            if prior is None:
                catalog[source] = dict(article, mentions=set(article['mentions']), version=1,
                                       locator=f"hotpotqa/validation/shared/{source}/v1")
            else:
                assert all(prior[key] == article[key] for key in ('title', 'text', 'embedding'))
                prior['mentions'].update(article['mentions'])
    return catalog


def chunk(article, mentions):
    source = article['source_id']
    return dict(text=article['text'], embedding=article['embedding'], identifiers=[source],
                entities=[source], relationships=[
                    {'from': source, 'to': target, 'relationship': 'REFERS_TO', 'valid_from': 0,
                     'classification': 'inferred'} for target in sorted(mentions)
                ])


def verify_quotes(evidence, catalog):
    references = []
    for item in evidence:
        source = item['source_id']
        entry = catalog[source]
        quote = item['quote']
        assert item['version'] == entry['version'] and item['locator'] == entry['locator']
        assert quote.strip() and quote in entry['text']
        references.append({'source_id': source, 'version': item['version'], 'chunk_id': item['chunk_id'],
                           'quote_sha256': sha256(quote.encode()).hexdigest()})
    return references


def evaluate(case, reply, catalog):
    evidence = reply['evidence']
    references = verify_quotes(evidence, catalog)
    source_ids = [item['source_id'] for item in references]
    assert len(set(source_ids)) == len(source_ids)
    gold = {source for source, _ in case['gold']}
    hits = [source in gold for source in source_ids]
    quotes = {item['source_id']: item['quote'] for item in evidence}
    supporting = sum(catalog[source]['sentences'][i].strip() in quotes.get(source, '')
                     for source, i in case['gold'])
    return dict(recall=sum(hits)/len(gold), precision=sum(hits)/K,
                mrr=next((1/(i+1) for i, yes in enumerate(hits) if yes), 0),
                ndcg=sum(1/log2(i+2) for i, yes in enumerate(hits) if yes) /
                     sum(1/log2(i+2) for i in range(min(K, len(gold)))),
                supporting_sentence_recall=supporting/len(case['gold']),
                evidence_precision=sum(hits)/max(1, len(hits)), evidence=references)


def context_query(retrieval, expansion=None):
    query = {'valid_at': 0, 'retrieval': retrieval,
             'limits': {'max_records': K, 'max_bytes': 65536, 'max_tokens': 8192, 'timeout_ms': 500}}
    if expansion:
        query['expansion'] = expansion
    return query


async def query_cases(paced, cases, catalog, out):
    for index, case in enumerate(cases):
        vector = {k: value for k, value in MODEL.items() if k != 'dimensions'}
        vector.update(embedding=case['embedding'], distance='cosine')
        text = {'text': case['question'], 'mode': 'terms'}
        modes = {
            'bm25': ({'mode': 'lexical', 'text': text}, None),
            'vector': ({'mode': 'vector', 'mode_hint': 'exact', 'vector': vector}, None),
            'hybrid': ({'mode': 'hybrid', 'mode_hint': 'exact', 'vector': vector, 'text': text},
                       {'entities': case['anchors'], 'depth': 2} if case['anchors'] else None),
        }
        ordered = MODES[index % len(MODES):] + MODES[:index % len(MODES)]
        for mode in ordered:
            await paced.wait()
            began = perf_counter_ns()
            try:
                reply = await paced.client.graphrag(COLLECTION, {
                    'op': 'context', 'query': context_query(*modes[mode]),
                })
            except ProtocolError as error:
                write(out, {'kind': 'query', 'case': case['id'], 'profile': mode, 'error': error.code,
                            'reason': error.reason, 'elapsed_ns': perf_counter_ns() - began})
                continue
            elapsed = perf_counter_ns() - began
            write(out, dict(kind='query', case=case['id'], profile=mode, elapsed_ns=elapsed,
                            plan=reply['plan'], complete=reply['complete'], approximate=reply['approximate'],
                            eligible=reply['eligible'], limitations=reply['limitations'],
                            paths=len(reply['paths']), **evaluate(case, reply, catalog)))


async def verify_revision(paced, out, stage, source, embedding, expected, cold=False):
    properties = {'source_id': source}
    vector = {k: value for k, value in MODEL.items() if k != 'dimensions'}
    vector.update(embedding=embedding, distance='cosine')
    modes = {
        'identifier': {'mode': 'identifier', 'id': source},
        'structured': {'mode': 'structured', 'filter': {'properties': properties}},
        'vector': {'mode': 'vector', 'mode_hint': 'exact', 'vector': vector, 'filter': {'equal': properties}},
    }
    for mode, retrieval in modes.items():
        try:
            reply = await paced.graph(COLLECTION, 'context', query=context_query(retrieval))
        except ProtocolError as error:
            if cold and mode == 'identifier' and error.code == 'OVERLOADED':
                write(out, dict(kind='revision_check', stage=stage, profile=mode, source_id=source,
                                error=error.code, reason=error.reason))
                continue
            raise
        evidence = reply['evidence']
        if expected is None:
            assert not evidence, (stage, mode, [item['version'] for item in evidence])
        else:
            assert len(evidence) == 1 and evidence[0]['source_id'] == source
            assert evidence[0]['quote'] == expected['text']
        references = verify_quotes(evidence, {source: expected} if expected else {})
        write(out, dict(kind='revision_check', stage=stage, profile=mode, source_id=source,
                        plan=reply['plan'], complete=reply['complete'], evidence=references))


async def concurrent_update(paced, out, operation, source, previous, replacement=None, **params):
    task = asyncio.create_task(paced.graph(COLLECTION, operation, **params))
    query = context_query({'mode': 'structured', 'filter': {'properties': {'source_id': source}}})
    allowed = {entry['version']: entry for entry in (previous, replacement) if entry}
    try:
        while not task.done():
            began = perf_counter_ns()
            try:
                reply = await paced.client.graphrag(COLLECTION, {'op': 'context', 'query': query})
            except ProtocolError as error:
                write(out, dict(kind='overlap', operation=operation, elapsed_ns=perf_counter_ns()-began,
                                error=error.code, reason=error.reason))
            else:
                elapsed = perf_counter_ns() - began
                evidence = reply['evidence']
                assert len(evidence) <= 1
                if evidence:
                    version = evidence[0]['version']
                    assert evidence[0]['source_id'] == source and version in allowed
                    verified = verify_quotes(evidence, {source: allowed[version]})
                else:
                    assert operation == 'delete' or not reply['complete']
                    verified = []
                write(out, dict(kind='overlap', operation=operation, elapsed_ns=elapsed,
                                complete=reply['complete'], evidence=verified))
            await asyncio.sleep(0.015)
    finally:
        await task


async def exercise_revisions(paced, cases, catalog, out):
    source = next(iter(sorted({source for case in cases for source, _ in case['gold']})))
    old = catalog[source]
    embedding = old['embedding']
    new = dict(old, text='The current revision withdraws the earlier supporting claim.',
               locator=f'hotpotqa/validation/shared/{source}/v2', version=2)
    job = {'source_id': source, 'job_id': 'correct-' + source}
    await verify_revision(paced, out, 'original', source, embedding, old)
    await paced.graph(COLLECTION, 'begin', **job, version=2, parts=1, title=new['title'], locator=new['locator'])
    await paced.graph(COLLECTION, 'stage', **job, part=0, data=chunk(new, ()))
    await verify_revision(paced, out, 'replacement_staged', source, embedding, old)
    await concurrent_update(paced, out, 'publish', source, old, new, **job)
    await verify_revision(paced, out, 'replacement_published', source, embedding, new)
    await paced.search(COLLECTION, 'rebuild')
    await verify_revision(paced, out, 'replacement_rebuilt', source, embedding, new)
    await concurrent_update(paced, out, 'delete', source, new, source_id=source, version=2)
    await verify_revision(paced, out, 'deleted', source, embedding, None)
    await paced.search(COLLECTION, 'rebuild')
    await verify_revision(paced, out, 'deleted_rebuilt', source, embedding, None)
    return source


def summarize(path, isolated):
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    metadata = next(row for row in rows if row['kind'] == 'configuration')
    reference = [json.loads(line) for line in isolated.read_text().splitlines()]
    assert next(row for row in reference if row['kind'] == 'configuration')['corpus_sha256'] == metadata['corpus_sha256']
    chosen = set(metadata['case_ids'])
    result = {}
    for mode in MODES:
        all_rows = [row for row in rows if row.get('profile') == mode and row['kind'] == 'query']
        successes = [row for row in all_rows if 'error' not in row]
        original = [row for row in reference if row.get('profile') == mode and row['kind'] == 'query' and row['case'] in chosen]
        assert len(all_rows) == len(original) == len(chosen)
        result[mode] = dict(cases=len(all_rows), successes=len(successes),
                            failures=dict(Counter(row['error'] for row in all_rows if 'error' in row)),
                            incomplete=sum(not row['complete'] for row in successes),
                            p95_ms=percentile([row['elapsed_ns']/1e6 for row in successes], 95),
                            verified_quotations=sum(len(row['evidence']) for row in successes))
        for metric in ('recall', 'precision', 'mrr', 'ndcg', 'supporting_sentence_recall', 'evidence_precision'):
            result[mode][metric] = sum(row[metric] for row in successes)/len(all_rows)
            result[mode]['isolated_' + metric] = sum(row[metric] for row in original)/len(original)
    revisions = [row for row in rows if row['kind'] == 'revision_check']
    overlaps = [row for row in rows if row['kind'] == 'overlap']
    return {'profiles': result, 'revision_checks': len(revisions),
            'revision_refusals': [row for row in revisions if 'error' in row],
            'overlap_checks': len(overlaps), 'overlap_refusals': [row for row in overlaps if 'error' in row],
            'phase11_isolated_capture_sha256': sha(isolated), 'request_capture_sha256': sha(path)}


async def run(args):
    cases = [json.loads(line) for line in args.corpus.read_text().splitlines()]
    if args.cases:
        cases = cases[:args.cases]
    catalog = shared_sources(cases)
    args.output.mkdir(parents=True, exist_ok=False)
    raw = args.output / 'requests.jsonl'
    with raw.open('x') as out, database(args.binary, args.backend) as db:
        write(out, dict(kind='configuration', backend=args.backend, platform=platform.platform(),
                        host='shared development host', executable_sha256=sha(args.binary),
                        driver_sha256=sha(Path(__file__)), corpus_sha256=sha(args.corpus),
                        case_ids=[case['id'] for case in cases], sources=len(catalog),
                        labeled_support_sources=len({source for case in cases for source, _ in case['gold']}),
                        source_assignments=sum(len(case['articles']) for case in cases),
                        k=K, shards=4, readers_per_shard=1))
        with db.running():
            paced = Paced(db.clients['bench'])
            # Account for both chunks and entity anchors. An in-place rebuild reserves a second index.
            definition = dict(MODEL, source='nodes', max_records=len(catalog) * 2 + 64,
                              max_index_bytes=48 << 20)
            await paced.graph(COLLECTION, 'configure', definition=definition)
            for source, article in sorted(catalog.items()):
                state = await upload(paced, COLLECTION, source, [chunk(article, article['mentions'])],
                                     title=article['title'], locator=article['locator'])
                assert state['version'] == 1
                write(out, dict(kind='publication', source_id=source, version=state['version']))
            started = perf_counter_ns()
            index = await paced.search(COLLECTION, 'rebuild')
            write(out, dict(kind='index', elapsed_ns=perf_counter_ns() - started, state=index['state']))
            assert index['state']['ready']
            await query_cases(paced, cases, catalog, out)
            source = await exercise_revisions(paced, cases, catalog, out)
        with db.running():
            paced = Paced(db.clients['bench'])
            embedding = catalog[source]['embedding']
            await verify_revision(paced, out, 'deleted_cold_reopen', source, embedding, None, cold=True)
            await paced.search(COLLECTION, 'rebuild')
            await verify_revision(paced, out, 'deleted_rebuilt_reopen', source, embedding, None)
    summary = summarize(raw, args.isolated)
    (args.output / 'summary.json').write_text(json.dumps(summary, indent=2) + '\n')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('corpus', type=Path)
    parser.add_argument('isolated', type=Path)
    parser.add_argument('output', type=Path)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--backend', choices=('sqlite', 'native'), required=True)
    parser.add_argument('--cases', type=int)
    asyncio.run(run(parser.parse_args()))
