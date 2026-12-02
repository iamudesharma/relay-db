"""Measure hybrid ranking on development questions separate from the frozen HotpotQA cases."""
import argparse
import asyncio
from collections import defaultdict
import hashlib
import json
from pathlib import Path
import platform
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'phase11'))
from hotpot_bench import K, MODEL, evaluate, percentile, write
from runtime import Paced, database, sha, upload


DEV_SALT = 'relaydb-phase10.2-hybrid-development-v1/'
WINDOWS = (3, 5, 8, 16)
TEXT_WEIGHTS = (0.25, 0.5, 1.0, 2.0)
FUSIONS = ('rrf', 'normalized')


def lines(path):
    with path.open() as data:
        for line in data:
            yield json.loads(line)


def save(path, value):
    path.write_text(json.dumps(value, indent=2) + '\n')


def prepare(args):
    from prepare_hotpot import MODEL as MODEL_NAME, REVISION, choose, encoder, prepare as fixture
    import onnxruntime
    import pyarrow
    import tokenizers

    pyarrow.set_cpu_count(1)
    pyarrow.set_io_thread_count(1)
    heldout_ids = set(json.loads(args.holdout.read_text())['selected_ids'])
    ordered = sorted(
        (row for row in choose(args.dataset, 2**31) if row['id'] not in heldout_ids),
        key=lambda row: hashlib.sha256((DEV_SALT + row['id']).encode()).digest(),
    )
    selected = ordered[:args.cases]
    assert len(selected) == args.cases
    selected_ids = [row['id'] for row in selected]
    assert len(set(selected_ids)) == args.cases and set(selected_ids).isdisjoint(heldout_ids)
    began = time.perf_counter()
    encode = encoder(args.model, args.tokenizer)
    with args.prepared.open('x') as out:
        for row in selected:
            case = fixture(row)
            case['embedding'] = encode(['query: ' + row['question']])[0]
            values = encode(['passage: ' + article['text'] for article in case['articles']])
            for article, embedding in zip(case['articles'], values, strict=True):
                article['embedding'] = embedding
            write(out, case)
    save(args.manifest, {
        'purpose': 'development only', 'salt': DEV_SALT, 'selected_ids': selected_ids,
        'excluded_holdout_cases': len(heldout_ids), 'model': MODEL_NAME, 'revision': REVISION,
        'packages': {'onnxruntime': onnxruntime.__version__, 'pyarrow': pyarrow.__version__,
                     'tokenizers': tokenizers.__version__},
        'seconds_including_model_load': time.perf_counter() - began,
        'sha256': {path.name: sha(path) for path in (args.dataset, args.model, args.tokenizer,
                                                      args.holdout, args.prepared, Path(__file__))},
    })


async def seed(paced, case):
    collection = 'hotpot-' + case['id']
    definition = dict(MODEL, source='nodes', max_records=64, max_index_bytes=4 << 20)
    await paced.graph(collection, 'configure', definition=definition)
    sources = {}
    for article in case['articles']:
        source = article['source_id']
        links = [{'from': source, 'to': target, 'relationship': 'REFERS_TO', 'valid_from': 0,
                  'classification': 'inferred'} for target in article['mentions']]
        data = {'text': article['text'], 'embedding': article['embedding'], 'identifiers': [source],
                'entities': [source], 'relationships': links}
        result = await upload(paced, collection, source, [data], title=article['title'],
                              locator=f"hotpotqa/validation/{case['id']}/{source}")
        chunk, = result['chunk_ids']
        sources[chunk] = source
    assert len(sources) == len(case['articles'])
    assert (await paced.search(collection, 'rebuild'))['state']['ready']
    return collection, sources


def ranked(response, sources):
    assert not response['approximate']
    fields = ('score', 'vector_rank', 'vector_score', 'text_rank', 'text_score')
    return [{'source_id': sources[hit['id']], 'chunk_id': hit['id'],
             **{key: hit[key] for key in fields}} for hit in response['hits']]


async def trial(paced, case, out, selected):
    collection, sources = await seed(paced, case)
    text = {'text': case['question'], 'mode': 'terms'}
    vector = {'model': MODEL['model'], 'model_version': MODEL['model_version'],
              'embedding': case['embedding'], 'distance': 'cosine'}
    stamp = None

    async def search(profile, **fields):
        nonlocal stamp
        query = {'valid_at': 0, 'mode': 'exact', 'rank_window': 16, 'limit': 10,
                 'filter': {'labels': ['KnowledgeChunk']}, 'timeout_ms': 500, **fields}
        await paced.wait()
        began = time.perf_counter_ns()
        result = await paced.client.search(collection, {'op': 'query', 'query': query})
        elapsed = time.perf_counter_ns() - began
        stamp = stamp or result['watermark']
        assert stamp == result['watermark']
        hits = ranked(result, sources)
        write(out, {'kind': 'ranking', 'case': case['id'], 'profile': profile, 'hits': hits,
                    'elapsed_ns': elapsed, 'plan': result['plan'], 'details': result['plan_details'],
                    'watermark': stamp, 'incomplete': result['incomplete']})
        return hits

    text_hits = await search('text', text=text)
    vector_hits = await search('vector', vector=vector)
    for fusion in FUSIONS:
        profile = {'fusion': fusion, 'text_weight': 1.0, 'rank_window': 16}
        combined = await search(f'control_{fusion}', text=text, vector=vector, **profile)
        assert combine(vector_hits, text_hits, profile) == [hit['chunk_id'] for hit in combined]
    if selected:
        reference = {'fusion': 'rrf', 'text_weight': 1.0, 'rank_window': 16}
        for name, config in (('matched_reference', reference), ('selected', selected)):
            combined = await search(name, text=text, vector=vector, limit=K, **config)
            assert combine(vector_hits, text_hits, config)[:K] == [hit['chunk_id'] for hit in combined]
        admitted = sorted(sources)[::3][:K]
        filtered = await search('selected_hard_filter', text=text, vector=vector, limit=K,
                                filter={'ids': admitted, 'labels': ['KnowledgeChunk']},
                                require_complete=True, **selected)
        assert {hit['chunk_id'] for hit in filtered} == set(admitted)

    async def context(profile, retrieved, expansion=None):
        limits = {'max_records': K, 'max_bytes': 65536, 'max_tokens': 8192, 'timeout_ms': 500}
        query = {'valid_at': 0, 'retrieval': retrieved, 'limits': limits}
        if expansion:
            query['expansion'] = expansion
        await paced.wait()
        began = time.perf_counter_ns()
        result = await paced.client.graphrag(collection, {'op': 'context', 'query': query})
        elapsed = time.perf_counter_ns() - began
        evidence = result['evidence']
        assert not result['approximate'] and result['watermark'] == stamp
        write(out, {'kind': 'context', 'case': case['id'], 'profile': profile,
                    'elapsed_ns': elapsed, 'plan': result['plan'], 'details': result['plan_details'],
                    'paths': len(result['paths']), 'limitations': result['limitations'],
                    'estimated_tokens': result['estimated_tokens'], 'complete': result['complete'],
                    'rank_evidence': [e['ranking'] for e in evidence], **evaluate(case, evidence)})

    retrieval = {'mode': 'hybrid', 'mode_hint': 'exact', 'text': text, 'vector': vector}
    await context('context_vector', {'mode': 'vector', 'mode_hint': 'exact', 'vector': vector})
    await context('context_rrf', retrieval)
    await context('context_normalized', dict(retrieval, fusion='normalized'))
    if case['anchors']:
        await context('context_expansion', retrieval, {'entities': case['anchors'], 'depth': 2})
    await paced.search(collection, 'release')


async def capture(args):
    cases = list(lines(args.prepared))
    selected = json.loads(args.selected.read_text())['selected'] if args.selected else None
    raw = args.output
    with raw.open('x') as out, database(args.relaydb, args.backend) as db, db.running():
        write(out, {'kind': 'configuration', 'backend': args.backend,
                    'binary_sha256': sha(args.relaydb), 'fixture_sha256': sha(args.prepared),
                    'driver_sha256': sha(Path(__file__)), 'cases': [case['id'] for case in cases],
                    'selected': selected, 'shards': 4, 'readers_per_shard': 1,
                    'platform': platform.platform()})
        paced = Paced(db.clients['bench'])
        for case in cases:
            await trial(paced, case, out, selected)


def combine(vector, text, profile):
    scores = defaultdict(float)
    for hits, weight in ((vector, 1.0), (text, profile['text_weight'])):
        hits = hits[:profile['rank_window']]
        if not hits:
            continue
        high, low = hits[0]['score'], hits[-1]['score']
        for rank, hit in enumerate(hits, 1):
            if profile['fusion'] == 'rrf':
                score = weight / (60.0 + rank)
            else:
                score = weight * ((hit['score'] - low) / (high - low) if high > low else 1.0)
            scores[hit['chunk_id']] += score
    return sorted(scores, key=lambda chunk: (-scores[chunk], chunk))


def offline(case, chunks, source_by_chunk):
    # The offline ranking model sees complete source paragraphs. Token budgets and
    # attribution are measured separately with real context requests.
    articles = {article['source_id']: article for article in case['articles']}
    matches = []
    for chunk in chunks[:K]:
        source = source_by_chunk[chunk]
        matches.append({'source_id': source, 'version': 1, 'locator': '/' + source,
                        'chunk_id': chunk, 'quote': articles[source]['text']})
    metrics = evaluate(case, matches)
    metrics.pop('unsupported_evidence')
    return metrics


def summarize(rows):
    def mean(key):
        return sum(row[key] for row in rows) / len(rows)

    totals = {'cases': len(rows), **{key: mean(key) for key in
              ('recall', 'precision', 'mrr', 'ndcg', 'supporting_sentence_recall', 'evidence_precision')}}
    totals['all_supporting_sources'] = sum(row['recall'] == 1.0 for row in rows)
    if 'elapsed_ns' in rows[0]:
        totals['p95_ms'] = percentile([r['elapsed_ns'] / 1e6 for r in rows], 95)
        totals['paths'] = sum(row['paths'] for row in rows)
        totals['incomplete'] = sum(not row['complete'] for row in rows)
    return totals


def summarize_capture(path):
    ranks = defaultdict(list)
    contexts = defaultdict(list)
    for row in lines(path):
        if row['kind'] == 'ranking':
            ranks[row['profile']].append(row)
        elif row['kind'] == 'context':
            contexts[row['profile']].append(row)
    return ({name: {'p95_ms': percentile([row['elapsed_ns'] / 1e6 for row in group], 95),
                    'incomplete': sum(row['incomplete'] for row in group), 'cases': len(group)}
             for name, group in ranks.items()}, contexts)


def sweep(args):
    cases = list(lines(args.prepared))
    rankings = defaultdict(dict)
    for row in lines(args.capture):
        if row['kind'] == 'ranking':
            rankings[row['case']][row['profile']] = row['hits']
    latency, context = summarize_capture(args.capture)
    configs = [{'fusion': fusion, 'rank_window': window, 'text_weight': weight}
               for fusion in FUSIONS for window in WINDOWS for weight in TEXT_WEIGHTS]
    profiles = [f"{p['fusion']}-{p['rank_window']}-{p['text_weight']:g}" for p in configs]
    observations = defaultdict(list)
    with args.output.open('x') as out:
        for case in cases:
            runs = rankings[case['id']]
            vector, text = runs['vector'], runs['text']
            by_chunk = {hit['chunk_id']: hit['source_id'] for hit in vector}
            ordered = {kind: [hit['chunk_id'] for hit in runs[kind]] for kind in ('text', 'vector')}
            ordered.update({name: combine(vector, text, conf) for name, conf in zip(profiles, configs)})
            for profile, chunks in ordered.items():
                row = {'profile': profile, 'case': case['id'], **offline(case, chunks, by_chunk)}
                observations[profile].append(row)
                write(out, row)
    summary = {profile: summarize(rows) for profile, rows in observations.items()}
    winner = max(zip(profiles, configs), key=lambda pair: (summary[pair[0]]['ndcg'],
                 summary[pair[0]]['supporting_sentence_recall'], summary[pair[0]]['recall']))
    comparisons = {}
    for baseline in ('vector', 'rrf-16-1'):
        changes = [a['ndcg'] - b['ndcg'] for a, b in
                   zip(observations[winner[0]], observations[baseline], strict=True)]
        comparisons[baseline] = {'mean_delta': sum(changes) / len(changes),
                                 'improved': sum(delta > 0 for delta in changes),
                                 'regressed': sum(delta < 0 for delta in changes),
                                 'unchanged': sum(delta == 0 for delta in changes)}
    anchors = {row['case'] for row in context.get('context_expansion', [])}
    paired = {kind: summarize([row for row in context[kind] if row['case'] in anchors])
              for kind in ('context_rrf', 'context_expansion')} if anchors else {}
    save(args.summary, {'selection': 'highest nDCG@3, then supporting-sentence recall, then Recall@3',
                        'selected_profile': winner[0], 'selected': winner[1], 'offline': summary,
                        'selected_ndcg_vs_baseline': comparisons,
                        'direct_rank_latency': latency,
                        'context': {p: summarize(rows) for p, rows in context.items()},
                        'expansion_paired': paired, 'raw_sha256': sha(args.capture)})


def parity(args):
    rows = {}
    provenance = {}
    for revision, directory in (('v2', args.v2), ('v3', args.v3)):
        for backend in ('sqlite', 'native'):
            path = directory / f'hotpot-{backend}' / 'requests.jsonl'
            configuration, *requests = lines(path)
            assert configuration['kind'] == 'configuration' and configuration['backend'] == backend
            key = f'{revision}-{backend}'
            provenance[key] = {'binary_sha256': configuration['executable_sha256'],
                               'fixture_sha256': configuration['corpus_sha256'], 'raw_sha256': sha(path)}
            assert all(row['kind'] == 'query' for row in requests)
            rows[key] = {(row['case'], row['profile']): row for row in requests}
            assert len(rows[key]) == len(requests) == 384
    assert len({value['fixture_sha256'] for value in provenance.values()}) == 1
    assert len({value['binary_sha256'] for value in provenance.values()}) == 2
    reference = rows['v2-sqlite']
    keys = ('available', 'record_ids', 'chunk_ids', 'recall', 'precision', 'mrr', 'ndcg',
            'supporting_sentence_recall', 'evidence_precision', 'unsupported_evidence')
    for sample in rows.values():
        assert sample.keys() == reference.keys()
        assert all(sample[case][key] == expected[key]
                   for case, expected in reference.items() for key in keys)
    save(args.output, {'requests_per_candidate_and_backend': len(reference),
                       'exact_ordered_source_and_chunk_parity': True, 'identical_metrics': True,
                       'source_cases': len({case for case, _ in reference}),
                       'quotes_verified_per_arm': sum(len(row['record_ids']) for row in reference.values()),
                       'unsupported_quotes_per_arm': sum(row['unsupported_evidence'] for row in reference.values()),
                       'arms': provenance})


def fixed_qualification(args):
    selected = json.loads(args.selected.read_text())
    development = set(json.loads(args.development.read_text())['selected_ids'])
    cases = {case['id']: case for case in lines(args.prepared)}
    assert set(cases).isdisjoint(development)
    profiles = ('vector', 'text', 'matched_reference', 'selected')
    arms = {}
    reference = None
    for path in args.captures:
        configuration, *rows = lines(path)
        assert configuration['kind'] == 'configuration'
        assert configuration['fixture_sha256'] == sha(args.prepared)
        assert configuration['selected'] == selected['selected']
        assert set(configuration['cases']) == set(cases)
        results = defaultdict(list)
        sequence = {}
        for row in rows:
            if row['kind'] != 'ranking' or row['profile'] not in profiles:
                continue
            by_chunk = {hit['chunk_id']: hit['source_id'] for hit in row['hits']}
            ordered = list(by_chunk)
            sequence[row['case'], row['profile']] = ordered[:K]
            results[row['profile']].append(offline(cases[row['case']], ordered, by_chunk))
        assert len(sequence) == len(cases) * len(profiles)
        if reference is None:
            reference = sequence
        else:
            assert sequence == reference
        latency, _ = summarize_capture(path)
        arms[configuration['backend']] = {'quality': {p: summarize(metrics) for p, metrics in results.items()},
                                          'queries': {p: latency[p] for p in profiles},
                                          'raw_sha256': sha(path),
                                          'binary_sha256': configuration['binary_sha256']}
    save(args.output, {'fixed_development_profile': selected['selected_profile'],
                       'fixed_development_settings': selected['selected'],
                       'development_selection_sha256': sha(args.selected),
                       'holdout_fixture_sha256': sha(args.prepared),
                       'cases': len(cases), 'arms': arms})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='operation', required=True)
    setup = sub.add_parser('prepare')
    for field in ('dataset', 'model', 'tokenizer', 'holdout', 'prepared', 'manifest'):
        setup.add_argument(field, type=Path)
    setup.add_argument('--cases', type=int, default=64)
    run = sub.add_parser('capture')
    for field in ('prepared', 'output'):
        run.add_argument(field, type=Path)
    run.add_argument('--relaydb', type=Path, required=True)
    run.add_argument('--backend', choices=('sqlite', 'native'), required=True)
    run.add_argument('--selected', type=Path)
    analysis = sub.add_parser('sweep')
    for field in ('prepared', 'capture', 'output', 'summary'):
        analysis.add_argument(field, type=Path)
    compare = sub.add_parser('parity')
    for field in ('v2', 'v3', 'output'):
        compare.add_argument(field, type=Path)
    qualification = sub.add_parser('fixed')
    for field in ('prepared', 'development', 'selected', 'output'):
        qualification.add_argument(field, type=Path)
    qualification.add_argument('captures', type=Path, nargs=2)
    args = parser.parse_args()
    if args.operation == 'capture':
        asyncio.run(capture(args))
    elif args.operation == 'prepare':
        prepare(args)
    elif args.operation == 'sweep':
        sweep(args)
    elif args.operation == 'parity':
        parity(args)
    else:
        fixed_qualification(args)


if __name__ == '__main__':
    main()
