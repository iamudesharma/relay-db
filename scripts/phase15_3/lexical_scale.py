"""Qualify existing positional retrieval on SciFact plus multilingual controls."""

import argparse
import asyncio
from collections import Counter
from itertools import islice
import json
from pathlib import Path
import sys
import time

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS / 'phase11'))
from runtime import Paced, database, sha
from mixed import darwin_disk, files
from benchmark_phase83 import host, make_sampler
from relaydb import ProtocolError


COLLECTION = 'lexical_scale'
LANGUAGES = (
    ('en', 'durable optical coupler', 'durable industrial optical coupler'),
    ('es', 'válvula térmica calibrada', 'válvula nueva térmica calibrada'),
    ('fr', 'capteur étanche numérique', 'capteur externe étanche numérique'),
    ('de', 'gültige optische Kopplung', 'gültige neue optische Kopplung'),
    ('ru', 'оптический датчик давления', 'оптический новый датчик давления'),
    ('el', 'θερμική οπτική βαλβίδα', 'θερμική νέα οπτική βαλβίδα'),
)
EXTRA = 12_000


def batches(rows):
    rows = iter(rows)
    while group := list(islice(rows, 24)):
        yield group


def entries(path):
    with path.open() as stream:
        for line in stream:
            yield json.loads(line)


def document(identity, text, identifiers=()):
    return {'op': 'document', 'value': {'op': 'upsert', 'collection': COLLECTION,
            'document': {'id': identity, 'body': {'text': text, 'identifiers': list(identifiers)}}}}


def corpus(dataset, additional):
    for item in entries(dataset / 'corpus.jsonl'):
        yield document(item['_id'], f"{item.get('title', '')} {item['text']}")
    for position in range(additional):
        lang, _, broken = LANGUAGES[position % len(LANGUAGES)]
        body = f'{broken}. Service bulletin {position % 61}. ferroterm.'
        yield document(f'append-{lang}-{position}', body)
    for lang, phrase, _ in LANGUAGES:
        yield document(f'needle-{lang}', f'{phrase}. Memorystamp. ferroterm.', [f'LXS-{lang}-443.A'])


async def run(args, output):
    dataset = args.scifact
    fingerprint = sha(args.binary)
    inputs = ['corpus.jsonl', 'queries.jsonl', 'qrels/test.tsv']
    with (dataset / 'corpus.jsonl').open() as stream:
        expected_count = sum(1 for _ in stream) + args.additional + len(LANGUAGES)

    def record(**row):
        print(json.dumps(row, ensure_ascii=False, separators=(',', ':')), file=output, flush=True)

    record(stage='configuration', backend=args.backend, source_sha256=sha(Path(__file__)),
           binary_sha256=fingerprint, dataset={name: sha(dataset / name) for name in inputs},
           deployment='private authenticated loopback, shared developer host',
           multilingual_distractors=args.additional, languages=[row[0] for row in LANGUAGES], host=host())
    judged = {}
    with (dataset / 'qrels/test.tsv').open() as stream:
        next(stream)
        for line in stream:
            query, doc, rating = line.rstrip().split('\t')
            if int(rating) > 0:
                judged.setdefault(query, set()).add(doc)
    sample_process = make_sampler()

    async def query(pacer, text, mode, stage, **fields):
        await pacer.wait()
        started = time.monotonic_ns()
        try:
            reply = await pacer.client.search(COLLECTION, {'op': 'query', 'query': {
                'valid_at': 0, 'limit': 10, 'rank_window': 10, 'timeout_ms': 1_000,
                'text': {'text': text, 'mode': mode}}})
        except ProtocolError as error:
            record(stage=stage, mode=mode, ns=time.monotonic_ns() - started,
                   status=error.code, reason=error.reason, **fields)
            return None
        hits = [hit['id'] for hit in reply['hits']]
        record(stage=stage, mode=mode, ns=time.monotonic_ns() - started, status='ok',
               hits=hits, plan=reply['plan'], **fields)
        return hits

    async def rebuild(db, pacer, stage, expected):
        started = time.monotonic_ns()
        result = await pacer.search(COLLECTION, 'rebuild', timeout_ms=60_000)
        state = result['state']
        record(stage=stage, ns=time.monotonic_ns() - started, state=state,
               process=sample_process(db.process.pid), io=darwin_disk(db.process.pid), durable_bytes=files(db.root))
        assert state['ready'] and state['records'] == expected, state
        assert (await pacer.search(COLLECTION, 'verify'))['state']['ready']

    with database(args.binary, args.backend, ('bench', 'other')) as db:
        with db.running():
            pacer = Paced(db.clients['bench'])
            definition = {'model': 'lexical', 'model_version': '1', 'dimensions': 384,
                          'source': 'documents', 'max_records': expected_count, 'max_index_bytes': 96 << 20}
            for tenant in ('bench', 'other'):
                assert (await db.clients[tenant].graph_transact(COLLECTION,
                        [{'op': 'define_search_index', 'value': definition}],
                        idempotency_key='lexical-schema'))['committed']
            count = 0
            started = time.monotonic_ns()
            for group in batches(corpus(dataset, args.additional)):
                await pacer.wait()
                assert (await pacer.client.graph_transact(COLLECTION, group,
                            priority='bulk', idempotency_key=f'corpus-{count}'))['committed']
                count += len(group)
            record(stage='ingest', ns=time.monotonic_ns() - started, documents=count,
                   process=sample_process(db.process.pid), io=darwin_disk(db.process.pid), durable_bytes=files(db.root))
            assert count == expected_count
            await rebuild(db, pacer, 'build', count)
            judge_outcomes = Counter()
            recalls = []
            for item in entries(dataset / 'queries.jsonl'):
                query_id = item['_id']
                if query_id in judged:
                    hits = await query(pacer, item['text'], 'terms', 'holdout', query_id=query_id)
                    judge_outcomes['error' if hits is None else 'ok'] += 1
                    if hits is not None:
                        recalls.append(len(judged[query_id].intersection(hits)) / len(judged[query_id]))
            assert sum(judge_outcomes.values()) == len(judged)
            record(stage='holdout_summary', counts=dict(judge_outcomes),
                   recall_at_10_successful=sum(recalls) / len(recalls) if recalls else None)
            for lang, phrase, _ in LANGUAGES:
                expected = [f'needle-{lang}']
                assert await query(pacer, phrase, 'phrase', 'phrase', language=lang) == expected
                assert await query(pacer, f'LXS-{lang}-443.A', 'identifier', 'identifier', language=lang) == expected
                outsider = await query(Paced(db.clients['other']), f'LXS-{lang}-443.A',
                                       'identifier', 'tenant_isolation', language=lang)
                assert outsider == []
            await query(pacer, 'ferroterm', 'terms', 'large_posting', occurrences=args.additional + len(LANGUAGES))

            async def change(mutation, key):
                result = await db.clients['bench'].graph_transact(COLLECTION, [mutation], idempotency_key=key)
                assert result['committed']

            # Each overlapping result may reflect either complete version. A
            # query started after acknowledgement must see the new state.
            results = await asyncio.gather(
                query(pacer, 'durable optical coupler', 'phrase', 'during_update'),
                change(document('needle-en', 'revised field modulus', ['LXS-en-999.B']), 'replace-en'))
            assert results[0] in (['needle-en'], [])
            assert await query(pacer, 'durable optical coupler', 'phrase', 'after_update') == []
            assert await query(pacer, 'LXS-en-999.B', 'identifier', 'replacement') == ['needle-en']
            delete = {'op': 'document', 'value': {'op': 'delete', 'collection': COLLECTION, 'id': 'needle-en'}}
            results = await asyncio.gather(
                query(pacer, 'LXS-en-999.B', 'identifier', 'during_delete'), change(delete, 'delete-en'))
            assert results[0] in (['needle-en'], [])
            assert await query(pacer, 'LXS-en-999.B', 'identifier', 'after_delete') == []
        with db.running():
            pacer = Paced(db.clients['bench'])
            await rebuild(db, pacer, 'reopen_rebuild', count - 1)
            assert await query(pacer, 'LXS-en-999.B', 'identifier', 'reopen_deleted') == []
            assert await query(pacer, 'LXS-es-443.A', 'identifier', 'reopen_live') == ['needle-es']
    assert sha(args.binary) == fingerprint
    record(stage='completed', backend=args.backend)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output', type=Path)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--backend', choices=('native', 'sqlite'), required=True)
    parser.add_argument('--scifact', type=Path, required=True)
    parser.add_argument('--additional', type=int, default=EXTRA, choices=range(1, EXTRA + 1), metavar='1–12000')
    options = parser.parse_args()
    if not __debug__:
        parser.error('qualification requires Python assertions')
    with options.output.open('x') as capture:
        asyncio.run(run(options, capture))
