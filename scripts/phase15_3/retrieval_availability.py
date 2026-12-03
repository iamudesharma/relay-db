"""Compare the existing HTTP foreground mix with bounded retrieval maintenance."""

import argparse
import asyncio
import json
import os
from pathlib import Path
import struct
import sys
import time

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(SCRIPTS / 'phase15_2'), str(SCRIPTS / 'phase15_1')]
import measure
from measure_permit_mixed import TracedTransport
from relaydb import ProtocolError


COLLECTION = 'publication-probe'
MEMORY = 'semantic-probe'
MODEL = 'esci-multilingual-e5-small'
ROWS = 4096
DIMENSIONS = 384
SECONDS = 35
MEMORY_ROWS = 192
MEMORY_MODEL = 'memory-probe'


def vector(identity, values, values_from):
    return {'op': 'put_vector', 'value': {
        'embedding': {'id': identity, 'values': values,
                      'metadata': {'model': MODEL, 'model_version': '1'}},
        'properties': {'from': values_from}}}


async def seed(client, corpus, include_memory=True):
    pacer = measure.Paced(client)
    definition = {'source': 'vectors', 'model': MODEL, 'model_version': '1',
                  'dimensions': DIMENSIONS, 'metric': 'cosine', 'max_records': ROWS + 64,
                  'max_index_bytes': 32 << 20, 'vector_storage': 'disk_ivf_int8'}
    packet = [{'op': 'define_search_index', 'value': definition}]
    assert (await client.graph_transact(COLLECTION, packet, idempotency_key='definition'))['committed']
    fmt = struct.Struct('<384f')
    with corpus.open('rb') as data:
        for first in range(0, ROWS, 16):
            batch = [vector(f'v{idx:05}', fmt.unpack(data.read(fmt.size)), idx)
                     for idx in range(first, first + 16)]
            await pacer.wait()
            assert (await client.graph_transact(
                COLLECTION, batch, priority='bulk', idempotency_key=f'load-{first}'))['committed']
        probes = [list(fmt.unpack(data.read(fmt.size))) for _ in range(3)]
    assert (await pacer.search(COLLECTION, 'rebuild'))['state']['ready']
    if include_memory:
        await seed_memory(client, pacer)
    return probes


async def seed_memory(client, pacer):
    for i in range(MEMORY_ROWS):
        subject = f'project-{i % 11}'
        values = [0., 1., 0.] if i else [1., 0., 0.]
        result = await pacer.call(client.persistent_memory, MEMORY, {
            'op': 'remember', 'id': f'fact-{i:03}', 'mutation_id': f'fact-{i:03}',
            'input': {'category': 'preference', 'key': f'decision-{i}', 'subject': subject,
                      'text': 'Exclude adapters without the verified receipt.',
                      'polarity': 'negative', 'valid_from_ms': 1,
                      'embedding': {'model': MEMORY_MODEL, 'version': '1', 'values': values},
                      'source': {'kind': 'application', 'reference': f'fixture-{i}'}}})
        assert result['version'] == 1


def memory_recall(timeout_ms):
    return {'op': 'recall', 'query': {
        'limit': 10, 'timeout_ms': timeout_ms,
        'embedding': {'model': MEMORY_MODEL, 'version': '1', 'values': [1., 0., 0.]}}}


async def prepare_memory(client, root, trace):
    pacer = measure.Paced(client)
    await seed_memory(client, pacer)
    began = time.monotonic_ns()
    result = await pacer.call(client.persistent_memory, MEMORY, {
        'op': 'reindex_embedding',
        'embedding': {'model': MEMORY_MODEL, 'version': '1', 'dimensions': 3},
    })
    elapsed_ns = time.monotonic_ns() - began
    files = list((root / 'derived-vector-v1').glob('*.memory.vq'))
    assert result['complete'] and result['indexed'] == MEMORY_ROWS and len(files) == 1
    trace.emit(dict(kind='memory_linear_setup', stage='publish', indexed=result['indexed'],
                    bytes=files[0].stat().st_size, elapsed_ns=elapsed_ns))


async def verify_memory_reopen(client, other, trace):
    began = time.monotonic_ns()
    result = await client.persistent_memory(MEMORY, memory_recall(250))
    elapsed_ns = time.monotonic_ns() - began
    assert result['records'][0]['id'] == 'fact-000' and not result['complete']
    isolated = await other.persistent_memory(MEMORY, memory_recall(250))
    assert not isolated['records']
    trace.emit(dict(kind='memory_linear_setup', stage='first_after_reopen',
                    top=result['records'][0]['id'], complete=result['complete'],
                    cross_tenant_excluded=True, elapsed_ns=elapsed_ns))


async def probes(client, data, trace):
    async def invoke(slot, stage, call):
        marker = measure.fixture.WORKFLOW.set(['maintenance', -100 - slot])
        start = time.monotonic_ns()
        try:
            result = await call
        except ProtocolError as error:
            trace.emit(dict(kind='retrieval_probe', cycle=slot, stage=stage,
                            elapsed_ns=time.monotonic_ns() - start, status=error.code,
                            reason=error.reason))
            return None
        finally:
            measure.fixture.WORKFLOW.reset(marker)
        summary = {k: result[k] for k in ('plan', 'plan_details', 'watermark',
                                         'incomplete', 'complete') if k in result}
        summary['ids'] = [h.get('id', h.get('record', {}).get('id')) for h in
                          result.get('hits', result.get('records', []))]
        if 'state' in result:
            summary.update({k: result['state'][k] for k in ('ready', 'indexed_watermark',
                                                           'source_watermark')})
        trace.emit(dict(kind='retrieval_probe', cycle=slot, stage=stage,
                        elapsed_ns=time.monotonic_ns() - start, status='ok', **summary))
        return result

    start = time.monotonic()
    for n, embedding in enumerate(data):
        await asyncio.sleep(max(0., start + 5 + 10 * n - time.monotonic()))
        identity = f'published-{n}'
        changed = await invoke(n, 'mutate', client.graph_transact(
            COLLECTION, [vector(identity, embedding, ROWS + n)], idempotency_key=identity))
        if changed is None:
            continue
        assert changed['committed']
        pending = await invoke(n, 'status_pending', client.search(COLLECTION, {'op': 'status'}))
        if pending is not None:
            assert not pending['state']['ready'], pending
        query = {'op': 'query', 'query': {
            'limit': 10, 'valid_at': 1, 'disk_probes': 32, 'timeout_ms': 1250,
            'vector': {'model': MODEL, 'model_version': '1', 'distance': 'cosine',
                       'embedding': embedding}}}
        before, memory = await asyncio.gather(
            invoke(n, 'before_publish', client.search(COLLECTION, query)),
            invoke(n, 'memory', client.persistent_memory(MEMORY, memory_recall(1500))),
        )
        if before is not None and before['plan'] == 'disk_ivf_int8_rerank':
            assert any(hit['embedding_id'] == identity for hit in before['hits']), before
            assert before['incomplete'] and before['plan_details']['disk']['overlay']['journal_entries'] > 0
        if before is not None and pending is not None:
            assert before['watermark'] == pending['state']['source_watermark']
        if memory is not None:
            assert memory['records'][0]['id'] == 'fact-000', memory
        published, during = await asyncio.gather(
            invoke(n, 'publish', client.search(COLLECTION, {'op': 'rebuild'})),
            invoke(n, 'during_publish', client.search(COLLECTION, query)),
        )
        if published is not None:
            assert published['state']['ready'], published
        if published is not None and during is not None:
            assert during['watermark'] == published['state']['source_watermark']


async def run(args):
    args.output.mkdir(parents=True, exist_ok=False)
    for key in tuple(os.environ):
        if key.startswith('RELAYDB_'):
            del os.environ[key]
    os.environ['RELAYDB_PERMIT_TRACE'] = '1'
    binary_sha, fixture_sha = measure.sha(args.binary), measure.sha(args.corpus)
    names = measure.fixture.mixed.TENANTS
    order = ('quiet', 'overlay') if args.backend == 'native' else ('overlay', 'quiet')
    with (measure.Capture(args.output / 'operations.jsonl', 'queued') as trace,
          measure.Capture(args.output / 'http.jsonl', 'queued') as http,
          measure.database(args.binary, args.backend, names) as db):
        trace.emit(dict(kind='configuration', backend=args.backend, host_class='shared',
                        rate=60, duration_s=SECONDS, tenants=list(names), arm_order=order,
                        runtime_sha256=binary_sha, corpus_sha256=fixture_sha, disk_rows=ROWS,
                        driver_sha256=measure.sha(Path(__file__)), host=measure.host(),
                        shards=4, connections=measure.fixture.SLOTS,
                        pending_limit=measure.fixture.mixed.OUTSTANDING,
                        memory_linear=args.memory_linear))
        if args.memory_linear:
            with db.running():
                await prepare_memory(db.clients[names[0]], db.root, trace)
        with db.running(operator=True):
            if args.memory_linear:
                await verify_memory_reopen(db.clients[names[0]], db.clients[names[1]], trace)
            transport = TracedTransport(db.endpoint, True)
            clients = [measure.Client(db.endpoint, db.keys[name], name, transport, http) for name in names]
            tenants = [measure.Tenant(name, client, False) for name, client in zip(names, clients, strict=True)]

            async def window(label, first):
                return await measure.window(trace, label, 60, SECONDS, first, measure.SCHEDULE,
                                            tenants, measure.fixture.mixed.OUTSTANDING, server_pid=db.process.pid)

            async def metrics(position):
                result = await asyncio.to_thread(measure.operator_metrics, db)
                trace.emit(dict(kind='operator', position=position, metrics=result,
                                durable_file_bytes=measure.files(db.root), process_io=measure.process_io(db.process.pid)))

            try:
                vectors = await seed(clients[0], args.corpus, include_memory=not args.memory_linear)
                for tenant in tenants:
                    await tenant.seed()
                await metrics('start')
                for index, label in enumerate(order):
                    workload = window(label, index * SECONDS * 60)
                    if label == 'overlay':
                        await asyncio.gather(workload, probes(clients[0], vectors, trace))
                    else:
                        await workload
                await metrics('end')
            finally:
                transport.close()
            proofs = {}
            for tenant in tenants:
                proofs[tenant.name], _ = await measure.retained(measure.Paced(db.clients[tenant.name]), tenant.start)
        with db.running():
            for tenant in tenants:
                trace.emit(await measure.check_recovery(tenant, db.clients[tenant.name], proofs[tenant.name]))
    assert measure.sha(args.binary) == binary_sha


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output', type=Path)
    parser.add_argument('--backend', choices=('native', 'sqlite'), required=True)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--corpus', type=Path, required=True)
    parser.add_argument('--memory-linear', action='store_true',
                        help='prepare and verify the scoped Linear Int8 memory artifact before timing')
    if not __debug__:
        parser.error('qualification requires assertions')
    asyncio.run(run(parser.parse_args()))
