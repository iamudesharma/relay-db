"""Paced authenticated multi-tenant retrieval, writes and derived-index maintenance."""
import argparse
import asyncio
from collections import Counter, defaultdict
import ctypes
import json
import os
from pathlib import Path
import platform
import sys
import time
import urllib.request

from hotpot_bench import percentile, write
from runtime import Paced, database, sha, upload
from relaydb import ProtocolError
from benchmark_phase83 import make_sampler

TENANTS = ('amber', 'blue', 'coral', 'dusk')
COLLECTION = 'knowledge'
MODEL = {'model': 'fixture', 'model_version': '1'}
WIDTH = 384
SOURCES = 80
OUTSTANDING = 64
SCHEDULE = (['context'] * 28 + ['ann'] * 20 + ['lexical'] * 18 + ['graph'] * 10
            + ['turn'] * 8 + ['write'] * 12 + ['replay'] * 4)


def axis(i):
    v = [0.0] * WIDTH
    v[i % WIDTH] = 1.0
    return v


def revision_text(tenant, source, revision):
    return f'{tenant} catalog connector technical manual for {source}. Revision {revision} is available.'


def document(tenant, source, revision):
    return {'text': revision_text(tenant, source, revision), 'identifiers': [source],
            'entities': [source], 'embedding': axis(int(source[1:]))}


def operator_metrics(db):
    request = urllib.request.Request(db.operator_endpoint + '/v1/operator/metrics',
                                     headers={'Authorization': 'Bearer ' + db.operator_key})
    with urllib.request.urlopen(request, timeout=5) as response:
        return json.load(response)


def darwin_disk(pid):
    if sys.platform != 'darwin':
        return None
    # Darwin sys/resource.h rusage_info_v2, disk reads and writes follow 16 u64 fields.
    usage = (ctypes.c_uint64 * 20)()
    native = ctypes.CDLL('/usr/lib/libSystem.B.dylib', use_errno=True)
    query = native.proc_pid_rusage
    query.argtypes = (ctypes.c_int, ctypes.c_int, ctypes.c_void_p)
    query.restype = ctypes.c_int
    if query(pid, 2, ctypes.byref(usage)) != 0:
        return None
    return {'read_bytes': usage[18], 'written_bytes': usage[19]}


def files(root):
    return sum(p.stat().st_size for p in root.rglob('*') if p.is_file())


class TenantLoad:
    def __init__(self, name, client):
        self.name, self.client = name, client
        self.turn_lock, self.replay_lock = asyncio.Lock(), asyncio.Lock()
        self.ack_docs = set()
        self.revision = 1
        self.pace = Paced(client)
        self.last_turn = None
        self.pending_turn = None
        self.resumed_turns = 0

    async def seed(self):
        await self.pace.graph(COLLECTION, 'configure', definition={**MODEL, 'dimensions': WIDTH,
                              'source': 'nodes', 'max_records': 256, 'max_index_bytes': 8 << 20})
        for i in range(SOURCES):
            source = f'p{i}'
            await upload(self.pace, COLLECTION, source, [document(self.name, source, 1)], locator=f'{self.name}/{source}')
        await self.pace.search(COLLECTION, 'rebuild')
        for name in ('read', 'write'):
            session = await self.pace.call(self.client.command, {'op': 'voice_open', 'session_id': name,
                                              'conversation_id': name, 'ttl_seconds': 3600})
            setattr(self, name + '_fence', session['fence'])
        await self.pace.call(self.client.command, {'op': 'voice_commit', 'fence': self.read_fence,
                             'turn': {'transcript': self.name + ' discussion history', 'generated': 'Recorded.'}})
        rolled = await self.pace.call(self.client.command, {'op': 'voice_advance', 'fence': self.read_fence,
                                                            'request_id': 'seed-conversation'})
        self.read_fence = rolled
        self.start = await self.pace.call(self.client.command, {'op': 'event_head'})
        self.cursor = self.start

    async def voice(self, stage, **fields):
        try:
            return await self.client.command({'op': stage, **fields})
        except ProtocolError as failure:
            failure.workflow_stage = stage
            raise

    async def finish_turn(self):
        fence, text, serial = self.pending_turn
        if self.last_turn != (fence, text):
            await self.voice('voice_commit', fence=fence, turn={'transcript': text, 'generated': 'Acknowledged.'})
            self.last_turn = (fence, text)
        advanced = await self.voice('voice_advance', fence=fence, request_id=f'advance-{serial}')
        self.pending_turn = None
        return advanced

    async def op(self, lane, serial):
        idx = 1 + serial % (SOURCES - 1)
        source = f'p{idx}'
        if lane == 'write':
            record_id = f'audit-{serial}'
            result = await self.client.command({'op': 'transact', 'idempotency_key': record_id, 'mutations': [
                {'op': 'insert', 'collection': 'audit', 'document': {'id': record_id, 'body': {'tenant': self.name}}}]})
            assert result['committed']
            self.ack_docs.add(record_id)
            return 1
        if lane == 'turn':
            async with self.turn_lock:
                fence = (await self.voice('voice_session', session_id='write'))['fence']
                if self.pending_turn is not None:
                    previous, _, _ = self.pending_turn
                    if fence == previous:
                        # Resume the acknowledged or ambiguous prior turn with its original payload.
                        fence = await self.finish_turn()
                    else:
                        assert fence == {**previous, 'turn_epoch': previous['turn_epoch'] + 1}
                        self.pending_turn = None
                    self.resumed_turns += 1
                text = f'{self.name} conversation turn {serial}'
                self.pending_turn = (fence, text, serial)
                await self.finish_turn()
            return 1
        if lane == 'replay':
            async with self.replay_lock:
                result = await self.client.command({'op': 'replay', 'after': self.cursor, 'limit': 16})
                self.cursor = result['cursor']
                return len(result['events'])
        vector = {**MODEL, 'distance': 'cosine', 'embedding': axis(idx)}
        if lane == 'ann':
            result = await self.client.search(COLLECTION, {'op': 'query', 'query': {
                'valid_at': 0, 'vector': vector, 'mode': 'hnsw', 'limit': 5, 'rank_window': 8,
                'filter': {'labels': ['KnowledgeChunk']}, 'timeout_ms': 350}})
            assert result['hits'] and result['hits'][0]['embedding_id']
            return len(result['hits'])
        q = {'valid_at': 0, 'limits': {'max_records': 4, 'max_bytes': 32768, 'max_tokens': 4096, 'timeout_ms': 400}}
        if lane == 'graph':
            q['retrieval'] = {'mode': 'graph', 'entities': [source], 'depth': 2}
        elif lane == 'lexical':
            q['retrieval'] = {'mode': 'lexical', 'text': {'text': self.name + ' connector', 'mode': 'all'}}
        else:
            q['voice_fence'] = self.read_fence
            q['conversation'] = {'budget_bytes': 1024}
            q['retrieval'] = {'mode': 'hybrid', 'text': {'text': self.name + ' connector'}, 'vector': vector}
            q['expansion'] = {'entities': [source], 'depth': 2}
        found = await self.client.graphrag(COLLECTION, {'op': 'context', 'query': q})
        assert found['evidence']
        for row in found['evidence']:
            assert row['quote'] == revision_text(self.name, row['source_id'], row['version'])
            assert row['locator'] == f"{self.name}/{row['source_id']}"
        return len(found['evidence'])

    async def maintain(self):
        status = (await self.pace.graph(COLLECTION, 'status', source_id='p0'))['state']
        pending = status['job']
        version = pending['version'] if pending else status['last_version'] + 1
        await upload(self.pace, COLLECTION, 'p0', [document(self.name, 'p0', version)], version=version, locator=f'{self.name}/p0')
        self.revision = version
        reclaimed = await self.pace.search(COLLECTION, 'rebuild', timeout_ms=5000)
        return reclaimed['state']['retained_bytes']

    async def verify(self, client):
        after = self.start
        seen = set()
        total = 0
        pace = Paced(client)
        while True:
            result = await pace.call(client.command, {'op': 'replay', 'after': after, 'limit': 64})
            total += len(result['events'])
            seen.update(r['record_id'] for r in result['events'] if r['collection'] == 'audit')
            after = result['cursor']
            if not result['has_more']:
                break
        assert self.ack_docs <= seen
        if self.last_turn:
            fence, text = self.last_turn
            turn = await pace.call(client.command, {'op': 'voice_turn', 'fence': fence})
            assert turn and turn['transcript'] == text
        await pace.search(COLLECTION, 'rebuild')
        assert (await pace.search(COLLECTION, 'verify'))['state']['ready']
        return {'tenant': self.name, 'replayed': total, 'acknowledged_docs_verified': len(self.ack_docs),
                'last_acknowledged_turn_verified': self.last_turn is not None}


async def window(db, tenants, rate, seconds, label, serial, out):
    sample = make_sampler()
    metrics0 = await asyncio.to_thread(operator_metrics, db)
    disk0, cpu0 = darwin_disk(db.process.pid), sample(db.process.pid)
    file0 = files(db.root)
    rows = defaultdict(list)
    pending = set()
    missed = Counter()
    backpressure = Counter()
    original_resumptions = sum(t.resumed_turns for t in tenants)
    began = time.monotonic()

    async def work(tenant, lane, n, due):
        started = time.monotonic()
        workflow_stage = None
        try:
            result = await (tenant.maintain() if lane == 'maintenance' else tenant.op(lane, n))
            code, reason = 'ok', None
        except ProtocolError as failure:
            result, code, reason = None, failure.code, failure.reason
            workflow_stage = getattr(failure, 'workflow_stage', None)
        except OSError:
            result, code, reason = None, 'TRANSPORT_ERROR', None
        ended = time.monotonic()
        row = {'kind': 'operation', 'window': label, 'sequence': n, 'tenant': tenant.name, 'lane': lane,
               'elapsed_ns': round((ended-due)*1e9), 'dispatch_ns': round((started-due)*1e9),
               'status': code, 'reason': reason, 'workflow_stage': workflow_stage, 'value': result}
        rows[lane].append(row)
        write(out, row)

    def schedule(coro):
        task = asyncio.create_task(coro)
        pending.add(task)
        # Retain completed exceptions until the scheduler explicitly checks them.
        return task

    maintenance = None
    next_background = began + 10
    next_sample = began + 1
    samples = []
    for i in range(rate*seconds):
        due = began + i/rate
        await asyncio.sleep(max(0, due - time.monotonic()))
        now = time.monotonic()
        ready = [t for t in pending if t.done()]
        for task in ready:
            task.result()
            pending.remove(task)
        if now >= next_sample:
            stat = {'kind': 'sample', 'window': label, 'elapsed_s': now-began,
                    'pending': len(pending), 'load': os.getloadavg(), **sample(db.process.pid)}
            samples.append(stat)
            write(out, stat)
            next_sample = now+1
        if now >= next_background and now < began+seconds-2:
            if maintenance is None or maintenance.done():
                offset = int((next_background - began) // 10)
                maintenance = schedule(work(tenants[offset % len(tenants)], 'maintenance', serial+i, now))
            next_background += 10
        lane = SCHEDULE[(i * 37) % len(SCHEDULE)]
        if now - due >= max(0.030, 4/rate):
            missed[lane] += 1
        elif len(pending) >= OUTSTANDING:
            backpressure[lane] += 1
        else:
            schedule(work(tenants[(i // len(SCHEDULE) + i % 7) % len(tenants)], lane, serial+i, due))
    await asyncio.sleep(max(0, began + seconds - time.monotonic()))
    cpu1, disk1 = sample(db.process.pid), darwin_disk(db.process.pid)
    await asyncio.gather(*pending)
    elapsed = time.monotonic() - began
    metrics1 = await asyncio.to_thread(operator_metrics, db)
    op_summary = {}
    for lane in list(dict.fromkeys(SCHEDULE)) + ['maintenance']:
        attempts = rows[lane]
        ok = [r for r in attempts if r['status']=='ok']
        op_summary[lane] = {'completed': len(ok), 'attempted': len(attempts),
                            'reasons': dict(Counter(r['status'] + ('/' + r['reason'] if r['reason'] else '')
                                                    for r in attempts if r['status']!='ok')),
                            'p95_ms': percentile([r['elapsed_ns']/1e6 for r in ok], 95),
                            'p99_ms': percentile([r['elapsed_ns']/1e6 for r in ok], 99),
                            'dispatch_p95_ms': percentile([r['dispatch_ns']/1e6 for r in attempts], 95),
                            'missed': missed[lane], 'driver_refusals': backpressure[lane]}
    scheduled = rate*seconds
    accepted = sum(op_summary[lane]['completed'] for lane in set(SCHEDULE))
    assert scheduled == sum(op_summary[lane]['attempted'] for lane in set(SCHEDULE)) + sum(missed.values()) + sum(backpressure.values())
    body = {'kind':'window', 'window':label, 'rate':rate, 'duration_s':seconds, 'elapsed_s_with_drain':elapsed,
            'offered':scheduled, 'completed':accepted, 'lanes':op_summary,
            'pass':accepted >= .99*scheduled and not sum(missed.values()) and (op_summary['context']['p95_ms'] or 1e9)<50,
            'resumed_turns':sum(t.resumed_turns for t in tenants) - original_resumptions,
            'peak_sampled_rss_bytes':max((r.get('resident_bytes', 0) for r in samples), default=0),
            'sizes_start_end':[file0, files(db.root)], 'os_disk_start_end':[disk0,disk1], 'cpu_start_end':[cpu0,cpu1],
            'admission_delta': {k:metrics1['search_admission'][k]-v for k,v in metrics0['search_admission'].items()},
            'operator_start':metrics0, 'operator_end':metrics1}
    write(out, body)
    print(json.dumps({k:body[k] for k in ('window','rate','offered','completed','pass')}), flush=True)
    return body


async def run(a):
    with a.output.open('x') as out, database(a.relaydb, a.backend, TENANTS) as db:
        write(out, {'kind':'configuration', 'backend':a.backend, 'platform':platform.platform(),
                    'cli_sha256':sha(a.relaydb), 'script_sha256':sha(Path(__file__)), 'tenants':list(TENANTS),
                    'sources_per_tenant':SOURCES, 'shards':4, 'pending_limit':OUTSTANDING,
                    'rates':a.rates, 'screen_seconds':a.seconds, 'sustained_seconds':a.sustained})
        with db.running(operator=True):
            tenants = [TenantLoad(n, db.clients[n]) for n in TENANTS]
            for tenant in tenants:
                await tenant.seed()
            best = None
            serial = 0
            for rate in a.rates:
                result = await window(db, tenants, rate, a.seconds, 'screen-' + str(rate), serial, out)
                best = rate if result['pass'] else best
                serial += rate*a.seconds
            if best and a.sustained:
                await window(db, tenants, best, a.sustained, 'sustained-' + str(best), serial, out)
        with db.running():
            for tenant in tenants:
                write(out, {'kind':'recovered', **await tenant.verify(db.clients[tenant.name])})


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('output', type=Path)
    p.add_argument('--relaydb', type=Path, required=True)
    p.add_argument('--backend', choices=('sqlite','native'), required=True)
    p.add_argument('--rates', nargs='+', type=int, default=[12,60,180,360])
    p.add_argument('--seconds', type=int, default=30)
    p.add_argument('--sustained', type=int, default=180)
    asyncio.run(run(p.parse_args()))


if __name__=='__main__':
    main()
