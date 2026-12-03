"""Run the frozen Phase 12 60-workflow/s fixture with per-arrival telemetry."""

import argparse
import asyncio
from hashlib import sha256
import http.client
import json
from pathlib import Path
from queue import Empty
import sys
import time

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(SCRIPTS / 'phase12'), str(SCRIPTS / 'phase11')]
import mixed_memory as fixture
from runtime import Paced, database, sha
from benchmark_phase83 import host
from mixed import files, operator_metrics
from relaydb import ProtocolError

from arrivals import Capture, process_io, window

SCHEDULE = (['context']*18 + ['ann']*14 + ['lexical']*10 + ['graph']*8 +
            ['turn']*8 + ['write']*10 + ['replay']*4 + ['memory_read']*20 + ['memory_write']*8)


class Transport(fixture.Transport):
    def send(self, data, credential, submitted):
        began = time.monotonic_ns()
        stats = {'thread_wait_ns': began-submitted}
        if self.pool is None:
            conn = self.connection()
        else:
            try:
                conn = self.pool.get(timeout=.5)
            except Empty:
                return None, 'CLIENT_POOL_TIMEOUT', None, {**stats, 'pool_wait_ns': time.monotonic_ns()-began}
        stats['pool_wait_ns'] = time.monotonic_ns()-began
        try:
            start = time.monotonic_ns()
            stats['connection_reused'] = conn.sock is not None
            if conn.sock is None:
                conn.connect()
            stats['connect_ns'] = time.monotonic_ns()-start
            stats['request_started_ns'] = time.monotonic_ns()
            stats['request_started_unix_ns'] = time.time_ns()
            conn.request('POST', '/v1/command', data, {'Authorization': f'Bearer {credential}',
                         'Content-Type': 'application/json', 'X-RelayDB-Timing': '1',
                         'Connection': 'close' if self.pool is None else 'keep-alive'})
            stats['request_sent_ns'] = time.monotonic_ns()
            response = conn.getresponse()
            stats['headers_ns'] = time.monotonic_ns()
            body = response.read(512 * 1024 + 1)
            stats['body_completed_ns'] = time.monotonic_ns()
            stats.update(http_status=response.status, response_bytes=len(body),
                         **fixture.timing_header(response.getheader('server-timing')))
            if len(body) > 512 * 1024:
                return None, 'FRAME_TOO_LARGE', None, stats
            value = json.loads(body)
            detail = value.get('error', {})
            return value, detail.get('code'), detail.get('reason'), stats
        except (OSError, http.client.HTTPException):
            conn.close()
            return None, 'TRANSPORT_ERROR', None, stats
        finally:
            if self.pool is None:
                conn.close()
            else:
                self.pool.put_nowait(conn)


class Client(fixture.TimedClient):
    async def _exchange(self, url, data, opener=None, timeout=12):
        assert url == self._http and data
        submitted = time.monotonic_ns()
        value, code, reason, spans = await asyncio.to_thread(self.transport.send, data, self.credential, submitted)
        completed = time.monotonic_ns()
        active = fixture.WORKFLOW.get()
        if active is not None:
            command = json.loads(data)['command']
            self.out.emit(dict(kind='http', workflow=active, tenant=self.name, operation=command['op'],
                               suboperation=command.get('request', {}).get('op'), status=code or 'ok',
                               reason=reason, client_submitted_ns=submitted, client_completed_ns=completed,
                               **spans))
        if code:
            raise ProtocolError(code, reason)
        return value


class Tenant(fixture.Tenant):
    def __init__(self, name, client, long_run):
        super().__init__(name, client)
        self.long_run = long_run
        self.voice_generation = 0
        self.previous_turns = []

    async def seed(self):
        await super().seed()
        self.rotate_at = time.monotonic() + 3000

    async def voice(self, stage, **fields):
        if stage == 'voice_session' and fields.get('session_id') == 'write' and self.voice_generation:
            fields['session_id'] += f'-{self.voice_generation}'
        return await super().voice(stage, **fields)

    async def rotate_voice(self):
        async with self.turn_lock:
            if self.pending_turn is not None:
                current = (await self.voice('voice_session', session_id='write'))['fence']
                if current == self.pending_turn[0]:
                    await self.finish_turn()
                else:
                    self.pending_turn = None
            serial = self.voice_generation + 1
            read = (await self.voice('voice_open', session_id=f'read-{serial}',
                                     conversation_id='read', ttl_seconds=3600))['fence']
            if read['turn_epoch'] == 0:
                await self.voice('voice_commit', fence=read, turn={
                    'transcript':self.name+' discussion history', 'generated':'Recorded.'})
                read = await self.voice('voice_advance', fence=read, request_id=f'rollover-{serial}')
            await self.voice('voice_open', session_id=f'write-{serial}', conversation_id='write', ttl_seconds=3600)
            if self.last_turn is not None:
                self.previous_turns.append(self.last_turn)
                self.last_turn = None
            self.read_fence = read
            self.voice_generation = serial
            self.rotate_at = time.monotonic() + 3000

    async def maintain(self):
        token = fixture.WORKFLOW.set(['maintenance', self.revision])
        try:
            if self.long_run and time.monotonic() >= self.rotate_at:
                await self.rotate_voice()
            return await super().maintain()
        finally:
            fixture.WORKFLOW.reset(token)


async def retained(paced, preferred):
    async def command(value):
        return await paced.call(paced.client.command, value)

    tail = await command({'op':'event_head'})
    assert all(tail[k] == preferred[k] for k in ('shard_id', 'generation', 'stream_id'))

    async def probe(sequence):
        try:
            return await command({'op':'replay','after':{**tail,'sequence':sequence},'limit':64})
        except ProtocolError as error:
            if error.code != 'RESYNC_REQUIRED':
                raise
            return None

    sequence = preferred['sequence']
    page = await probe(sequence)
    expired_prefix = page is None
    if expired_prefix:
        low, high = sequence, tail['sequence']
        while high-low > 1:
            mid = (low+high)//2
            if await probe(mid) is None:
                low = mid
            else:
                high = mid
        sequence = high
        page = await probe(sequence)
    assert page is not None
    anchor = sequence
    event_ids, documents = [], set()
    while True:
        event_ids.extend(event['event_id'] for event in page['events'])
        documents.update(event['record_id'] for event in page['events'] if event['collection']=='audit')
        if not page['has_more']:
            break
        next_sequence = page['cursor']['sequence']
        assert next_sequence > sequence
        sequence = next_sequence
        page = await probe(next_sequence)
        assert page is not None
    return dict(anchor={**tail,'sequence':anchor}, tail=tail, count=len(event_ids),
                digest=sha256('\n'.join(event_ids).encode()).hexdigest(), expired_prefix=expired_prefix), documents


async def check_recovery(tenant, client, reference):
    paced = Paced(client)
    epochs = [*tenant.previous_turns, *([tenant.last_turn] if tenant.last_turn else [])]
    for fence, text in epochs:
        turn = await paced.call(client.command, {'op':'voice_turn', 'fence':fence})
        assert turn['transcript'] == text
    memory = await paced.call(client.persistent_memory, fixture.MEMORY, {'op':'inspect','id':fixture.MEMORY_ID})
    if tenant.last_memory:
        version, text = tenant.last_memory
        assert (memory['record']['version'], memory['record']['text']) == (version,text)
    replay, event_docs = await retained(paced, reference['anchor'])
    assert (replay['anchor'], replay['tail'], replay['count'], replay['digest']) == (
        reference['anchor'], reference['tail'], reference['count'], reference['digest'])
    if not reference['expired_prefix']:
        assert tenant.ack_docs <= event_docs
    found, after = set(), None
    while True:
        page = await paced.call(client.command, {'op':'list','collection':'audit','after_id':after,'limit':8})
        if not page:
            break
        for row in page:
            assert row['body']['tenant'] == tenant.name
            found.add(row['id'])
        after = page[-1]['id']
    assert tenant.ack_docs <= found
    await paced.search(fixture.mixed.COLLECTION, 'rebuild')
    assert (await paced.search(fixture.mixed.COLLECTION,'verify'))['state']['ready']
    return dict(kind='recovered', tenant=tenant.name, replay=replay,
                retention_advanced=reference['expired_prefix'],
                acknowledged_docs=len(tenant.ack_docs), documents_in_retained_replay=len(event_docs),
                voice_epochs_verified=len(epochs), memory_version=memory['record']['version'])


async def run(args):
    args.output.mkdir(parents=True, exist_ok=False)
    with Capture(args.output/'operations.jsonl', args.capture) as trace, Capture(args.output/'http.jsonl', args.capture) as http:
        trace.emit(dict(kind='configuration', backend=args.backend, mode=args.capture, rate=60,
                        duration_s=args.seconds, warmup_s=args.warmup, host_class=args.host_class,
                        driver_sha256=sha(Path(__file__)), arrivals_sha256=sha(Path(__file__).with_name('arrivals.py')),
                        fixture_sha256=sha(Path(fixture.__file__)), mixed_sha256=sha(Path(fixture.mixed.__file__)),
                        runtime_sha256=sha(args.binary) if args.binary else None,
                        tenants=list(fixture.mixed.TENANTS), sources_per_tenant=fixture.mixed.SOURCES,
                        shards=4, pending_limit=fixture.mixed.OUTSTANDING, connections=fixture.SLOTS,
                        reuse=True, inline_sample=args.inline_sample, host=host()))
        if args.backend == 'generator':
            await window(trace,'measured',60,args.seconds,0,SCHEDULE,[],fixture.mixed.OUTSTANDING,
                         inline_sample=args.inline_sample)
            return
        with database(args.binary,args.backend,fixture.mixed.TENANTS) as db:
            with db.running(operator=True):
                transport = Transport(db.endpoint, True)
                tenants = [Tenant(name,Client(db.endpoint,db.keys[name],name,transport,http),
                                  args.seconds+args.warmup>=3500) for name in fixture.mixed.TENANTS]
                try:
                    for tenant in tenants:
                        await tenant.seed()
                    if args.warmup:
                        await window(trace,'warmup',60,args.warmup,0,SCHEDULE,tenants,fixture.mixed.OUTSTANDING,
                                     server_pid=db.process.pid,inline_sample=args.inline_sample)
                    for position in ('start','end'):
                        if position == 'end':
                            await window(trace,'measured',60,args.seconds,60*args.warmup,SCHEDULE,tenants,
                                         fixture.mixed.OUTSTANDING,server_pid=db.process.pid,
                                         inline_sample=args.inline_sample)
                        trace.emit(dict(kind='operator', position=position,
                                        metrics=await asyncio.to_thread(operator_metrics,db),
                                        durable_file_bytes=files(db.root),process_io=process_io(db.process.pid)))
                finally:
                    transport.close()
                proofs = {}
                for tenant in tenants:
                    proofs[tenant.name], _ = await retained(Paced(db.clients[tenant.name]),tenant.start)
                    trace.emit(dict(kind='before_reopen',tenant=tenant.name,**proofs[tenant.name]))
            with db.running():
                for tenant in tenants:
                    trace.emit(await check_recovery(tenant,db.clients[tenant.name],proofs[tenant.name]))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output', type=Path)
    parser.add_argument('--backend', required=True, choices=('sqlite','native','generator'))
    parser.add_argument('--binary', type=Path)
    parser.add_argument('--seconds', type=int, default=180)
    parser.add_argument('--warmup', type=int, default=20)
    parser.add_argument('--capture', choices=('inline','queued'), default='queued')
    parser.add_argument('--inline-sample',action='store_true')
    parser.add_argument('--host-class',choices=('dedicated','shared'),default='shared')
    args = parser.parse_args()
    if (args.backend != 'generator') != (args.binary is not None):
        parser.error('--binary is required for both database backends')
    if not 1 <= args.seconds <= 7200 or not 0 <= args.warmup <= 180:
        parser.error('unsupported duration')
    asyncio.run(run(args))


if __name__ == '__main__':
    main()
