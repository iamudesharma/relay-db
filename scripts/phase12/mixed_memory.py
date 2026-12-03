"""Match fresh and reused HTTP connections on the authenticated memory mix."""
import argparse
import asyncio
from contextvars import ContextVar
import http.client
import json
from pathlib import Path
import platform
from queue import Empty, LifoQueue
import sys
import time
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'phase11'))
import mixed
from relaydb import ProtocolError, RelayClient
from runtime import Paced, database, sha

WORKFLOW = ContextVar('phase12_workflow', default=None)
SLOTS = 16
MEMORY = 'memory'
MEMORY_ID = 'policy'


def timing_header(value):
    output = {}
    for item in value.split(',') if value else ():
        name, field = item.strip().split(';', 1)
        if field.startswith('dur='):
            output[name + '_ms'] = float(field[4:])
        elif field.startswith('desc='):
            output[name] = int(field[5:].strip('"'))
    return output


class Transport:
    def __init__(self, endpoint, reuse):
        origin = urlsplit(endpoint)
        assert origin.hostname == '127.0.0.1' and origin.scheme == 'http'
        self.host, self.port = origin.hostname, origin.port
        self.pool = LifoQueue(maxsize=SLOTS) if reuse else None
        if self.pool is not None:
            for _ in range(SLOTS):
                self.pool.put_nowait(self.connection())

    def connection(self):
        return http.client.HTTPConnection(self.host, self.port, timeout=3.5)

    def close(self):
        if self.pool is not None:
            assert self.pool.qsize() == SLOTS
            while not self.pool.empty():
                self.pool.get_nowait().close()

    def send(self, data, credential, submitted):
        stats = {'thread_wait_ns':time.perf_counter_ns()-submitted}
        began = time.perf_counter_ns()
        if self.pool is None:
            conn = self.connection()
        else:
            try:
                conn = self.pool.get(timeout=.5)
            except Empty:
                return None, 'CLIENT_POOL_TIMEOUT', None, {**stats,'pool_wait_ns':time.perf_counter_ns()-began}
        stats['pool_wait_ns'] = time.perf_counter_ns()-began
        try:
            start = time.perf_counter_ns()
            stats['connection_reused'] = conn.sock is not None
            if conn.sock is None:
                conn.connect()
            stats['connect_ns'] = time.perf_counter_ns()-start
            start = time.perf_counter_ns()
            conn.request('POST','/v1/command',data,{'Authorization':f'Bearer {credential}',
                         'Content-Type':'application/json','X-RelayDB-Timing':'1',
                         'Connection':'close' if self.pool is None else 'keep-alive'})
            response = conn.getresponse()
            body = response.read(512 * 1024 + 1)
            stats.update(wire_ns=time.perf_counter_ns()-start,http_status=response.status,
                         **timing_header(response.getheader('server-timing')))
            if len(body) > 512 * 1024:
                return None,'FRAME_TOO_LARGE',None,stats
            value = json.loads(body)
            detail = value.get('error',{})
            return value,detail.get('code'),detail.get('reason'),stats
        except (OSError, http.client.HTTPException):
            conn.close()
            return None,'TRANSPORT_ERROR',None,stats
        finally:
            if self.pool is None:
                conn.close()
            else:
                self.pool.put_nowait(conn)


class TimedClient(RelayClient):
    def __init__(self, endpoint, token, name, transport, out):
        super().__init__(endpoint,token)
        self.credential, self.name, self.transport, self.out = token,name,transport,out

    async def _exchange(self, url, data, opener=None, timeout=12):
        assert url == self._http and data
        submitted = time.perf_counter_ns()
        value, code, reason, spans = await asyncio.to_thread(self.transport.send,data,self.credential,submitted)
        active = WORKFLOW.get()
        if active is not None:
            cmd = json.loads(data)['command']
            print(json.dumps(dict(kind='http',workflow=active,tenant=self.name,operation=cmd['op'],
                                  suboperation=cmd.get('request',{}).get('op'),status=code or 'ok',
                                  reason=reason,elapsed_ns=time.perf_counter_ns()-submitted,**spans)),
                  file=self.out,flush=True)
        if code:
            raise ProtocolError(code,reason)
        return value


class Tenant(mixed.TenantLoad):
    def __init__(self, name, client):
        super().__init__(name,client)
        self.memory_lock = asyncio.Lock()
        self.last_memory = None

    def fact(self, text):
        return dict(category='preference',subject='release',key='connector',text=text,polarity='negative',
                    valid_from_ms=1,properties={'hard':True},
                    source={'kind':'application','reference':self.name+'-policy'})

    async def seed(self):
        await super().seed()
        await self.pace.call(self.client.persistent_memory,MEMORY,dict(
             op='remember',id=MEMORY_ID,mutation_id='seed-memory',input=self.fact('Exclude the legacy connector.')))

    async def op(self, lane, serial):
        token = WORKFLOW.set([lane,serial])
        try:
            if lane == 'memory_read':
                result = await self.client.persistent_memory(MEMORY,dict(op='recall',query={
                    'subject':'release','properties':{'hard':True},'text':'legacy connector','valid_at_ms':10,
                    'limit':4,'max_bytes':4096,'max_tokens':2048,'timeout_ms':400}))
                assert len(result['records']) == 1 and result['records'][0]['polarity']=='negative'
                return 1
            if lane == 'memory_write':
                async with self.memory_lock:
                    state = await self.client.persistent_memory(MEMORY,dict(op='inspect',id=MEMORY_ID))
                    text = f'Exclude the legacy connector in revision {serial}.'
                    request = dict(op='correct',id=MEMORY_ID,mutation_id=f'update-{serial}',
                                   expected_version=state['record']['version'],input=self.fact(text))
                    applied = await self.client.persistent_memory(MEMORY,request)
                    self.last_memory = (applied['version'],text)
                    return 1
            return await super().op(lane,serial)
        finally:
            WORKFLOW.reset(token)

    async def maintain(self):
        token = WORKFLOW.set(['maintenance', self.revision])
        try:
            return await super().maintain()
        finally:
            WORKFLOW.reset(token)

    async def verify(self, client):
        result = await super().verify(client)
        record = (await client.persistent_memory(MEMORY,dict(op='inspect',id=MEMORY_ID)))['record']
        assert record['polarity']=='negative'
        if self.last_memory:
            version,text = self.last_memory
            assert record['version'] == version and record['text'] == text
        return {**result,'last_memory_version':record['version']}


async def run(a):
    mixed.SCHEDULE = (['context']*18 + ['ann']*14 + ['lexical']*10 + ['graph']*8 +
                      ['turn']*8 + ['write']*10 + ['replay']*4 + ['memory_read']*20 + ['memory_write']*8)
    with a.output.open('x') as out, a.http.open('x') as trace, database(a.relaydb,a.backend,mixed.TENANTS) as db:
        mixed.write(out,dict(kind='configuration',backend=a.backend,platform=platform.platform(),
            cli_sha256=sha(a.relaydb),script_sha256=sha(Path(__file__)),tenants=list(mixed.TENANTS),
            sources_per_tenant=mixed.SOURCES,shards=4,pending_limit=mixed.OUTSTANDING,reuse=a.reuse,
            connection_slots=SLOTS if a.reuse else None,rates=a.rates,screen_seconds=a.seconds,
            sustained_seconds=a.sustained,sustained_rate=a.sustained_rate))
        with db.running(operator=True):
            transport = Transport(db.endpoint,a.reuse)
            tenants = [Tenant(name,TimedClient(db.endpoint,db.keys[name],name,transport,trace)) for name in mixed.TENANTS]
            try:
                for tenant in tenants:
                    await tenant.seed()
                best, serial = None, 0
                for rate in a.rates:
                    result = await mixed.window(db,tenants,rate,a.seconds,'screen-'+str(rate),serial,out)
                    if result['pass']:
                        best = rate
                    serial += rate*a.seconds
                sustained_rate = a.sustained_rate or best
                if sustained_rate and a.sustained:
                    await mixed.window(db,tenants,sustained_rate,a.sustained,'sustained-'+str(sustained_rate),serial,out)
            finally:
                transport.close()
        with db.running():
            for tenant in tenants:
                mixed.write(out,dict(kind='recovered',**await tenant.verify(db.clients[tenant.name])))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('output',type=Path)
    p.add_argument('http',type=Path)
    p.add_argument('--backend',choices=('sqlite','native'),required=True)
    p.add_argument('--relaydb',type=Path,required=True)
    p.add_argument('--rates',nargs='+',type=int,default=[12,60,120,180,360])
    p.add_argument('--seconds',type=int,default=20)
    p.add_argument('--sustained',type=int,default=180)
    p.add_argument('--sustained-rate',type=int,help='override the passing-screen selection for a matched run')
    p.add_argument('--reuse',action='store_true')
    args = p.parse_args()
    if args.sustained_rate is not None and args.sustained_rate not in args.rates:
        p.error('--sustained-rate must appear in --rates')
    asyncio.run(run(args))


if __name__ == '__main__':
    main()
