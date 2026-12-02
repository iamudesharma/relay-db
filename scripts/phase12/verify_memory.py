"""Exercise the versioned memory SDKs, scoped CLI/MCP, and installed skill."""
import argparse
import asyncio
from contextlib import contextmanager
import json
import os
from pathlib import Path
import signal
import subprocess as sp
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'phase11'))
from runtime import ROOT, Paced, database, sha, upload
from verify import denied
from verify_mcp_clients import process
from verify_portable_agent import read_lines

COLLECTION = 'decisions'
INSPECT = {'op':'inspect','id':'release-policy'}


def issue(binary, endpoint, credential, scopes):
    env = {**os.environ, 'RELAYDB_API_KEY':credential}
    args = [str(binary),'--url',endpoint,'credential-scope']
    for scope in scopes:
        args.extend(('--scope',scope))
    return json.loads(sp.check_output(args,cwd=ROOT,env=env,timeout=20))['access_token']


def mcp(binary, endpoint, credential):
    cmd = [str(binary),'--url',endpoint,'mcp','stdio']
    env = {**os.environ,'RELAYDB_API_KEY':credential}
    with process(cmd,env,ROOT,stdin=sp.PIPE,stdout=sp.PIPE,stderr=sp.DEVNULL) as child:
        lines = read_lines(child.stdout)
        def rpc(method, params, id_=None):
            msg = dict(jsonrpc='2.0',method=method,params=params)
            if id_ is not None:
                msg['id'] = id_
            child.stdin.write(json.dumps(msg)+'\n')
            child.stdin.flush()
            if id_ is not None:
                reply = json.loads(lines.get(timeout=15))
                assert reply['id']==id_ and 'error' not in reply
                return reply['result']
        rpc('initialize',{'protocolVersion':'2025-11-25','capabilities':{},
                           'clientInfo':{'name':'phase12-memory','version':'1'}},1)
        rpc('notifications/initialized',{})
        tools = {x['name'] for x in rpc('tools/list',{},2)['tools']}
        assert 'relaydb_v1_persistent_memory_read' in tools
        assert 'relaydb_v1_persistent_memory_write' not in tools
        resources = {x['uri'] for x in rpc('resources/list',{},3)['resources']}
        assert 'relaydb://v1/persistent_memory' in resources
        args = {'collection':COLLECTION,'scope':'shared','request':INSPECT}
        reply = rpc('tools/call',{'name':'relaydb_v1_persistent_memory_read','arguments':args},4)
        assert reply['structuredContent']['result']['record']['version']==2
        assert reply['structuredContent']['evidence'][0]['source_verification']=='supplied'
        args['request'] = {'op':'forget','id':'release-policy','expected_version':2,'mutation_id':'denied'}
        reply = rpc('tools/call',{'name':'relaydb_v1_persistent_memory_write','arguments':args},5)
        assert reply['isError'] and reply['structuredContent']['error']['code']=='FORBIDDEN'
    print('Scoped MCP inspected evidence and denied the delegated write.',flush=True)


def verify_skill(binary, endpoint, credential):
    with tempfile.TemporaryDirectory(prefix='relaydb-phase12-skill-') as tmp:
        env = {k:v for k,v in os.environ.items() if not k.startswith('RELAYDB_')}
        sp.run([str(binary),'agent','install','--client','portable'],cwd=tmp,env=env,
               check=True,timeout=20,stdout=sp.DEVNULL)
        skill = Path(tmp)/'.agents/skills/relaydb-memory/SKILL.md'
        source = skill.read_text()
        assert source==(ROOT/'crates/relay-agent-install/skills/relaydb-memory/SKILL.md').read_text()
        # Execute the named read tool using the same scoped CLI contract and an isolated record.
        verified = json.loads(sp.check_output([str(binary),'--url',endpoint,'call',
            'relaydb_v1_persistent_memory_read','--args',json.dumps(dict(collection=COLLECTION,scope='shared',request=INSPECT))],
            cwd=tmp,env={**env,'RELAYDB_API_KEY':credential},timeout=15))
        assert verified['result']['record']['source']['reference']=='ADR-12-corrected'
    print('Installed memory skill assets and executed the documented scoped CLI read.',flush=True)


@contextmanager
def acknowledged_writes(db, crash):
    killed = False
    try:
        with db.running():
            yield
            if crash:
                db.process.send_signal(signal.SIGKILL)
                killed = db.process.wait(timeout=10) == -signal.SIGKILL
    except RuntimeError as error:
        if not killed or str(error) != 'isolated server exited with -9':
            raise
    if crash:
        assert killed


async def run(a):
    binary = a.relaydb.resolve()
    with database(binary,a.backend,tenants=('bench','outsider')) as db:
        db.keys['reader'] = db.local('credential-issue','bench','default','--role','reader',
                                     '--collection',COLLECTION)['api_key']
        with acknowledged_writes(db,a.crash_after_commit):
            owner = db.clients['bench']
            async def mem(request, scope='shared'):
                return await owner.persistent_memory(COLLECTION,request,scope=scope)
            first = dict(category='procedural',subject='release',key='grouping',text='Use the original build policy.',
                         polarity='positive',valid_from_ms=1,properties={'approved':True},
                         source={'kind':'user','reference':'ADR-12-original'})
            request = dict(op='remember',id='release-policy',mutation_id='remember-adr',input=first)
            assert await mem(request)==await mem(request)
            assert (await mem(dict(op='correct',id='release-policy',mutation_id='correct-adr',expected_version=1,
                  input=dict(first,text='Reject the obsolete rollout flag.',valid_from_ms=100,polarity='negative',
                             classification='correction',source={'kind':'user','reference':'ADR-12-corrected'}))))['version']==2
            assert (await mem({'op':'recall','query':{'valid_at_ms':50,'subject':'release'}}))['records'][0]['version']==1
            await mem(dict(request,id='private-decision',mutation_id='private-adr'),scope='private')
            assert (await db.clients['reader'].persistent_memory(COLLECTION,{'op':'inspect','id':'private-decision'}))['record'] is None
            assert (await db.clients['outsider'].persistent_memory(COLLECTION,INSPECT,scope='shared'))['record'] is None
            fence = (await owner.command({'op':'voice_open','session_id':'voice-memory','conversation_id':'returning',
                                         'ttl_seconds':600}))['fence']
            await owner.command({'op':'voice_commit','fence':fence,'turn':{
                'transcript':'Keep the named decision.','generated':'Confirmed.'}})
            assert (await mem(dict(op='remember',id='from-voice',mutation_id='fenced',input=dict(
                first,subject='voice',source={'kind':'conversation','fence':fence})),scope='private'))['version']==1
            active = await owner.command({'op':'voice_advance','fence':fence,'request_id':'fenced-next'})
            joined = await mem({'op':'recall','query':{'voice_fence':active,
                               'conversation':{'budget_bytes':1024},'subject':'voice'}},scope='private')
            assert joined['conversation']['turns'][0]['transcript']=='Keep the named decision.'
            await denied(mem({'op':'recall','query':{'voice_fence':fence,'subject':'voice'}},scope='private'),'STALE_FENCE')
            pace = Paced(owner)
            await pace.graph('knowledge','configure',definition={'source':'nodes','model':'fixture','model_version':'1','dimensions':384})
            await upload(pace,'knowledge','manual',[{'text':'One canonical document version.'}])
            await mem(dict(op='remember',id='from-knowledge',mutation_id='known-version',input=dict(first,
                source={'kind':'knowledge','collection':'knowledge','source_id':'manual','source_version':1})))
            assert (await mem({'op':'inspect','id':'from-knowledge'}))['record']['source_verification']=='verified_knowledge_version'
            await pace.graph('knowledge','delete',source_id='manual',version=1)
            assert (await mem({'op':'inspect','id':'from-knowledge'}))['record'] is None
        with db.running():
            env = {**os.environ, 'RELAYDB_ENDPOINT':db.endpoint, 'RELAYDB_API_KEY':db.keys['reader']}
            for command in (['node','sdks/javascript/test/persistent_memory.js'],
                            [str(a.rust_probe.resolve())],
                            [str(a.dart.resolve()),'run','sdks/dart/test/persistent_memory.dart']):
                sp.run(command,cwd=ROOT,env=env,check=True,timeout=25)
            scoped = issue(binary,db.endpoint,db.keys['reader'],['persistent-memory:read'])
            mcp(binary,db.endpoint,scoped)
            if a.backend=='sqlite':
                verify_skill(binary,db.endpoint,scoped)
            print(json.dumps({'backend':a.backend,'sha256':sha(binary),'verified':True,
                              'recovered_after_process_kill':a.crash_after_commit}),flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--relaydb',type=Path,required=True)
    p.add_argument('--rust-probe',type=Path,required=True)
    p.add_argument('--dart',type=Path,required=True)
    p.add_argument('--backend',choices=('sqlite','native'),required=True)
    p.add_argument('--crash-after-commit',action='store_true')
    asyncio.run(run(p.parse_args()))


if __name__ == '__main__':
    main()
