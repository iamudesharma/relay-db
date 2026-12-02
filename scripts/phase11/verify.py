"""Verify GraphRAG through all existing SDKs, CLI, scoped HTTP and MCP stdio."""
import argparse
import asyncio
import json
import os
from pathlib import Path
import subprocess as sp

from runtime import ROOT, Paced, database, sha, upload
from relaydb import ProtocolError
from verify_mcp_clients import process
from verify_portable_agent import read_lines

COLLECTION = 'knowledge'
AXIS = [1.0] + [0.0] * 383
DEFINITION = {'source': 'nodes', 'model': 'interop', 'model_version': '1', 'dimensions': 384,
              'max_records': 64, 'max_index_bytes': 4 << 20}


def identifier(identifier, time=50, **extra):
    return {'op': 'context', 'query': {'valid_at': time,
            'retrieval': {'mode': 'identifier', 'id': identifier}, **extra}}


async def denied(awaitable, expected):
    try:
        await awaitable
    except ProtocolError as exc:
        assert exc.code == expected, (exc.code, expected)
    else:
        raise AssertionError(f'expected {expected}')


async def seed(client):
    paced = Paced(client)
    await paced.graph(COLLECTION, 'configure', definition=DEFINITION)
    metadata = {'title': 'Power manual', 'locator': 'catalog/manual'}
    old = {'text': 'The legacy manual lists 140 W.', 'identifiers': ['SKU/42'],
           'embedding': AXIS, 'entities': ['dock']}
    await upload(paced, COLLECTION, 'manual', [old], **metadata)
    current = {'text': 'The corrected dock supports 65 W, not 140 W.', 'identifiers': ['SKU/42'],
               'embedding': AXIS, 'entities': ['dock', 'charger'],
               'relationships': [{'from': 'dock', 'to': 'charger', 'relationship': 'COMPATIBLE',
                                  'valid_from': 0, 'classification': 'correction'}]}
    await paced.graph(COLLECTION, 'begin', source_id='manual', version=2, job_id='manual-v2', parts=1, **metadata)
    before = await client.graphrag(COLLECTION, identifier('SKU/42'))
    assert before['evidence'][0]['version'] == 1
    for _ in range(2):
        staged = await paced.graph(COLLECTION, 'stage', source_id='manual', job_id='manual-v2', part=0, data=current)
        assert staged['state']['job']['received'] == [0]
    await paced.graph(COLLECTION, 'publish', source_id='manual', job_id='manual-v2')
    await upload(paced, COLLECTION, 'fr', [{'text': 'Compatibilité vérifiée avec la station française.',
          'identifiers': ['FR-SKU.42'], 'embedding': AXIS}], valid_until=100, locator='catalog/fr')
    await paced.search(COLLECTION, 'rebuild')
    assert (await client.graphrag(COLLECTION, identifier('SKU/42')))['evidence'][0]['quote'] == current['text']
    assert not (await client.graphrag(COLLECTION, identifier('unknown-sku')))['evidence']
    session = await client.command({'op': 'voice_open', 'session_id': 'verify', 'conversation_id': 'chat', 'ttl_seconds': 120})
    old_fence = session['fence']
    await client.command({'op': 'voice_commit', 'fence': old_fence, 'turn': {'transcript': 'Which dock works?', 'generated': 'Checking.'}})
    await client.graphrag(COLLECTION, identifier('SKU/42', voice_fence=old_fence))
    next_fence = await client.command({'op': 'voice_advance', 'fence': old_fence, 'request_id': 'next-fence'})
    await denied(client.graphrag(COLLECTION, identifier('SKU/42', voice_fence=old_fence)), 'STALE_FENCE')
    joined = await client.graphrag(COLLECTION, identifier('SKU/42', voice_fence=next_fence,
                                    conversation={'budget_bytes': 1024}))
    assert joined['conversation']['turns'][0]['transcript'] == 'Which dock works?'
    print('Python verified resumable staging, source correction, empty evidence and voice fencing.', flush=True)


def mcp(binary, endpoint, credential, *, writes=False):
    env = {**os.environ, 'RELAYDB_API_KEY': credential}
    cmd = [str(binary), '--url', endpoint, 'mcp', 'stdio']
    with process(cmd, env, ROOT, stdin=sp.PIPE, stdout=sp.PIPE, stderr=sp.DEVNULL) as child:
        lines = read_lines(child.stdout)

        def rpc(method, params, request_id=None):
            message = {'jsonrpc': '2.0', 'method': method, 'params': params}
            if request_id is not None:
                message['id'] = request_id
            child.stdin.write(json.dumps(message)+'\n')
            child.stdin.flush()
            if request_id is not None:
                reply = json.loads(lines.get(timeout=15))
                assert reply['id'] == request_id and 'error' not in reply, reply
                return reply['result']
            return None

        advertised = rpc('initialize', {'protocolVersion': '2025-11-25', 'capabilities': {},
                                        'clientInfo': {'name': 'relaydb-phase11-probe', 'version': '1'}}, 1)
        assert advertised['protocolVersion'] == '2025-11-25'
        rpc('notifications/initialized', {})
        tools = {tool['name'] for tool in rpc('tools/list', {}, 2)['tools']}
        assert 'relaydb_v1_graphrag_read' in tools
        assert ('relaydb_v1_graphrag_write' in tools) == writes
        resources = {r['uri'] for r in rpc('resources/list', {}, 3)['resources']}
        assert 'relaydb://v1/graphrag' in resources
        response = rpc('tools/call', {'name': 'relaydb_v1_graphrag_read', 'arguments':
                       {'collection': COLLECTION, 'request': identifier('SKU/42')}}, 4)
        assert response['structuredContent']['evidence'][0]['version'] == 2
        prompts = {item['name'] for item in rpc('prompts/list', {}, 5)['prompts']}
        assert ('relaydb_v1_graphrag_ingestion' in prompts) == writes
        if not writes:
            assert 'relaydb_v1_retrieval_read' in tools
            refused = rpc('tools/call', {'name': 'relaydb_v1_graphrag_write', 'arguments':
                          {'collection': COLLECTION, 'request': {'op': 'delete', 'source_id': 'manual', 'version': 2}}}, 6)
            assert refused['isError'] and refused['structuredContent']['error']['code'] == 'FORBIDDEN'
    if writes:
        print('MCP exposed the ingestion recipe to a grant with only GraphRAG read and write.', flush=True)
    else:
        print('MCP returned current evidence and denied the write and ingestion recipe for a read-only grant.', flush=True)


async def run(a):
    binary = a.relaydb.resolve()
    with database(binary, a.backend, tenants=('bench', 'outsider')) as db:
        db.keys['reader'] = db.local('credential-issue', 'bench', 'default', '--role', 'reader',
                                     '--collection', COLLECTION)['api_key']
        with db.running():
            await seed(db.clients['bench'])
        with db.running(operator=True):
            reader = db.clients['reader']
            assert (await reader.graphrag(COLLECTION, identifier('SKU/42')))['evidence'][0]['version'] == 2
            await denied(reader.graphrag('private', identifier('SKU/42')), 'FORBIDDEN')
            await denied(reader.graphrag(COLLECTION, {'op': 'delete', 'source_id': 'manual', 'version': 2}), 'FORBIDDEN')
            outsider = await db.clients['outsider'].graphrag(COLLECTION, {'op': 'status', 'source_id': 'manual'})
            assert outsider['state']['published'] is None
            env = {**os.environ, 'RELAYDB_ENDPOINT': db.endpoint, 'RELAYDB_API_KEY': db.keys['reader']}
            for command in (['node', 'sdks/javascript/test/graphrag.js'],
                            [str(a.rust_probe.resolve())],
                            [str(a.dart.resolve()), 'run', 'sdks/dart/test/graphrag.dart']):
                sp.run(command, cwd=ROOT, env=env, check=True, timeout=30)
            argv = [str(binary), '--url', db.endpoint, 'call', 'relaydb_v1_graphrag_read', '--args',
                    json.dumps({'collection': COLLECTION, 'request': identifier('SKU/42')})]
            response = json.loads(sp.check_output(argv, cwd=ROOT, env=env, timeout=15))
            assert response['evidence'][0]['source_id'] == 'manual'
            print('CLI read the same authorized evidence envelope.', flush=True)
            issued = json.loads(sp.check_output([str(binary), '--url', db.endpoint, 'credential-scope',
                                                  '--scope', 'graphrag:read', '--scope', 'retrieval:read'],
                                                 cwd=ROOT, env=env, timeout=15))
            mcp(binary, db.endpoint, issued['access_token'])
            writer_env = {**env, 'RELAYDB_API_KEY': db.keys['bench']}
            issued = json.loads(sp.check_output([str(binary), '--url', db.endpoint, 'credential-scope',
                                                  '--scope', 'graphrag:read', '--scope', 'graphrag:write'],
                                                 cwd=ROOT, env=writer_env, timeout=15))
            mcp(binary, db.endpoint, issued['access_token'], writes=True)
            owner = db.clients['bench']
            await owner.graphrag(COLLECTION, {'op': 'delete', 'source_id': 'manual', 'version': 2})
            assert not (await reader.graphrag(COLLECTION, identifier('SKU/42')))['evidence']
    print(json.dumps({'backend': a.backend, 'release_sha256': sha(binary), 'interop_verified': True}), flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--relaydb', type=Path, required=True)
    p.add_argument('--rust-probe', type=Path, required=True)
    p.add_argument('--dart', type=Path, required=True)
    p.add_argument('--backend', choices=('sqlite', 'native'), required=True)
    asyncio.run(run(p.parse_args()))


if __name__ == '__main__':
    main()
