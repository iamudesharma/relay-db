"""Verify v7 roots upgrade to v8, preserve unpurged streams, and restore into v7."""

import argparse
import asyncio
import json
from pathlib import Path
import subprocess
import sys

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'phase11'))
from runtime import database, sha


async def verify(older, candidate, backend):
    mutation = {'op':'transact','idempotency_key':'catalog-upgrade','mutations':[
        {'op':'insert','collection':'notes','document':{'id':'v7','body':{'version':7}}}]}
    request = {'op':'get','collection':'notes','id':'v7'}
    with database(older,backend,('upgrade',)) as fixture:
        with fixture.running():
            actor = fixture.clients['upgrade']
            old_start = await actor.command({'op':'event_head'})
            assert await actor.command(mutation)=={'committed':True}
            original = await actor.command({'op':'replay','after':old_start,'limit':8})
            assert len(original['events'])==1
        archive = fixture.root.parent/'v7-archive'
        fixture.local('backup',str(archive))
        fixture.cli[0] = str(candidate)
        with fixture.running():
            actor = fixture.clients['upgrade']
            assert (await actor.command(request))['body']=={'version':7}
            assert await actor.command(mutation)=={'committed':True}
            assert await actor.command({'op':'replay','after':old_start,'limit':8})==original
        fixture.cli[0] = str(older)
        denied = subprocess.run([*fixture.cli,'status'],capture_output=True,text=True,timeout=20)
        assert denied.returncode and 'schema version 8' in denied.stderr, denied.stderr
        fixture.cli[fixture.cli.index('--data-dir')+1] = str(fixture.root.parent/'v7-restored')
        fixture.local('restore',str(archive))
        with fixture.running():
            actor = fixture.clients['upgrade']
            assert (await actor.command(request))['body']=={'version':7}
        print(json.dumps(dict(backend=backend, v7_sha256=sha(older), candidate_sha256=sha(candidate),
                              kept_record=True, original_receipt=True, original_stream=True,
                              obsolete_writer_denied=True, restored_with_v7=True)))


if __name__=='__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('older',type=Path)
    parser.add_argument('candidate',type=Path)
    parser.add_argument('--backend',choices=('sqlite','native'),required=True)
    args = parser.parse_args()
    asyncio.run(verify(args.older.resolve(),args.candidate.resolve(),args.backend))
