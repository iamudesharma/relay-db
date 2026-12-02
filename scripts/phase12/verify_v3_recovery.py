"""Kill an isolated frozen V3 process after a durable stage and verify resume."""
import argparse
import asyncio
import json
from pathlib import Path
import signal
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'phase11'))
from runtime import Paced, database, sha


async def verify(binary, backend):
    with database(binary,backend) as db:
        common = dict(source_id='verified-source', job_id='interrupted-stage')
        acknowledged = False
        try:
            with db.running():
                paced = Paced(db.clients['bench'])
                await paced.graph('knowledge','configure',definition={
                    'source':'nodes','model':'fixture','model_version':'1','dimensions':384})
                await paced.graph('knowledge','begin',version=1,parts=2,**common)
                stage = await paced.graph('knowledge','stage',part=0,data={'text':'First acknowledged part.'},**common)
                assert stage['state']['job']['received']==[0]
                acknowledged = True
                db.process.send_signal(signal.SIGKILL)
                db.process.wait(timeout=10)
        except RuntimeError as error:
            assert acknowledged and str(error)=='isolated server exited with -9', error
        else:
            raise AssertionError('expected an intentional killed fixture server')
        with db.running():
            paced = Paced(db.clients['bench'])
            recovered = await paced.graph('knowledge','status',source_id=common['source_id'])
            assert recovered['state']['job']['received']==[0] and recovered['state']['published'] is None
            await paced.graph('knowledge','stage',part=1,data={'text':'Second recovered part.'},**common)
            produced = await paced.graph('knowledge','publish',**common)
            assert produced['state']['published']['version']==1
            assert len(produced['state']['published']['chunk_ids'])==2
            print(json.dumps({'backend':backend,'binary_sha256':sha(binary),
                  'acknowledged_parts_before_kill':1,'interrupted_process_status':-9,
                  'resumed_and_published_parts':2,'source_version':1}))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--relaydb',type=Path,required=True)
    a = p.parse_args()
    fingerprint = json.loads(Path('docs/benchmarks/phase11-graphrag/release-v3.json').read_text())['binary_sha256']
    assert sha(a.relaydb)==fingerprint
    for backend in ('sqlite','native'):
        asyncio.run(verify(a.relaydb,backend))


if __name__ == '__main__':
    main()
