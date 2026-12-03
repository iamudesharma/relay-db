"""Run serial local controls against held binaries and preserve every arm."""

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import sys

from summarize import digest, summarize

PHASE12 = '54d614a778dc1fc52bdc9d6d27b9fa503cfe5526aa2a42194a5bed18e7fbda0b'
PHASE15 = '2e42d3492b5c8eb7b301e0445abe2a4507024bdc712b933f2fb3d003b0b65108'


def utc():
    return datetime.now(timezone.utc).isoformat()


def run(args):
    for path, expected in ((args.phase12, PHASE12), (args.phase15, PHASE15)):
        assert digest(path)==expected, f'frozen executable fingerprint mismatch: {path}'
    candidate = digest(args.candidate)
    args.output.mkdir(parents=True, exist_ok=False)
    driver = Path(__file__).with_name('measure.py')
    arms = [('generator-inline','generator',None,None),('generator-queued','generator',None,None),
            ('phase12-sqlite','sqlite',args.phase12,PHASE12),('phase12-native','native',args.phase12,PHASE12),
            ('phase15-native','native',args.phase15,PHASE15),('phase15-sqlite','sqlite',args.phase15,PHASE15),
            ('candidate-sqlite','sqlite',args.candidate,candidate),('candidate-native','native',args.candidate,candidate)]
    failed = False
    with (args.output/'processes.jsonl').open('x', buffering=1) as ledger:
        for name, backend, binary, sha in arms:
            out = args.output/name
            seconds = args.generator_seconds if backend=='generator' else args.seconds
            command = [sys.executable,str(driver),str(out),'--backend',backend,'--seconds',str(seconds)]
            if binary:
                assert digest(binary)==sha
                command += ['--binary',str(binary)]
            if name=='generator-inline':
                command += ['--capture','inline']
            started = utc()
            print(started, name, flush=True)
            with (args.output/f'{name}.log').open('x') as log:
                proc = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, check=False)
            end = utc()
            summary = None
            if proc.returncode==0:
                try:
                    summary = summarize(out)
                    assert summary['config']['runtime_sha256']==sha
                    with (out/'summary.json').open('x') as artifact:
                        json.dump(summary,artifact,indent=2)
                        artifact.write('\n')
                except Exception as error:
                    print(f'{name} reconciliation failed: {error!r}',file=sys.stderr)
                    summary = None
            status = dict(name=name, start=started, end=end, exit=proc.returncode,
                          reconciled=summary is not None, command=command, binary_sha256=sha)
            if summary:
                status['measured'] = {k:summary['windows']['measured'][k]
                                      for k in ('offered','completed_in_window','missed','drain','error_classes','passed')}
            with_summary = json.dumps(status,sort_keys=True)
            print(with_summary,file=ledger)
            print(with_summary,flush=True)
            failed |= summary is None
    return int(failed)


if __name__ == '__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output',type=Path)
    parser.add_argument('--phase12',type=Path,required=True)
    parser.add_argument('--phase15',type=Path,required=True)
    parser.add_argument('--candidate',type=Path,required=True)
    parser.add_argument('--seconds',type=int,default=180)
    parser.add_argument('--generator-seconds',type=int,default=60)
    sys.exit(run(parser.parse_args()))
