"""Requalify the frozen Phase 11 V3 release using the original Phase 11 drivers."""
import argparse
import datetime
import hashlib
import json
from pathlib import Path
import subprocess
import sys


def digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def utc():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('output', type=Path)
    p.add_argument('--release', type=Path, default=Path('target/phase11-release-v3/release'))
    p.add_argument('--fixture', type=Path, default=Path('target/phase11-fixtures/hotpot-encoded.jsonl'))
    p.add_argument('--dart', type=Path, default=Path('target/phase9-sdk-tools/dart-sdk/bin/dart'))
    a = p.parse_args()
    prior = Path('docs/benchmarks/phase11-graphrag')
    release = json.loads((prior/'release-v3.json').read_text())
    cli, probe = a.release/'relaydb', a.release/'examples/phase11_graphrag'
    assert digest(cli) == release['binary_sha256']
    assert digest(probe) == release['rust_probe_sha256']
    assert digest(a.fixture) == json.loads((prior/'hotpot-corpus.json').read_text())['sha256']['hotpot-encoded.jsonl']
    module = Path('scripts/phase11')
    drivers = ['hotpot_bench.py', 'verify.py', 'mixed.py', 'runtime.py']
    archived = json.loads((prior/'candidate-v3/source.json').read_text())['files']
    assert all(digest(module/name) == archived[str(module/name)] for name in drivers)
    a.output.mkdir(parents=True, exist_ok=True)
    rows = []
    with (a.output/'provenance.json').open('x') as out:
        json.dump({'release': release, 'fixture_sha256': digest(a.fixture),
                   'drivers': {name: digest(module/name) for name in drivers}}, out, indent=2)
        out.write('\n')
    with (a.output/'processes.jsonl').open('x', buffering=1) as out:
        def run(name, driver, backend, *args):
            command = [sys.executable, str(module/driver), *map(str, args),
                       '--relaydb', str(cli), '--backend', backend]
            started = utc()
            with (a.output/f'{name}.log').open('x') as log:
                rc = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT).returncode
            row = dict(name=name, command=command, started_utc=started, finished_utc=utc(), exit=rc)
            rows.append(row)
            print(json.dumps(row), file=out, flush=True)
            print(name, rc, flush=True)
            assert digest(cli) == release['binary_sha256']

        for backend in ('native', 'sqlite'):
            run(f'hotpot-{backend}', 'hotpot_bench.py', backend, a.fixture, a.output/f'hotpot-{backend}')
            run(f'interoperability-{backend}', 'verify.py', backend, '--rust-probe', probe, '--dart', a.dart)
        for label, rates in (('baseline', (60,)), ('higher', (12, 120, 180, 360))):
            for backend in ('sqlite', 'native'):
                run(f'{backend}-{label}', 'mixed.py', backend, a.output/f'{backend}-{label}.jsonl',
                    '--rates', *rates, '--seconds', 20, '--sustained', 180)
    return int(any(r['exit'] for r in rows))


if __name__ == '__main__':
    raise SystemExit(main())
