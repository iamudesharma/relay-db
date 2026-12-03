"""Compare the current-preference and identity projections on a private Apache AGE cluster."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import signal
import subprocess
import tempfile
import time

HERE = Path(__file__).resolve().parent
EXPECTED = {
    'battery-pref': ('battery', 'PREFERS', 0),
    'correction': ('curved', 'DISLIKES', 10),
    'owns-dock': ('dock', 'OWNS', 0),
}


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def validate_capture(path):
    rows = [json.loads(line) for line in path.open()]
    if set(next(row['workloads'] for row in rows if row['type'] == 'environment')) != {
        'sqlite/quality/16/16', 'native/quality/16/16'
    }:
        raise ValueError('matched release quality capture required')
    expected = set(EXPECTED)
    for backend in ('native', 'sqlite'):
        case = f'{backend}/quality/16/16'
        if not any(row['type'] == 'exit' and row['case'] == case and row['status'] == 0 for row in rows):
            raise ValueError(f'incomplete release case {case}')
        facts, = [row for row in rows if row['type'] == 'quality' and row['workload'] == case
                  and row['case'] == 'explicit-correction-and-budget' and row['method'] == 'graph']
        if expected != set(facts['returned_fact_ids']) & (expected | {'prior-like', 'former-brand'}):
            raise ValueError(f'unexpected preference evidence in {case}')
        answer, = [row for row in rows if row['type'] == 'identity' and row['workload'] == case]
        if answer['exact_product'] != 'e-battery' or sorted(answer['ambiguous_name_ids']) != ['alt-maker', 'maker']:
            raise ValueError(f'unexpected identity in {case}')


def run_reference(record, env, root):
    binary_dir = Path(subprocess.check_output(['pg_config', '--bindir'], text=True).strip())
    inputs = [binary_dir/'postgres', binary_dir/'psql', HERE/'reads.sql', HERE/'setup.sql', Path(__file__)]
    shared_lib = Path(subprocess.check_output(['pg_config', '--pkglibdir'], text=True).strip())
    inputs.extend(path for path in shared_lib.glob('age.*') if path.suffix in ('.so', '.dylib', '.dll'))
    record(type='inputs', sha256={str(path): sha(path) for path in inputs})
    data = root/'data'
    socket = root/'socket'
    socket.mkdir(mode=0o700)
    init = subprocess.run([binary_dir/'initdb', '-D', data, '-U', 'fixture_owner', '--locale=C',
                           '-E', 'UTF8', '-A', 'trust'], capture_output=True, text=True, env=env)
    if init.returncode:
        raise RuntimeError(init.stderr)
    command = [binary_dir/'postgres', '-D', data, '-k', socket, '-p', '55432', '-c', 'listen_addresses=',
               '-c', 'unix_socket_permissions=0700']
    with (root/'server.log').open('w+') as log:
        server = subprocess.Popen(command, stdout=log, stderr=log, env=env)
        try:
            psql = [binary_dir/'psql', '-XqtAw', '-v', 'ON_ERROR_STOP=1', '-h', socket,
                    '-p', '55432', '-U', 'fixture_owner', '-d', 'postgres']
            def sql(statement):
                proc = subprocess.run(psql, input=statement, text=True, capture_output=True, env=env, timeout=40)
                if proc.returncode:
                    raise RuntimeError(proc.stderr)
                return proc.stdout
            until = time.monotonic() + 15
            while server.poll() is None and time.monotonic() < until:
                ready = subprocess.run([binary_dir/'pg_isready', '-h', socket, '-p', '55432',
                                        '-d', 'postgres', '-U', 'fixture_owner'], capture_output=True, env=env)
                if ready.returncode == 0:
                    break
                time.sleep(0.1)
            else:
                log.seek(0)
                raise RuntimeError('private cluster unavailable: '+log.read())
            sql((HERE/'setup.sql').read_text())
            record(type='versions', postgres=sql('SELECT version();').strip(),
                   age=sql("SELECT extversion FROM pg_extension WHERE extname='age';").strip())
            commands = [f'\\echo prefs-{i}\nEXECUTE prefs(\'{json.dumps({"customer":"buyer","valid_at":20})}\');'
                        for i in range(129)]
            commands.extend(['\\echo sku\nEXECUTE sku(\'{"sku":"P-500"}\');',
                             '\\echo names\nEXECUTE names(\'{"name":"Orion"}\');'])
            response = sql((HERE/'reads.sql').read_text()+'\n\\timing on\n'+'\n'.join(commands)+'\n')
            samples, results, elapsed = {}, {}, {}
            current = None
            for line in response.splitlines():
                if re.fullmatch(r'prefs-\d+|sku|names', line):
                    if line in results:
                        raise ValueError(f'duplicate SQL observation: {line}')
                    current = line
                    results[current] = []
                elif line.startswith('Time:'):
                    elapsed[current] = float(line.split()[1])
                elif line and current is not None:
                    results[current].append(json.loads(line))
            if len(results) != 131 or elapsed.keys() != results.keys():
                raise ValueError('incomplete SQL timings')
            for key, rows in results.items():
                if key.startswith('prefs-'):
                    if len(rows) != len(EXPECTED) or EXPECTED.keys() != {row['id'] for row in rows}:
                        raise ValueError(f'unexpected current facts: {rows!r}')
                    for row in rows:
                        expected = EXPECTED[row['id']]
                        if ((row['target'], row['kind'], row['valid_from']) != expected or row['source'] != 'buyer'
                            or row['evidence'] != 'event/'+row['id'] or row['inferred'] is not False
                            or row.get('valid_until') is not None):
                            raise ValueError(f'unexpected current fact contents: {row!r}')
                    if key != 'prefs-0':
                        samples[key] = elapsed[key]
                elif rows != (['e-battery'] if key == 'sku' else ['alt-maker', 'maker']):
                    raise ValueError(f'unexpected identity projection: {rows!r}')
                record(type='sample', query=key, milliseconds=elapsed[key], rows=rows)
            times = sorted(samples.values())
            record(type='timing', query='current_preferences', measured_samples=len(times),
                   **{f'p{p}_ms': times[math.ceil(len(times)*p/100)-1] for p in (50,95,99)})
        finally:
            if server.poll() is None:
                server.send_signal(signal.SIGINT)
                server.wait(timeout=30)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('quality_jsonl', type=Path)
    parser.add_argument('output', type=Path)
    args = parser.parse_args()
    validate_capture(args.quality_jsonl)
    env = {k:v for k,v in os.environ.items() if not k.startswith('PG')}
    env.update(LC_ALL='C', PSQLRC=os.devnull)
    with args.output.open('x', buffering=1) as output:
        def record(**fields):
            print(json.dumps({'utc':datetime.now(timezone.utc).isoformat(), **fields}), file=output)
        record(type='start', quality_sha256=sha(args.quality_jsonl),
               isolation='fresh private Unix socket, TCP disabled', measured_role='fixture_reader')
        try:
            with tempfile.TemporaryDirectory(prefix='r9-age-', dir='/tmp') as scratch:
                run_reference(record, env, Path(scratch))
        except (OSError, subprocess.SubprocessError, RuntimeError, ValueError) as exc:
            record(type='exit', status=1, error=str(exc))
            raise
        record(type='exit', status=0)


if __name__ == '__main__':
    main()
