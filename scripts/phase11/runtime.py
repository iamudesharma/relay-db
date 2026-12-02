"""Disposable, authenticated loopback runtime shared by the Phase 11 drivers."""
import asyncio
import contextlib
import hashlib
import json
import os
from pathlib import Path
import signal
import secrets
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'scripts'))
sys.path.insert(0, str(ROOT / 'sdks/python'))
from relaydb import RelayClient
from verify_portable_agent import read_lines


def sha(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


class Server:
    def __init__(self, binary, root, backend, tenants):
        self.root = Path(root) / 'db'
        config = Path(root) / 'config.json'
        config.write_text(json.dumps({'initial_shards': 4, 'readers_per_shard': 1}))
        self.cli = [str(Path(binary).resolve()), '--config', str(config), '--data-dir', str(self.root)]
        if backend == 'native':
            self.cli.extend(('--native-storage', '--global-wal'))
        self.local('init')
        self.keys = {name: self.local('tenant-create', name)['api_key'] for name in tenants}

    def local(self, *args):
        result = subprocess.run([*self.cli, *args], cwd=ROOT, text=True, capture_output=True, timeout=30)
        if result.returncode:
            raise RuntimeError(f'{args[0]} exited {result.returncode}: {result.stderr}')
        return json.loads(result.stdout)

    @contextlib.contextmanager
    def running(self, operator=False):
        cmd = [*self.cli, 'serve', '--listen', '127.0.0.1:0']
        env = os.environ.copy()
        if operator:
            self.operator_key = "relaydb-operator-" + secrets.token_hex(32)
            env['RELAYDB_STUDIO_OPERATOR_KEY'] = self.operator_key
            cmd.extend(('--studio-operator-listen', '127.0.0.1:0'))
        proc = subprocess.Popen(cmd, cwd=ROOT, env=env, text=True,
                                stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        try:
            self.process = proc
            startup = read_lines(proc.stderr)
            announced = startup.get(timeout=20).strip()
            if not announced.startswith('RelayDB listening on '):
                raise RuntimeError(f'unexpected server startup output: {announced}')
            self.endpoint = 'http://' + announced.split()[-1]
            if operator:
                announcement = startup.get(timeout=20).strip()
                if not announcement.startswith('Studio operator listening on '):
                    raise RuntimeError(f'unexpected operator startup output: {announcement}')
                self.operator_endpoint = announcement.split()[-1].split('/studio/operator', 1)[0]
            self.clients = {name: RelayClient(self.endpoint, token) for name, token in self.keys.items()}
            yield self
        finally:
            if proc.poll() is None:
                proc.send_signal(signal.SIGINT)
            try:
                rc = proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=10)
                raise
            if rc:
                raise RuntimeError(f'isolated server exited with {rc}')
            proc.stderr.close()


@contextlib.contextmanager
def database(binary, backend, tenants=('bench',)):
    with tempfile.TemporaryDirectory(prefix='relaydb-phase11-') as root:
        yield Server(binary, root, backend, tenants)


class Paced:
    """Single-credential pacing for sequential setup and reproducible quality cases."""
    def __init__(self, client, interval=0.0125):
        self.client = client
        self.interval = interval
        self.next = 0.0

    async def wait(self):
        delay = self.next - time.monotonic()
        if delay > 0:
            await asyncio.sleep(delay)
        self.next = time.monotonic() + self.interval

    async def call(self, fn, *args):
        await self.wait()
        return await fn(*args)

    async def graph(self, collection, op, **fields):
        return await self.call(self.client.graphrag, collection, dict(op=op, **fields))

    async def search(self, collection, op, **fields):
        return await self.call(self.client.search, collection, dict(op=op, **fields))


async def upload(paced, collection, source, data, *, version=1, **metadata):
    job = f'job-{source}-{version}'
    common = {'source_id': source, 'job_id': job}
    await paced.graph(collection, 'begin', **common, version=version, parts=len(data), **metadata)
    for part, chunk in enumerate(data):
        await paced.graph(collection, 'stage', **common, part=part, data=chunk)
    reply = await paced.graph(collection, 'publish', **common)
    return reply['state']['published']
