"""Run the existing foreground fixture while the scheduled expiry worker is active."""

import argparse
import asyncio
import json
import os
from pathlib import Path
import sys
import time

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(SCRIPTS / 'phase15_2'), str(SCRIPTS / 'phase15_1')]
import measure
from measure_permit_mixed import TracedTransport


EXPIRY_COLLECTION = 'maintenance_window'
REVIEW_COLLECTION = 'maintenance_review'
SCHEDULED = measure.fixture.mixed.TENANTS[0]
CONTROL = measure.fixture.mixed.TENANTS[1]


async def run(args):
    args.output.mkdir(parents=True, exist_ok=False)
    for key in tuple(os.environ):
        if key.startswith('RELAYDB_'):
            del os.environ[key]
    os.environ['RELAYDB_PERMIT_TRACE'] = '1'
    fingerprint = measure.sha(args.binary)
    with (measure.Capture(args.output / 'operations.jsonl', 'queued') as trace,
          measure.Capture(args.output / 'http.jsonl', 'queued') as http,
          measure.database(args.binary, args.backend, measure.fixture.mixed.TENANTS) as db):
        trace.emit(dict(kind='configuration', backend=args.backend, host_class='shared', rate=60,
                        duration_s=args.seconds, warmup_s=5, tenants=list(measure.fixture.mixed.TENANTS),
                        runtime_sha256=fingerprint, driver_sha256=measure.sha(Path(__file__)),
                        base_driver_sha256=measure.sha(Path(measure.__file__)),
                        sources_per_tenant=measure.fixture.mixed.SOURCES, shards=4,
                        pending_limit=measure.fixture.mixed.OUTSTANDING, connections=measure.fixture.SLOTS,
                        consolidation_review=args.consolidation_review, host=measure.host()))
        with db.running():
            credential_id = (await db.clients[SCHEDULED].capabilities())['credential_id']
        settings = db.root.parent / 'config.json'
        config = json.loads(settings.read_text())
        config['persistent_memory_expiry'] = [dict(credential_id=credential_id, collection=EXPIRY_COLLECTION,
                                                   scope='private')]
        if args.consolidation_review:
            config['persistent_memory_expiry'].append(dict(
                credential_id=credential_id, collection=REVIEW_COLLECTION, scope='private',
                consolidation_review='scheduled-review-v1'))
        settings.write_text(json.dumps(config))
        with db.running(operator=True):
            transport = TracedTransport(db.endpoint, True)
            tenants = [measure.Tenant(name, measure.Client(db.endpoint, db.keys[name], name, transport, http), False)
                       for name in measure.fixture.mixed.TENANTS]

            async def window(label, duration, first):
                return await measure.window(trace, label, 60, duration, first, measure.SCHEDULE, tenants,
                                            measure.fixture.mixed.OUTSTANDING, server_pid=db.process.pid)

            async def observe(stop):
                while not stop.is_set():
                    status = await asyncio.to_thread(measure.operator_metrics, db)
                    trace.emit(dict(kind='scheduled_expiry', sample_ns=time.monotonic_ns(),
                                    metrics=status['persistent_memory_expiry']))
                    await asyncio.sleep(1)

            try:
                if args.consolidation_review:
                    for identity in ('original', 'exact-repeat'):
                        result = await db.clients[SCHEDULED].persistent_memory(REVIEW_COLLECTION, {
                            'op': 'remember', 'id': identity, 'mutation_id': identity, 'input': {
                                'category': 'working', 'key': 'handoff', 'text': 'use the verified receipt',
                                'valid_from_ms': 1, 'source': {'kind': 'user', 'reference': 'fixture-review'}}})
                        assert result['version'] == 1
                for tenant in tenants:
                    await tenant.seed()
                await window('warmup', 5, 0)
                expires = time.time_ns() // 1_000_000 + 2500
                for name in (SCHEDULED, CONTROL):
                    result = await db.clients[name].persistent_memory(EXPIRY_COLLECTION, {
                        'op': 'remember', 'id': 'expiry', 'mutation_id': 'seed-expiry', 'input': {
                            'category': 'working', 'key': 'expiry', 'text': 'bounded temporary record',
                            'retention_until_ms': expires, 'source': {'kind': 'user', 'reference': 'fixture'}}})
                    assert result['version'] == 1

                async def operator_view(position):
                    status = await asyncio.to_thread(measure.operator_metrics, db)
                    trace.emit(dict(kind='operator', position=position, metrics=status,
                                    durable_file_bytes=measure.files(db.root), process_io=measure.process_io(db.process.pid)))
                    return status['persistent_memory_expiry']

                before = await operator_view('start')
                stop = asyncio.Event()
                poll = asyncio.create_task(observe(stop))
                try:
                    await window('measured', args.seconds, 300)
                finally:
                    stop.set()
                    await poll
                after = await operator_view('end')
                assert before['removed_revisions'] == 0 and after['removed_revisions'] == 1, after
                if args.consolidation_review:
                    assert before['consolidation_completed_reviews'] == 0, before
                    assert after['consolidation_pages'] == after['consolidation_completed_reviews'] == 1, after
                    for identity in ('original', 'exact-repeat'):
                        result = await db.clients[SCHEDULED].persistent_memory(
                            REVIEW_COLLECTION, {'op': 'inspect', 'id': identity})
                        assert result['record']['id'] == identity and result['record']['version'] == 1
                    trace.emit(dict(kind='consolidation_scope', completed_reviews=1, preserved_ids=2))
                for name, expected in ((SCHEDULED, 0), (CONTROL, 1)):
                    result = await db.clients[name].persistent_memory(EXPIRY_COLLECTION, {'op': 'purge_expired'})
                    assert result['count'] == expected, result
                trace.emit(dict(kind='expiry_isolation', configured_removed=1, control_left_for_manual_cleanup=1))
            finally:
                transport.close()
            proofs = {}
            for tenant in tenants:
                proofs[tenant.name], _ = await measure.retained(measure.Paced(db.clients[tenant.name]), tenant.start)
                trace.emit(dict(kind='before_reopen', tenant=tenant.name, **proofs[tenant.name]))
        with db.running():
            for tenant in tenants:
                trace.emit(await measure.check_recovery(tenant, db.clients[tenant.name], proofs[tenant.name]))
    assert measure.sha(args.binary) == fingerprint


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output', type=Path)
    parser.add_argument('--backend', choices=('native', 'sqlite'), required=True)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--seconds', type=int, default=45, choices=range(35, 91), metavar='35–90')
    parser.add_argument('--consolidation-review', action='store_true',
                        help='add a second scheduled scope for a durable exact-source review')
    args = parser.parse_args()
    if not __debug__:
        parser.error('qualification requires Python assertions')
    if args.consolidation_review and args.seconds < 65:
        parser.error('expiry and review need a window of at least 65 seconds')
    asyncio.run(run(args))
