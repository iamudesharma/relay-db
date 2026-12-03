"""Reconcile raw acceptance, schedules, recall, event recovery and measured process resource use."""
import argparse
import datetime as dt
import hashlib
import json
import math
from pathlib import Path
from statistics import median


def read(path):
    return [json.loads(s) for s in path.read_text().splitlines()]


def summarize(case, records, host):
    def one(kind):
        rows = [r for r in records if r['type'] == kind]
        assert len(rows) == 1, (kind, len(rows))
        return rows[0]

    assert one('exit')['status'] == 0
    start = one('search_window_start')
    end = one('search_window_end')
    elapsed = end['window_elapsed_ns'] / 1e9
    assert elapsed >= start['seconds']
    times = {r['operation']: r for r in records if r['type'] == 'timing'}
    offers = {r['operation']: r for r in records if r['type'] == 'search_acceptance'}
    schedules = {r['lane']: r for r in records if r['type'] == 'search_schedule'}
    lanes = dict(foreground='foreground_scheduled_durable_turn', ranking='exact',
                 event_replay='scheduled_event_replay', background_ingest='scheduled_background_batch',
                 maintenance='scheduled_index_rebuild')
    for lane, op in lanes.items():
        assert schedules[lane]['scheduled'] == offers[op]['offered'] + schedules[lane]['missed_arrivals']
    timing = {}
    for op, a in offers.items():
        assert a['offered'] == a['completed'] + a['refused']
        assert a['completed'] == times.get(op, {}).get('samples', 0)
        row = {k: a[k] for k in ('offered', 'completed', 'refused')}
        if op in times:
            ns = sorted(times[op]['samples_ns'])
            assert len(ns) == a['completed']
            for p in (50, 95, 99):
                value = ns[math.ceil(len(ns)*p/100)-1]
                assert abs(times[op][f'p{p}_us'] * 1000 - value) < 0.01
                row[f'p{p}_ms'] = value / 1e6
        timing[op] = row
    re = one('search_recovery')
    assert re['acknowledged_batches'] == re['ordered_audit_events'] == re['complete_four_event_transactions'] == end['acknowledged_bulk']
    assert re['voice_turn_events'] == end['acknowledged_turns']
    assert re['replayed_events'] == 4 * re['acknowledged_batches'] + re['voice_turn_events']
    assert re['exact_before_rebuild'] and re['verified_rebuilt_ann']
    quality = [r for r in records if r['type'] == 'search_quality']
    assert len(quality) == 2 and all(r['evidence_verified'] == r['returned'] and r['constraint_violations'] == 0 for r in quality)
    ann = next(q for q in quality if q['lane'] == 'ranking')
    assert ann['actual_ann_queries'] and ann['ann_possible_at_5'] == 5 * ann['actual_ann_queries']
    epoch = dt.datetime.fromisoformat(one('start')['utc']).timestamp()
    samples = [r for r in records if r['type'] == 'process' and 'resident_bytes' in r and
               start['unix_ms'] <= (epoch + r['elapsed_s']) * 1000 < end['unix_ms']]
    assert len(samples) >= elapsed * 0.75
    footprint = [r['physical_footprint_bytes'] for r in samples if 'physical_footprint_bytes' in r]
    ticks = host['mach_tick_to_ns']
    cpu = None
    if ticks and 'total_user' in samples[0] and 'total_system' in samples[0]:
        first, last = samples[0], samples[-1]
        span = last['elapsed_s'] - first['elapsed_s']
        user, system = [((last[k]-first[k]) * ticks[0] / ticks[1]) / 1e9 for k in ('total_user','total_system')]
        cpu = dict(sampled_wall_s=span, user_s=user, system_s=system, mean_cores=(user+system)/span)
    resource = dict(samples=len(samples), rss_peak_bytes=max(r['resident_bytes'] for r in samples),
                    rss_median_bytes=median(r['resident_bytes'] for r in samples),
                    footprint_peak_bytes=max(footprint, default=None), sampled_cpu=cpu,
                    whole_process_peak_rss_bytes=one('exit')['process_peak_rss_bytes'],
                    whole_process_user_s=one('exit')['process_user_s'], whole_process_system_s=one('exit')['process_system_s'])
    logical = end['total_encoded_mutation_args_bytes']
    assert logical == end['bulk_encoded_input_bytes'] + end['voice_encoded_input_bytes']
    if case.startswith('sqlite/'):
        io = end['sqlite_vfs']
        writes = dict(zip(io['classes'], io['successful_xwrite_bytes_by_class'], strict=True))
        persistence = dict(data_bytes=writes['database'], wal_bytes=writes['wal'], all_class_bytes=writes,
                           sqlite_vfs_sync=dict(zip(io['columns'], io['total'], strict=True)))
    else:
        ns = {r['phase']: r for r in records if r['type']=='native_counters'}
        before, after = ns['search_window_start'], ns['search_window_end']
        def delta(key):
            return after[key]-before[key]
        persistence = dict(data_bytes=delta('data_write_bytes'),wal_bytes=delta('appended_wal_bytes'),
            decoded_wal_bytes=delta('logical_wal_bytes'), barriers=delta('barriers'),
            coordinator_busy_fraction=delta('coordinator_busy_ns')/end['window_elapsed_ns'],
            commit_sync_fraction=delta('commit_sync_ns')/end['window_elapsed_ns'],
            checkpoints=delta('checkpoint_count'), retained_wal_at_window_start=before['retained_wal_bytes'],
            retained_wal_at_window_end=after['retained_wal_bytes'], reservations_at_window_end=after['global_memory'])
    persistence['wal_and_data_per_encoded_mutation_byte'] = (persistence['data_bytes'] + persistence['wal_bytes']) / logical
    rebuilds = [r for r in records if r['type']=='search_rebuild']
    return dict(case=case, wall_seconds=elapsed, scheduled={k:{n:s[n] for n in ('scheduled','missed_arrivals')} for k,s in schedules.items()},
                operations=timing, recovered_events=re['replayed_events'], full_bulk_event_chains=re['complete_four_event_transactions'],
                acknowledged_turns=re['voice_turn_events'], actual_ann_searches=ann['actual_ann_queries'],
                fallback_searches=sum(r['fallback_plans'] for r in quality), ann_recall_at_5=ann['ann_hits_at_5']/ann['ann_possible_at_5'],
                evidence_hits=sum(r['evidence_verified'] for r in quality), hard_constraint_violations=sum(r['constraint_violations'] for r in quality),
                index_retained_bytes_range=[min(r['retained_bytes'] for r in rebuilds),max(r['retained_bytes'] for r in rebuilds)],
                encoded_mutation_args_bytes=logical, physical_file_sizes_at_close=one('complete')['file_sizes_bytes'],
                window_persistence=persistence, process=resource)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('capture', type=Path)
    parser.add_argument('host_observations', type=Path)
    args = parser.parse_args()
    raw = read(args.capture)
    host = read(args.host_observations)
    assert host[-1]['exit'] == 0
    env = raw[0]
    print(json.dumps(dict(sha256=hashlib.sha256(args.capture.read_bytes()).hexdigest(),
                          binary_sha256=env['binary_sha256'], host_observations_sha256=hashlib.sha256(args.host_observations.read_bytes()).hexdigest())))
    for case in env['workloads']:
        records = [r for r in raw if r.get('case',r.get('workload')) == case]
        print(json.dumps(summarize(case, records, host[0]),sort_keys=True))
