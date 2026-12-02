"""Reconcile Phase 11 mixed-workload windows with their individual arrivals."""
import argparse
from collections import Counter, defaultdict
import hashlib
import json
from pathlib import Path


def diff(start, end, keys):
    return {key: end[key] - start[key] for key in keys}


def summarize(path):
    operations = defaultdict(list)
    samples = defaultdict(list)
    result = {'capture_sha256': hashlib.sha256(path.read_bytes()).hexdigest(), 'windows': [], 'recovery': []}
    first_sequence = 0
    for line in path.open():
        row = json.loads(line)
        match row['kind']:
            case 'configuration':
                result['configuration'] = row
            case 'operation':
                operations[row['window']].append(row)
            case 'sample':
                samples[row['window']].append(row)
            case 'recovered':
                result['recovery'].append(row)
            case 'window':
                label, seconds, rate = row['window'], row['duration_s'], row['rate']
                work, memory = operations.pop(label), samples.pop(label)
                foreground = [op for op in work if op['lane'] != 'maintenance']
                assert all(first_sequence <= op['sequence'] < first_sequence + seconds * rate for op in foreground)
                successes = [op for op in foreground if op['status'] == 'ok']
                drains = [op for op in successes
                          if (op['sequence'] - first_sequence) / rate + op['elapsed_ns'] / 1e9 > seconds]
                assert row['completed'] == len(successes)
                lanes = [values for name, values in row['lanes'].items() if name != 'maintenance']
                assert row['offered'] == len(foreground) + sum(v['missed'] + v['driver_refusals'] for v in lanes)
                first_sequence += rate * seconds
                start, end = row['operator_start'], row['operator_end']
                native = None
                if end.get('native_durability'):
                    start_group = start['native_durability'][0]['stats']
                    end_group = end['native_durability'][0]['stats']
                    native = diff(start_group, end_group, ('coordinator_busy_ns', 'sync_ns', 'appended_bytes',
                                                          'barriers', 'checkpoint_notices', 'data_file_syncs'))
                    native['coordinator_busy_pct'] = 100 * native['coordinator_busy_ns'] / (seconds * 1e9)
                    native['wal_retained_bytes'] = [start_group['retained_bytes'], end_group['retained_bytes']]
                    native['wal_peak_bytes'] = end_group['peak_retained_bytes']
                    native['reservations'] = end.get('native_reservations')
                cpu0, cpu1 = row['cpu_start_end']
                io0, io1 = row['os_disk_start_end']
                maintenance = [op['value'] for op in work if op['lane'] == 'maintenance' and op['status'] == 'ok']
                result['windows'].append({
                    'window': label, 'seconds': seconds, 'rate': rate, 'pass': row['pass'],
                    'offered': row['offered'], 'completed': len(successes), 'drain_completed': len(drains),
                    'completed_in_window': len(successes) - len(drains),
                    'missed': sum(v['missed'] for v in lanes),
                    'driver_refusals': sum(v['driver_refusals'] for v in lanes),
                    'server_errors': dict(Counter(op['status'] + ('/' + op['reason'] if op['reason'] else '')
                                                  for op in foreground if op['status'] != 'ok')),
                    'voice_error_stages': dict(Counter(op['workflow_stage'] for op in foreground if op.get('workflow_stage'))),
                    'resumed_turns': row.get('resumed_turns'),
                    'peak_pending': max((s['pending'] for s in memory), default=0),
                    'rss_peak_bytes': row['peak_sampled_rss_bytes'],
                    'footprint_peak_bytes': max((s.get('physical_footprint_bytes', 0) for s in memory), default=0),
                    'cpu_counters_delta': diff(cpu0, cpu1, ('total_user', 'total_system')) if 'total_user' in cpu1 else None,
                    'os_disk_delta': diff(io0, io1, ('read_bytes', 'written_bytes')) if io0 and io1 else None,
                    'single_maintained_index_max_bytes': max(maintenance, default=None),
                    'admission_delta': row['admission_delta'], 'native': native, 'lanes': row['lanes'],
                })
    assert not operations and not samples, 'capture contains an unfinished window'
    assert len(result['recovery']) == len(result['configuration']['tenants'])
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('captures', type=Path, nargs='+')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    results = {}
    for path in args.captures:
        result = summarize(path)
        results[result['configuration']['backend']] = result
    with args.output.open('x') as stream:
        json.dump(results, stream, indent=2)
        stream.write('\n')


if __name__ == '__main__':
    main()
