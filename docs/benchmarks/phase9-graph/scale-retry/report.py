"""Reconcile bounded-retry write attempts separately from logical batch completions."""
import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path


def describe(case, rows):
    _, _, nodes, edges = case.split('/')
    n, e = int(nodes), int(edges)
    refused = [r for r in rows if r['type'] == 'ingest_refusal']
    keys = Counter(r['key'] for r in refused)
    for key, attempts in keys.items():
        actual = [r['attempt'] for r in refused if r['key'] == key]
        if actual != list(range(1, attempts+1)) or attempts > 16:
            raise ValueError(f'unreconciled retry sequence: {key} {actual}')
    end, = [r for r in rows if r['type'] == 'exit']
    status = end['status']
    total = (n+31)//32 + (e+31)//32
    result = {'case':case, 'exit':status, 'expected_logical_ingest_batches':total,
              'completed_logical_ingest_batches':None if status else total,
              'write_submissions':None if status else total+len(refused),
              'refused_submissions':len(refused), 'batches_with_refusal':len(keys),
              'max_refusals_for_one_batch':max(keys.values(), default=0),
              'first_refused_key':refused[0]['key'] if refused else None,
              'last_refused_key':refused[-1]['key'] if refused else None}
    batches = {r['operation']:r for r in rows if r['type']=='timing'}
    recovered = []
    for key, attempts in keys.items():
        _, kind, first = key.split('-')
        plan = batches.get('node_batch_ingest' if kind == 'n' else 'atomic_edge_batch_ingest')
        if plan is None:
            continue
        elapsed = plan['samples_ns'][int(first)//32]
        first_refusal = next(r['elapsed_ns'] for r in refused if r['key']==key)
        recovered.append({'key':key, 'refused_attempts':attempts, 'total_logical_batch_ms':elapsed/1e6,
                          'first_refusal_ms':first_refusal/1e6,
                          'elapsed_after_first_refusal_ms':(elapsed-first_refusal)/1e6})
    result['retried_batches_with_durable_completion'] = recovered
    counters = [r['native'] for r in refused if 'native' in r]
    if counters:
        fields = ('shared_rejected_groups','shared_failed_groups','checkpoint_write_refusals',
                  'preparation_rejections','checkpoint_failures','retained_wal_bytes','local_wal_bytes',
                  'checkpoints','rotations','reclaimed_segments')
        result['max_sample_at_refusal'] = {k:max(c[k] for c in counters) for k in fields}
        result['any_recovery_required_at_refusal'] = any(c['recovery_required'] for c in counters)
        result['runtime_memory_at_refusals'] = {'budget_bytes':max(c['global_memory'][0] for c in counters),
             'max_reserved_bytes':max(c['global_memory'][1] for c in counters),
             'max_high_water_bytes':max(c['global_memory'][2] for c in counters)}
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('capture', type=Path, nargs='+')
    for path in parser.parse_args().capture:
        groups = defaultdict(list)
        with path.open() as f:
            for line in f:
                row = json.loads(line)
                if row['type'] in ('ingest_refusal','exit') or (row['type']=='timing' and row['operation'] in ('node_batch_ingest','atomic_edge_batch_ingest')):
                    groups[row.get('workload') or row['case']].append(row)
        for case, rows in groups.items():
            print(json.dumps(describe(case, rows)))


if __name__ == '__main__':
    main()
