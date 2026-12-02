"""Reconcile instrumented HTTP timing with every offered memory workload."""
import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'phase11'))
from hotpot_bench import percentile
from summarize_mixed import summarize

NANOSECONDS = ('thread_wait_ns','pool_wait_ns','connect_ns','wire_ns','elapsed_ns')
MILLISECONDS = ('auth_ms','decode_ms','dispatch_ms','reader_queue_ms','reader_service_ms')


def join(workload, trace):
    report = summarize(workload)
    attempts = {}
    for line in workload.open():
        row = json.loads(line)
        if row['kind']=='operation' and row['lane']!='maintenance':
            attempts[row['tenant'],row['lane'],row['sequence']] = row['window']
    transactions = defaultdict(list)
    seen = set()
    orphaned = 0
    maintenance = 0
    for line in trace.open():
        row = json.loads(line)
        assert row['kind']=='http'
        lane, serial = row['workflow']
        if lane=='maintenance':
            maintenance += 1
            continue
        key = (row['tenant'],lane,serial)
        if key not in attempts:
            orphaned += 1
            continue
        seen.add(key)
        transactions[attempts[key],lane].append(row)
    assert not orphaned
    assert seen==set(attempts),set(attempts)-seen
    report['trace'] = {
        'maintenance_http_calls':maintenance,
        'matched_workflows':len(seen),
        'lanes':{},
    }
    for (window,lane),rows in transactions.items():
        entries = report['trace']['lanes'].setdefault(window,{})
        entries[lane] = {
            'requests':len(rows), 'reused':sum(r.get('connection_reused',False) for r in rows),
            'errors':dict(Counter(r['status'] + ('/'+r['reason'] if r['reason'] else '')
                                  for r in rows if r['status']!='ok')),
            'reader_refusals':sum(r.get('reader_refused',0) for r in rows),
            'reader_calls':sum(r.get('reader_calls',0) for r in rows),
            'p95_ms':{name:percentile([r[name] / (1e6 if name in NANOSECONDS else 1)
                                       for r in rows if name in r],95)
                      for name in (*NANOSECONDS,*MILLISECONDS)},
        }
    return report


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('workload',type=Path)
    p.add_argument('trace',type=Path)
    p.add_argument('output',type=Path)
    a = p.parse_args()
    with a.output.open('x') as stream:
        json.dump(join(a.workload,a.trace),stream,indent=2)
        stream.write('\n')


if __name__ == '__main__':
    main()
