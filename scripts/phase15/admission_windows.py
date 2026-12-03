"""Reconcile scheduling gaps and returned errors in short workload intervals."""

import argparse
from collections import Counter
from hashlib import sha256
import json
import math
from pathlib import Path
import statistics


def p95(values):
    return sorted(values)[math.ceil(.95 * len(values)) - 1] if values else None


def summarize_window(window, operations, samples, first, interval):
    rate, seconds = window['rate'], window['duration_s']
    windows = []
    for start in range(0, seconds, interval):
        end = min(start + interval, seconds)
        low, high = first + rate*start, first + rate*end
        attempts = [row for row in operations if low <= row['sequence'] < high]
        assert len({row['sequence'] for row in attempts}) == len(attempts)
        tick = [sample for sample in samples if start <= sample['elapsed_s'] < end]
        errors = Counter((r['status'] + ('/' + r['reason'] if r['reason'] else ''))
                         for r in attempts if r['status'] != 'ok')
        context = [r['elapsed_ns']/1e6 for r in attempts if r['status'] == 'ok' and r['lane'] == 'context']
        windows.append(dict(start_s=start, end_s=end, offered=high-low, attempted=len(attempts),
                            unstarted=high-low-len(attempts), errors=dict(errors),
                            context_p95_ms=p95(context), dispatch_p95_ms=p95([r['dispatch_ns']/1e6 for r in attempts]),
                            host_load1_median=statistics.median(r['load'][0] for r in tick) if tick else None,
                            sample_rss_peak_bytes=max((r.get('resident_bytes', 0) for r in tick), default=0)))
    lanes = [row for name, row in window['lanes'].items() if name != 'maintenance']
    missed = sum(row['missed'] for row in lanes)
    refused = sum(row['driver_refusals'] for row in lanes)
    assert missed + refused == sum(row['unstarted'] for row in windows)
    assert window['completed'] + sum(sum(row['errors'].values()) for row in windows) + missed + refused == window['offered']
    return dict(window=window['window'], missed=missed, driver_refused=refused,
                admission_delta=window['admission_delta'], intervals=windows)


def summarize(path, interval):
    first, operations, samples = 0, [], []
    report = dict(path=str(path), sha256=sha256(path.read_bytes()).hexdigest(), windows=[])
    for line in path.open():
        row = json.loads(line)
        if row['kind'] == 'operation' and row['lane'] != 'maintenance':
            operations.append(row)
        elif row['kind'] == 'sample':
            samples.append(row)
        elif row['kind'] == 'window':
            report['windows'].append(summarize_window(row, operations, samples, first, interval))
            first += row['offered']
            operations, samples = [], []
    assert not operations and not samples
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('capture', type=Path)
    parser.add_argument('output', type=Path)
    parser.add_argument('--interval', type=int, default=60)
    args = parser.parse_args()
    if not 1 <= args.interval <= 3600:
        parser.error('interval must be 1 to 3600 seconds')
    with args.output.open('x') as stream:
        json.dump(summarize(args.capture, args.interval), stream, indent=2)
        stream.write('\n')
