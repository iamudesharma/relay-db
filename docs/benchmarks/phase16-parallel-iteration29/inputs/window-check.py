"""Export both arms' reconciled ten-second HTTP windows to CSV."""
import argparse
import csv
import json
from pathlib import Path
import sys


def rows(arm):
    report = json.loads((arm / 'window-report.json').read_bytes())
    windows = report['windows']
    if report['window_count'] != len(windows) or len(windows) != 120:
        raise ValueError('expected 120 complete ten-second windows')
    if [i for i, window in enumerate(windows) if window['write_p99_us'] >= 50000] != report['missed_window_indices']:
        raise ValueError('window thresholds disagree with the reducer')
    for i, window in enumerate(windows):
        outcomes = window['outcomes']
        if window['start_s'] != i * 10 or window['end_s'] != (i + 1) * 10 or sum(outcomes.values()) != 13000:
            raise ValueError('window does not reconcile to the scheduled load')
        yield i * 10, (i + 1) * 10, window['write_p99_us'], window['write_p99_us'] < 50000, outcomes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('iteration27', type=Path)
    parser.add_argument('iteration28', type=Path)
    args = parser.parse_args()
    output = csv.writer(sys.stdout, lineterminator='\n')
    metrics = ('write_p99_us','below_50000_us','successful_responses','generator_misses',
               'driver_queue_drops','storage_overloads')
    output.writerow(('start_s','end_s', *(f'i{iteration}_{metric}' for iteration in (27, 28) for metric in metrics)))
    for earlier, candidate in zip(rows(args.iteration27), rows(args.iteration28), strict=True):
        line = list(earlier[:2])
        for _, _, p99, passing, outcomes in (earlier, candidate):
            line.extend((p99, str(passing).lower(), *(outcomes.get(key, 0) for key in (
                'OK', 'SCHEDULING_MISS', 'DRIVER_QUEUE_DROP', 'OVERLOADED'))))
        output.writerow(line)


if __name__ == '__main__':
    main()
