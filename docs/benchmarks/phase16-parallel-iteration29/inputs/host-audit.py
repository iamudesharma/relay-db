"""Reconcile a quiet-host arm's idle samples, generator control and paging."""
import argparse
import json
from pathlib import Path
import statistics


def summarize(arm):
    fixture = json.loads((arm / 'compact.json').read_bytes())
    generator = json.loads((arm / 'generator.json').read_bytes())
    apfs = json.loads((arm / 'compact.apfs.json').read_bytes())
    samples = [json.loads(line) for line in (arm / 'host-samples.jsonl').read_text().splitlines()]
    valid = [row for row in samples if 'Swapouts' in row and 'Swapins' in row]
    start = fixture['start_epoch_us']
    end = start + fixture['duration_s'] * 1_000_000
    before = max((row for row in valid if row['epoch_us'] <= start), key=lambda row: row['epoch_us'])
    after = min((row for row in valid if row['epoch_us'] >= end), key=lambda row: row['epoch_us'])
    during = [row for row in valid if start <= row['epoch_us'] < end]
    counters = ('Pageins', 'Pageouts', 'Swapins', 'Swapouts', 'Compressions', 'Decompressions')
    intervals = list(zip([before, *during], [*during, after], strict=True))
    idle = (arm / 'host-idle-before.log').read_text().splitlines()
    return {
        'clock_qualified': fixture['clock_qualified'],
        'apfs_capture_complete': apfs['capture_complete'],
        'scoped_apfs_events': len(apfs['events']),
        'pre_arm_host_snapshot': idle,
        'generator_offers': generator['offered'],
        'generator_outcomes': generator['outcomes'],
        'native_offers': fixture['offered'],
        'native_outcomes': fixture['outcomes'],
        'host_samples_during_offers': len(during),
        'host_samples_with_missing_swap_counters': len(samples) - len(valid),
        'max_bracket_sample_gap_s': max((right['epoch_us'] - left['epoch_us']) / 1_000_000 for left, right in intervals),
        'host_page_size_bytes': before['page_size'],
        'pre_start_bracket_s': (start - before['epoch_us']) / 1_000_000,
        'post_end_bracket_s': (after['epoch_us'] - end) / 1_000_000,
        'scope': 'Host-wide counters over sampled bounds bracketing the scheduled offer interval.',
        'host_load_1_minute': {name: pick(row['load_1_5_15'][0] for row in during)
                               for name, pick in [('min', min), ('median', statistics.median), ('max', max)]},
        'host_counter_deltas': {key: after[key] - before[key] for key in counters},
        'max_swapouts_between_samples': max(right['Swapouts'] - left['Swapouts'] for left, right in intervals),
    }


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('iteration27', type=Path)
    parser.add_argument('iteration28', type=Path)
    args = parser.parse_args()
    print(json.dumps({'iteration27': summarize(args.iteration27),
                      'iteration28': summarize(args.iteration28)}, indent=2))
