#!/usr/bin/env python3
"""Align same-container APFS mount events with a recorded Native WAL trace."""

import argparse
from bisect import bisect_left
from collections import Counter
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path


EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def utc_ns(utc):
    elapsed = datetime.fromisoformat(utc.replace('Z', '+00:00')) - EPOCH
    return (elapsed.days * 86_400_000_000 + elapsed.seconds * 1_000_000
            + elapsed.microseconds) * 1_000


def format_utc(ns):
    return (EPOCH + timedelta(microseconds=ns // 1_000)).isoformat().replace('+00:00', 'Z')


def read_json(source):
    return json.loads(source.read_text())


def align_wall_clock(active_ns, samples, active_times):
    index = bisect_left(active_times, active_ns)
    if index < len(samples) and active_times[index] == active_ns:
        sample = samples[index]
        return sample['epoch_us'] * 1_000, sample.get('clock_bracket_ns', 0)
    if index == 0 or index == len(samples):
        return None
    left, right = samples[index - 1:index + 1]
    width = right['active_ns'] - left['active_ns']
    wall_width = (right['epoch_us'] - left['epoch_us']) * 1_000
    if width <= 0 or wall_width <= 0:
        return None
    wall = left['epoch_us'] * 1_000 + (active_ns - left['active_ns']) * wall_width // width
    # Record observed variation between the two local clock offsets together
    # with the sampling brackets. This is a clock-quality indicator.
    variation = abs(wall_width - width) + max(left.get('clock_bracket_ns', 0),
                                              right.get('clock_bracket_ns', 0)) + 1_000
    return wall, variation


def mount_intervals(events):
    pending = {}
    intervals = []
    unmatched = []
    for row in sorted(events, key=lambda event: event['epoch_us']):
        device = row['device']
        if row['kind'] == 'mount_start':
            if device in pending:
                unmatched.append(pending[device])
            pending[device] = row
        if row['kind'] == 'mount_complete':
            start = pending.pop(device, None)
            if start is None:
                unmatched.append(row)
            else:
                intervals.append({
                    'device': device,
                    'actor': start['actor'],
                    'start_utc': start['utc'],
                    'finish_utc': row['utc'],
                    'start_epoch_us': start['epoch_us'],
                    'finish_epoch_us': row['epoch_us'],
                })
    unmatched.extend(pending.values())
    return intervals, unmatched


def analyze(capacity, timeline, wal, host):
    if not capacity['clock_qualified'] or capacity['clock_discontinuities']:
        raise ValueError('WAL and offer clocks did not qualify')
    samples = [row for row in timeline if row.get('active_clock') == capacity['active_clock']]
    active_times = [row['active_ns'] for row in samples]
    if len(samples) < 2 or any(right <= left for left, right in zip(active_times, active_times[1:])):
        raise ValueError('server timeline needs consecutive, ordered clock samples')

    intervals, unmatched = mount_intervals(host['events'])
    has_capture = host['capture_complete']
    capture_start = utc_ns(host['start_utc'])
    capture_end = utc_ns(host['end_utc'])
    observed = []
    for stall in wal['stalls']['events']:
        started = align_wall_clock(stall['sync_started_ns'], samples, active_times)
        finished = align_wall_clock(stall['sync_finished_ns'], samples, active_times)
        detail = {key: stall[key] for key in (
            'barrier_number', 'start_offset_ns', 'finish_offset_ns', 'physical_sync_ns',
            'ten_second_window_index', 'last_overlapping_ten_second_window_index',
        )}
        detail['native_overlap_ns_by_phase'] = stall['overlap_ns_by_phase']
        detail['host_log_covers_entire_sync'] = bool(
            has_capture and started and finished and capture_start <= started[0] <= finished[0] <= capture_end
        )
        detail['apfs_mount_overlaps'] = []
        if started is not None and finished is not None:
            wall_start, left_variation = started
            wall_end, right_variation = finished
            detail['sync_start_utc'] = format_utc(wall_start)
            detail['sync_finish_utc'] = format_utc(wall_end)
            detail['largest_clock_offset_variation_ns'] = max(left_variation, right_variation)
            if has_capture:
                for interval in intervals:
                    mount_start = interval['start_epoch_us'] * 1_000
                    mount_end = interval['finish_epoch_us'] * 1_000
                    overlap = min(mount_end, wall_end) - max(mount_start, wall_start)
                    if overlap > 0:
                        detail['apfs_mount_overlaps'].append({**interval, 'wall_overlap_ns': overlap})
        observed.append(detail)

    correlated = [row for row in observed if row['apfs_mount_overlaps']]
    correlated_by_window = Counter(
        index for row in correlated for index in range(row['ten_second_window_index'],
                                                        row['last_overlapping_ten_second_window_index'] + 1)
    )
    windows = [{**row, 'long_wal_syncs_overlapping_apfs_mounts': correlated_by_window[row['index']]}
               for row in wal['ten_second_write_windows']]
    above_target = sorted((row for row in observed if row['physical_sync_ns'] > 50_000_000),
                          key=lambda row: -row['physical_sync_ns'])
    return {
        'host_log_capture_complete': has_capture,
        'host_capture_start_utc': host['start_utc'],
        'host_capture_end_utc': host['end_utc'],
        'apfs_container': host['apfs_container'],
        'same_container_mount_intervals': intervals,
        'unmatched_mount_events': unmatched,
        'long_wal_syncs_traced': len(observed),
        'long_wal_syncs_covered_by_host_log': sum(row['host_log_covers_entire_sync'] for row in observed),
        'wal_syncs_above_50_ms': above_target,
        'long_wal_syncs_overlapping_apfs_mounts': correlated,
        'ten_second_write_windows': windows,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('prefix', type=Path, help='capacity capture prefix')
    parser.add_argument('host_capture', type=Path)
    args = parser.parse_args()
    with args.prefix.with_suffix('.timeline.jsonl').open() as timeline:
        print(json.dumps(analyze(read_json(args.prefix.with_suffix('.json')),
                                 map(json.loads, timeline),
                                 read_json(args.prefix.with_suffix('.wal-stalls.json')),
                                 read_json(args.host_capture)), indent=2))


if __name__ == '__main__':
    main()
