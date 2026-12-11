import unittest

from analyze_apfs_wal_i24 import analyze, format_utc, mount_intervals, utc_ns


ORIGIN = utc_ns('2026-12-04T11:57:02Z')


def event(kind, offset_ns, device='disk3s3'):
    at = ORIGIN + offset_ns
    return {'kind': kind, 'device': device, 'actor': 'MobileSoftwareUpdate',
            'epoch_us': at // 1_000, 'utc': format_utc(at)}


class ApfsWalTest(unittest.TestCase):
    def report(self, captured=True):
        capacity = {'clock_qualified': True, 'clock_discontinuities': [], 'active_clock': 'raw'}
        timeline = [
            {'active_clock': 'raw', 'active_ns': 100_000_000_000, 'epoch_us': ORIGIN // 1_000,
             'clock_bracket_ns': 1_000},
            {'active_clock': 'raw', 'active_ns': 101_000_000_000,
             'epoch_us': (ORIGIN + 1_002_000_000) // 1_000, 'clock_bracket_ns': 1_500},
        ]
        stall = {'barrier_number': 1, 'sync_started_ns': 100_500_000_000,
                 'sync_finished_ns': 100_900_000_000, 'start_offset_ns': 500_000_000,
                 'finish_offset_ns': 900_000_000, 'physical_sync_ns': 400_000_000,
                 'ten_second_window_index': 0, 'last_overlapping_ten_second_window_index': 0,
                 'overlap_ns_by_phase': {}}
        window = {'index': 0, 'write_p99_us': 350_000, 'missed_write_p99_target': True}
        wal = {'stalls': {'events': [stall]}, 'ten_second_write_windows': [window]}
        host = {'apfs_container': 'disk3', 'capture_complete': captured,
                'start_utc': format_utc(ORIGIN), 'end_utc': format_utc(ORIGIN + 2_000_000_000),
                'events': [event('mount_start', 501_000_000), event('mount_complete', 950_000_000)]}
        return analyze(capacity, timeline, wal, host)

    def test_correlates_sync_across_wall_clock_drift(self):
        report = self.report()
        stall, = report['wal_syncs_above_50_ms']
        overlap, = stall['apfs_mount_overlaps']
        self.assertEqual(stall['sync_start_utc'], '2026-12-04T11:57:02.501000Z')
        self.assertEqual(overlap['wall_overlap_ns'], 400_800_000)
        window, = report['ten_second_write_windows']
        self.assertEqual(window['long_wal_syncs_overlapping_apfs_mounts'], 1)
        self.assertTrue(window['missed_write_p99_target'])

    def test_incomplete_host_capture_preserves_window_results(self):
        report = self.report(captured=False)
        self.assertEqual(report['long_wal_syncs_covered_by_host_log'], 0)
        self.assertEqual(report['long_wal_syncs_overlapping_apfs_mounts'], [])
        self.assertEqual(report['ten_second_write_windows'][0]['write_p99_us'], 350_000)

    def test_mount_completion_matches_same_volume(self):
        start = event('mount_start', 100_000_000)
        other = event('mount_complete', 200_000_000, device='disk3s1')
        done = event('mount_complete', 300_000_000)
        mounts, unmatched = mount_intervals([done, other, start])
        self.assertEqual(len(mounts), 1)
        self.assertEqual(mounts[0]['finish_epoch_us'], done['epoch_us'])
        self.assertEqual(unmatched, [other])
