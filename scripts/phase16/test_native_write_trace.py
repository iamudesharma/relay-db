import unittest

from analyze_native_writes_i16 import Intervals, parse_timing


class NativeTraceTest(unittest.TestCase):
    def test_overlapping_work_is_counted_once(self):
        intervals = Intervals([{"started_ns": a, "finished_ns": b}
                               for a, b in [(17, 25), (4, 10), (7, 15), (4, 8)]])
        self.assertEqual(intervals.overlap(5, 20), 13)
        self.assertEqual(intervals.overlap(15, 17), 0)

    def test_timing_uses_integer_offsets_and_millisecond_durations(self):
        header = 'writer_service;dur=0.125, arrival_elapsed_ns;desc="14000", arrival_unix_ns;desc="12"'
        self.assertEqual(parse_timing(header), ({"writer_service": 125_000}, {"arrival": 14_000}))
        self.assertEqual(parse_timing(""), ({}, {}))
