import unittest

from capacity_clock import clock_discontinuities, clock_qualified, timeline_sample_us


class CapacityClockTests(unittest.TestCase):
    def test_timeline_alignment_ignores_suspend_sized_wall_gap(self):
        result = {"active_clock": "clock_uptime_raw", "start_active_ns": 10_000_000_000,
                  "start_epoch_us": 5_000_000_000}
        point = {"active_clock": "clock_uptime_raw", "active_ns": 22_000_000_000,
                 "epoch_us": 5_972_000_000}
        self.assertEqual(timeline_sample_us(result, point), 12_000_000)

    def test_reject_suspend_using_continuous_clock(self):
        first = dict(active_ns=10_000_000_000, continuous_ns=25_000_000_000,
                     epoch_us=5_000_000_000, clock_bracket_ns=400)
        next_point = dict(active_ns=11_000_000_000, continuous_ns=986_000_000_000,
                          epoch_us=5_961_000_000, clock_bracket_ns=400)
        events = clock_discontinuities([first, next_point])
        self.assertEqual([event["kind"] for event in events], ["host_suspend"])
        self.assertFalse(clock_qualified(events))

    def test_realtime_step_and_scheduler_delay_preserve_qualification(self):
        first = dict(active_ns=10_000_000_000, continuous_ns=25_000_000_000,
                     epoch_us=5_000_000_000, clock_bracket_ns=400)
        after_delay = dict(active_ns=13_000_000_000, continuous_ns=28_000_000_000,
                           epoch_us=5_003_000_000, clock_bracket_ns=400)
        shifted = dict(active_ns=14_000_000_000, continuous_ns=29_000_000_000,
                       epoch_us=4_954_000_000, clock_bracket_ns=400)
        events = clock_discontinuities([first, after_delay, shifted])
        self.assertEqual([event["kind"] for event in events], ["wall_clock_step"])
        self.assertTrue(clock_qualified(events))

    def test_legacy_fallback_and_mixed_clock_rejection(self):
        self.assertEqual(timeline_sample_us({"start_epoch_us": 800}, {"epoch_us": 1000}), 200)
        with self.assertRaisesRegex(ValueError, "shared clock"):
            timeline_sample_us({"active_clock": "clock_monotonic", "start_active_ns": 3},
                               {"active_clock": "clock_uptime_raw", "active_ns": 4})


if __name__ == "__main__":
    unittest.main()
