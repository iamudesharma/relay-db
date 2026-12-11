import unittest

from analyze_native_wal_stalls_i22 import summarize
from summarize_wal_timeline_i14 import SYNC_BOUNDS_US


MS = 1_000_000
ORIGIN = 1_000 * MS
SUMMARY = {"start_active_ns": ORIGIN, "duration_s": 20, "clock_qualified": True,
           "binary_sha256": "fixture", "offered": 100}
SPARSE_END = {"kind": "end", "mode": "wal_stalls", "filtered_wal": 61, "dropped": 0,
              "wal_stall_threshold_ns": 16 * MS, "wal_sample_stride": 64, "commit_records": False}


def ms(offset):
    return ORIGIN + offset * MS


def checkpoint():
    return {
        "kind": "maintenance", "operation": "background_checkpoint", "shard": 1,
        "started_ns": ms(10), "finished_ns": ms(55), "data_sync_ns": 8 * MS, "metadata_sync_ns": 4 * MS,
        "checkpoint_detail": {"preparation_started_ns": ms(10), "preparation_finished_ns": ms(20),
                              "data_sync_started_ns": ms(26), "metadata_sync_started_ns": ms(45)},
    }


def wal(number, start, finish):
    return {"kind": "wal", "barrier_number": number, "sync_started_ns": ms(start),
            "sync_finished_ns": ms(finish), "bytes": 42, "rotation_ns": 0, "reclaim_ns": 0,
            "members": [{"shard": 1}]}


class NativeWalStallTest(unittest.TestCase):
    def test_control_keeps_sampled_slow_sync_once_and_not_all_tail_records(self):
        records = [wal(64, 0, 16), wal(65, 20, 37), wal(128, 40, 57), SPARSE_END]
        report = summarize(SUMMARY, records)
        self.assertEqual(report["control"]["all"]["latency_ns"]["samples"], 2)
        self.assertFalse(report["control"]["all"]["p99_has_100_samples"])
        self.assertEqual([row["barrier_number"] for row in report["stalls"]["events"]], [65, 128])
        self.assertEqual(report["selection"]["control_missing_within_observed_barrier_number_range"], 0)

    def test_start_and_inclusive_cohorts_and_cross_window_offsets(self):
        successor = {"kind": "wal_successor", "segment": 1, "started_ns": ms(30),
                     "finished_ns": ms(36), "succeeded": True}
        records = [checkpoint(), successor, wal(64, 11, 40), wal(65, 9995, 10120), SPARSE_END]
        sustained = {**SUMMARY, "missed_window_indices": [1], "windows": [
            {"start_s": 0, "write_p99_us": 47000}, {"start_s": 10, "write_p99_us": 51000},
        ]}
        report = summarize(SUMMARY, records, sustained)
        prep = report["stalls"]["at_start"]["by_phase"]
        inclusive = report["stalls"]["inclusive_overlap"]["by_phase"]
        self.assertEqual(set(prep), {"checkpoint_preparation"})
        self.assertEqual(set(inclusive), {"checkpoint_preparation", "checkpoint_data_sync", "successor_worker"})
        near = report["stalls"]["events"][0]
        self.assertEqual(near["overlap_ns_by_phase"]["checkpoint_data_sync"], 8 * MS)
        self.assertEqual(near["overlap_ns_by_phase"]["successor_worker"], 6 * MS)
        largest = report["stalls"]["largest"][0]
        self.assertEqual(largest["overlap_ns_by_phase"], {})
        self.assertEqual((largest["start_second"], largest["last_overlapping_second"]), (9, 10))
        self.assertEqual(largest["last_overlapping_ten_second_window_index"], 1)
        self.assertEqual([window["wal_stall_starts"] for window in report["ten_second_write_windows"]], [2, 0])
        self.assertEqual([window["wal_stalls_overlapping_window"]
                          for window in report["ten_second_write_windows"]], [2, 1])
        self.assertTrue(report["ten_second_write_windows"][1]["missed_write_p99_target"])

    def test_full_trace_uses_all_barriers_and_marks_legacy_checkpoint_time(self):
        legacy = checkpoint()
        del legacy["checkpoint_detail"]
        record = wal(1, 15, 20)
        del record["barrier_number"]
        report = summarize(SUMMARY, [legacy, record, {"kind": "end", "dropped": 0}])
        self.assertFalse(report["coverage"]["successor_events_available"])
        self.assertEqual(report["selection"]["mode"], "full_trace")
        cohorts = report["control"]["at_start"]["by_phase"]
        self.assertEqual(cohorts["checkpoint_timestamps_unavailable"]["latency_ns"]["samples"], 1)

    def test_rejects_record_outside_selection_criteria(self):
        with self.assertRaisesRegex(ValueError, "outside its selection criteria"):
            summarize(SUMMARY, [wal(63, 0, 16), SPARSE_END])

    def test_keeps_rotation_without_polluting_physical_stall_or_control_cohorts(self):
        rotation = {**wal(63, 0, 5), "rotation_ns": 24 * MS}
        with self.assertRaisesRegex(ValueError, "outside its selection criteria"):
            summarize(SUMMARY, [rotation, SPARSE_END])
        end = {**SPARSE_END, "wal_coordinator_maintenance": True}
        report = summarize(SUMMARY, [rotation, wal(64, 30, 40), end])
        self.assertEqual(report["control"]["all"]["latency_ns"]["samples"], 1)
        self.assertEqual(report["stalls"]["events"], [])

    def test_fixture_counter_audit_includes_drain_and_bounds_reopen_records(self):
        before = [0] * (len(SYNC_BOUNDS_US) + 1)
        before[0] = 9
        after = before.copy()
        after[0] += 120
        after[SYNC_BOUNDS_US.index(24_000)] = 2
        summary = {**SUMMARY,
                   "native_before": [{"barriers": 9, "group_diagnostics": {"commit_sync_histogram": before}}],
                   "native_after": [{"barriers": 131, "group_diagnostics": {"commit_sync_histogram": after}}]}
        records = [wal(64, 0, 17), wal(80, 20, 38), wal(128, 20_001, 20_002)]
        end = {**SPARSE_END, "filtered_wal": 119}
        report = summarize(summary, [*records, end])
        audit = report["coverage"]["fixture_barrier_accounting"]
        self.assertTrue(audit["exact_counter_and_histogram_match"])
        self.assertEqual(audit["retained_fixture_controls"], 2)
        self.assertEqual(report["coverage"]["observed_wal_syncs_starting_in_window"], 2)
        post_close = summarize(summary, [*records, wal(1, 21_000, 21_017), end])
        audit = post_close["coverage"]["fixture_barrier_accounting"]
        self.assertFalse(audit["exact_counter_and_histogram_match"])
        self.assertEqual(audit["retained_outside_fixture_counter_range"], 1)
        self.assertTrue(audit["histogram"]["every_over_threshold_bin_matches"])


if __name__ == "__main__":
    unittest.main()
