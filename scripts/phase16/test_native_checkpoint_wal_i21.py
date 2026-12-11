import unittest

from analyze_native_checkpoint_wal_i21 import checkpoint_indices, summarize, wal_sync_by_start_state


MS = 1_000_000
ORIGIN = 1_000 * MS
SUMMARY = {"start_active_ns": ORIGIN, "http_origin_active_ns": ORIGIN,
           "duration_s": 10, "shards": 1, "clock_qualified": True}
END = {"kind": "end", "dropped": 0}


def ms(offset):
    return ORIGIN + offset * MS


def checkpoint():
    return {
        "kind": "maintenance", "operation": "background_checkpoint", "shard": 1,
        "started_ns": ms(8), "finished_ns": ms(83), "forced": False, "succeeded": True,
        "data_sync_ns": 10 * MS, "metadata_sync_ns": 3 * MS, "wal_reset_ns": MS,
        "checkpoint_detail": {
            "preparation_started_ns": ms(10), "preparation_finished_ns": ms(25),
            "dirty_flush": {"started_ns": ms(12), "elapsed_ns": 9 * MS, "pages": 42},
            "worker_started_ns": ms(28), "worker_finished_ns": ms(48),
            "data_sync_started_ns": ms(30), "metadata_sync_started_ns": ms(45),
            "completion_started_ns": ms(80), "publication_started_ns": ms(81),
            "publication_finished_ns": ms(82),
        },
    }


def wal(shard, queued, sync_start, sync_finish):
    return {
        "kind": "wal", "members": [{"shard": shard, "queued_ns": ms(queued), "prepare_ns": MS, "transactions": 2}],
        "received_ns": ms(sync_start - 5), "formed_ns": ms(sync_start - 4),
        "framing_started_ns": ms(sync_start - 2), "append_started_ns": ms(sync_start - 1),
        "sync_started_ns": ms(sync_start), "sync_finished_ns": ms(sync_finish), "finished_ns": ms(sync_finish + 1),
        "bytes": 32, "rotation_ns": 0, "reclaim_ns": 0,
    }


def commit(sequence, started, wal_start, wal_end, finished):
    return {"kind": "commit", "shard": 1, "first_sequence": sequence,
            "started_ns": ms(started), "wal_started_ns": ms(wal_start), "wal_finished_ns": ms(wal_end),
            "finished_ns": ms(finished), "prepare_ns": 0, "stage_ns": 0, "serialize_ns": 0,
            "checkpoint_wait_ns": 0, "writeback_ns": 0, "publish_ns": 0}


def http(request, started=54):
    return {"request": request, "outcome": "OK", "due_active_ns": ms(0), "issued_active_ns": ms(0),
            "sent_active_ns": ms(1), "done_active_ns": ms(started + 27),
            "server_timing": f'writer_service;dur=26, arrival_elapsed_ns;desc="{5 * MS}", '
                             f'writer_enqueued_elapsed_ns;desc="{9 * MS}", '
                             f'writer_started_elapsed_ns;desc="{started * MS}"'}


class CheckpointWalTest(unittest.TestCase):
    def test_queue_overlaps_foreground_phases_and_earlier_syncs(self):
        native = [checkpoint(), wal(2, 14, 21, 40), wal(2, 40, 49, 62), wal(1, 60, 68, 74),
                  commit(1, 55, 58, 76, 78), END]
        report = summarize(SUMMARY, native, [http(9)])
        write = report["largest_writes"][0]
        self.assertEqual(write["group_join"], "matched")
        self.assertEqual(write["wal_join"], "matched")
        times = write["times"]
        self.assertEqual(times["writer_queue_ns"], 45 * MS)
        self.assertEqual(times["writer_queue_overlapping_shard_foreground_work_ns"], 15 * MS)
        self.assertEqual(times["writer_queue_overlapping_any_checkpoint_barrier_ns"], 13 * MS)
        self.assertEqual(times["writer_queue_overlapping_earlier_physical_sync_ns"], 24 * MS)
        self.assertEqual(times["wal_queue_overlapping_earlier_physical_sync_ns"], 2 * MS)
        self.assertEqual(times["wal_member_wait_before_group_receive_ns"], 3 * MS)
        self.assertEqual(times["wal_member_wait_in_group_formation_ns"], MS)
        self.assertEqual(report["missed_ten_second_windows"][0]["tail_at_least_50_ms"]["requests"], 1)
        self.assertEqual(report["wal_window_time"]["phase_wall_ns"]["physical_sync"], 38 * MS)
        self.assertEqual(report["wal_window_time"]["group_widths"], {1: 3})

    def test_sync_cohort_uses_start_even_if_phase_begins_before_sync_ends(self):
        event = checkpoint()
        phases, _ = checkpoint_indices([event])
        groups = [wal(1, 0, 9, 12), wal(1, 20, 25, 29), wal(1, 25, 30, 38), wal(1, 40, 45, 48)]
        result = wal_sync_by_start_state(groups, phases, [event])
        self.assertEqual(result["neither_preparation_nor_sync"]["samples"], 2)
        self.assertEqual(result["data_sync"]["p99"], 8 * MS)
        self.assertEqual(result["metadata_sync"]["p99"], 3 * MS)
        self.assertNotIn("preparation", result)

    def test_unavailable_legacy_phases_and_ambiguous_http_join(self):
        event = checkpoint()
        del event["checkpoint_detail"]
        native = [event, wal(1, 60, 68, 74), commit(1, 55, 58, 76, 78), commit(2, 78, 78, 79, 80), END]
        missing_header = {**http(12), "server_timing": None}
        report = summarize(SUMMARY, native, [http(10), http(11, started=100), missing_header])
        coverage = report["coverage_and_latency"]
        self.assertEqual(coverage["writer_span"], {"valid": 2, "missing": 1})
        self.assertEqual(coverage["group_join"], {"ambiguous": 1, "missing": 1, "unavailable": 1})
        self.assertEqual(coverage["wal_join"], {"unavailable": 3})
        self.assertIsNone(report["checkpoint_barrier_wall_ns"])
        self.assertEqual(report["wal_sync_by_checkpoint_state_at_sync_start"]
                         ["checkpoint_timestamps_unavailable"]["samples"], 1)


if __name__ == "__main__":
    unittest.main()
