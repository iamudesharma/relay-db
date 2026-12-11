import unittest

from analyze_native_writeback_i17 import summarize, writeback_interval


MS = 1_000_000
ORIGIN = 1_000 * MS


def phase(start_ms=None, elapsed_ms=0, pages=0):
    return dict(
        started_ns=None if start_ms is None else ORIGIN + start_ms * MS,
        elapsed_ns=elapsed_ms * MS, pages=pages, positioned_writes=pages,
        positioned_write_ns=elapsed_ms * MS, max_positioned_write_ns=elapsed_ms * MS,
        cache_lock_wait_ns=0, cache_lock_held_ns=0,
    )


def commit(sequence, start_ms, writeback_start_ms, writeback_ms, finish_ms, **detail):
    row = dict(kind="commit", shard=1, first_sequence=sequence, transactions=1,
               started_ns=ORIGIN + start_ms * MS, finished_ns=ORIGIN + finish_ms * MS,
               wal_started_ns=ORIGIN + (writeback_start_ms + writeback_ms + 1) * MS,
               writeback_ns=writeback_ms * MS)
    if detail:
        row["writeback_detail"] = dict(started_ns=ORIGIN + writeback_start_ms * MS,
                                       dirty_limit=256, dirty_before=256, dirty_needed=32,
                                       flush_limit=64, staged_pages=32, cache_probe_ns=63,
                                       **detail)
    return row


def http(request, enqueued_ms, started_ms, service_ms):
    return dict(request=request, outcome="OK", due_active_ns=ORIGIN + 1,
                sent_active_ns=ORIGIN + 2, done_active_ns=ORIGIN + (started_ms + service_ms + 1) * MS,
                server_timing=f'arrival_elapsed_ns;desc="3", writer_enqueued_elapsed_ns;desc="{enqueued_ms * MS}", '
                              f'writer_started_elapsed_ns;desc="{started_ms * MS}", writer_service;dur={service_ms}')


class NativeWritebackTest(unittest.TestCase):
    def test_detailed_writeback_phases_and_later_queue_overlap_are_distinct(self):
        first = commit(1, 10, 11, 4, 24, dirty_flush=phase(11, 4, 64), staged_write=phase())
        second = commit(2, 26, 27, 2, 36, dirty_flush=phase(), staged_write=phase(27, 2, 32))
        old = commit(0, -10, -8, 6, -1)
        other_checkpoint = dict(kind="maintenance", operation="checkpoint", shard=2,
                                started_ns=ORIGIN + 14 * MS, finished_ns=ORIGIN + 30 * MS)
        wal = dict(kind="wal", sync_started_ns=ORIGIN + 8 * MS, sync_finished_ns=ORIGIN + 13 * MS)
        report = summarize(
            dict(start_active_ns=ORIGIN, duration_s=1, http_origin_active_ns=ORIGIN,
                 shards=1, clock_qualified=True),
            [first, old, second, other_checkpoint, wal, dict(kind="end", dropped=0)],
            [http(1, 5, 10, 14), http(2, 12, 26, 10)],
        )
        self.assertEqual(report["all_groups"]["groups"], 2)
        self.assertEqual(report["all_groups"]["groups_with_detail"], 2)
        self.assertEqual(report["all_groups"]["dirty_flush"]["pages"]["sum"], 64)
        self.assertEqual(report["all_groups"]["staged_write"]["pages"]["sum"], 32)
        self.assertEqual(report["active_phase_groups"]["dirty_flush"]["pages"]["samples"], 1)
        self.assertEqual(report["http_write_coverage"]["matched_groups"], 2)
        self.assertEqual(report["http_write_tail"]["writer_queue_overlapping_pre_wal_ns"]["max"], 3 * MS)
        first_stall = report["largest_stalls"][0]
        self.assertEqual(first_stall["own_requests"], [1])
        self.assertEqual(first_stall["queued_requests"], 1)
        self.assertEqual(first_stall["largest_queue_overlaps"][0]["request"], 2)
        self.assertEqual(first_stall["overlapping_shard_checkpoint_ns"], 0)
        self.assertEqual(first_stall["overlapping_any_checkpoint_ns"], MS)
        self.assertEqual(first_stall["overlapping_shared_wal_sync_ns"], 2 * MS)

    def test_legacy_commit_interval_has_explicitly_missing_detail(self):
        event = commit(1, 10, 11, 4, 24)
        self.assertEqual(writeback_interval(event), (ORIGIN + 12 * MS, ORIGIN + 16 * MS))
        report = summarize(
            dict(start_active_ns=ORIGIN, duration_s=1, http_origin_active_ns=ORIGIN,
                 shards=1, clock_qualified=True),
            [event, dict(kind="end", dropped=0)], [],
        )
        self.assertEqual(report["all_groups"]["groups_with_detail"], 0)
        self.assertEqual(report["all_groups"]["dirty_flush"], {})
        self.assertEqual(report["largest_stalls"][0]["detail"], None)
