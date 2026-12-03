"""Regression tests for deterministic permit attribution without a live runtime."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from analyze_permit_trace import analyze


def save(path, rows):
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))


def trace(events, stages=(), *, in_flight=0):
    return {"origin_unix_ns": 1_000_000_000, "lost": False, "in_flight": in_flight,
            "events": events, "stages": list(stages)}


def paired(arm, slot, captured, *, status="ok"):
    schedule = 10_000 if arm == "burst" else 10_000 + slot * 1_000_000_000 // 60
    gate = {"gate_ready_ns": 11_000 + slot, "gate_released_ns": 12_000} if arm == "burst" else {}
    return {"kind": "request", "case": "context", "repeat": 1, "arm": arm, "slot": slot, "serial": slot,
            "lane": "context", "tenant": f"fixture-{slot}", "operation": "graph_rag", "status": status,
            "reason": None, "request_sha256": f"fixture-{slot}", "scheduled_ns": schedule,
            "dispatched_ns": schedule + 1, "send_started_ns": max(schedule, 12_000) + slot,
            "arrival_unix_ns": 13_000 + slot, "trace": captured, **gate}


class PermitTraceTests(unittest.TestCase):
    def test_closed_context_lease_excludes_foreground_and_incomplete_context_leases(self):
        control = trace([])
        holder = trace([
            [10, 3, 1, 1, 44, 1, 2, 1],
            [12, 1, 1, 1, 36, 1, 2, 1],
            [14, 3, 2, 1, 45, 0, 2, 2],
            [50, 3, 4, 3, 44, 1, 2, 1],
            [52, 1, 2, 3, 36, 2, 2, 1],
        ], [(15, 3, 1, 2), (35, 3, 1, 3), (42, 3, 1, 4)], in_flight=1)
        refused = trace([[24, 3, 3, 2, 44, 0, 2, 0]])
        with TemporaryDirectory() as temp:
            raw = Path(temp) / "requests.jsonl"
            save(raw, [
                {"kind": "configuration", "cases": ["context"], "repeats": 1, "width": 2,
                 "pace_requests_per_second": 60},
                paired("paced", 0, control), paired("paced", 1, control),
                paired("burst", 1, refused, status="OVERLOADED"), paired("burst", 0, holder),
            ])
            report = analyze(raw)

        self.assertTrue(report["valid_capture"], report["problems"])
        refusal, = report["rejected_events"]
        self.assertEqual(refusal["pool"], "context")
        self.assertEqual(refusal["unidentified_at_availability_observation_lower_bound"], 1)
        known, = refusal["known_holders"]
        self.assertEqual((known["permit_id"], known["work"], known["last_stage_approx"]),
                         (1, "context_hybrid", "worker_submit"))
        self.assertEqual(report["trace_limits"][0]["in_flight_at_response"], 1)
        self.assertEqual(report["durations_ms"]["burst.context.context_hybrid"]["worker_queue"]["samples"], 1)

    def test_mixed_worker_queue_refusal_remains_distinct_from_permit_rejection(self):
        worker = trace([[1, 1, 1, 1, 2, 1, 2, 1], [8, 1, 2, 3, 2, 2, 2, 1]],
                       [(3, 1, 1, 2), (5, 1, 1, 5)])
        response = {"kind": "http", "operation": "persistent_memory", "suboperation": "recall", "tenant": "fixture",
                    "workflow": ["memory_read", 10], "status": "OVERLOADED", "reason": None, "permit_trace": worker}
        missing = {**response, "workflow": ["memory_read", 11], "status": "ok", "permit_trace": None}
        with TemporaryDirectory() as temp:
            raw, operations = (Path(temp) / name for name in ("http.jsonl", "operations.jsonl"))
            save(operations, [{"kind": "configuration"}, {"kind": "window_start", "window": "measured",
                  "first_sequence": 10, "offered": 2, "start_ns": 100, "end_ns": 200}])
            save(raw, [response])
            report = analyze(raw, operations)
            save(raw, [response, missing])
            incomplete = analyze(raw, operations)

        self.assertTrue(report["valid_capture"], report["problems"])
        self.assertEqual(report["rejected_events"], [])
        refused, = report["overloaded_requests_without_recorded_permit_reject"]
        self.assertEqual(refused["recorded_worker_refusals"], [
            {"pool": "foreground", "permit_id": 1, "time_unix_ns": 1_000_000_005}])
        self.assertEqual(refused["serial"], 10)
        self.assertFalse(incomplete["valid_capture"])
        self.assertEqual(incomplete["header_counts_by_arm"]["measured"]["successful_requests_missing_trace"], 1)


if __name__ == "__main__":
    unittest.main()
