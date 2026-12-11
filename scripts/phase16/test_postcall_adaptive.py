"""Focused regressions for the external grounded extraction worker."""

import os
from pathlib import Path
import unittest
from unittest.mock import patch

from postcall_extraction_evaluation import module, scoped_rows


APP = Path(os.environ.get("VOICE_DUPLEX_REPO", "../voice-duplex")).resolve()
WORKER = module(APP / "scripts/postcall-worker.py")
ROWS = scoped_rows({"rows": [
    "I prefer brief replies.",
    "Correction, I prefer detailed replies.",
    "I avoid SMS alerts.",
    "I avoid SMS alerts.",
    "I prefer dark mode today.",
]}, WORKER)


def response(text):
    return {"choices": [{"message": {"content": text}, "finish_reason": "stop"}]}


class AdaptivePostcall(unittest.TestCase):
    def test_reviewed_conflicts_and_independent_duplicate_sources_survive(self):
        with patch.object(WORKER, "infer", side_effect=[
            response('{"selected":[0]}'), response('{"eligible":[true,true,true]}'),
        ]) as infer:
            result, conflicts, duplicates, stats = WORKER.grounded_payload(
                ROWS, "local", adaptive=True,
            )
        self.assertEqual(infer.call_count, 2)
        response_format = infer.call_args_list[1].args[0]["response_format"]
        self.assertEqual(response_format["type"], "json_schema")
        schema = response_format["json_schema"]["schema"]
        self.assertEqual(schema["properties"]["eligible"], {
            "type": "array", "minItems": 3, "maxItems": 3, "items": {"type": "boolean"},
        })
        self.assertEqual(stats["first_pass_accepted"], 1)
        self.assertEqual(stats["followup_accepted"], 3)
        self.assertEqual(conflicts, ["reply_length"])
        self.assertEqual(len(duplicates), 1)
        self.assertEqual([item["evidence"] for item in result], [row["evidence"] for row in ROWS[:4]])
        self.assertEqual([item["quote"] for item in result], [row["text"] for row in ROWS[:4]])
        self.assertTrue(all(item["review_status"] == "unverified" for item in result))
        self.assertEqual(result[1]["classification"], "correction")
        self.assertEqual(result[2]["polarity"], "negative")
        self.assertEqual(stats["rejected"]["transient_or_uncertain"], 1)

    def test_malformed_followup_preserves_first_pass(self):
        bad = [
            response('{"eligible":true}'),
            response('{"eligible":[true]}'),
            response('{"eligible":[true,1,false]}'),
            response('{"eligible":[true,true,true],"extra":true}'),
            {"choices": [{"message": ["invalid"]}]},
            TimeoutError(),
        ]
        for second in bad:
            with self.subTest(second=second), patch.object(WORKER, "infer", side_effect=[
                response('{"selected":[0]}'), second,
            ]):
                result, _, _, stats = WORKER.grounded_payload(ROWS, "local", adaptive=True)
                self.assertEqual([item["evidence"]["id"] for item in result], ["0"])
                self.assertFalse(stats["followup_structured_valid"])

    def test_followup_and_total_proposals_are_bounded(self):
        rows = scoped_rows({"rows": [f"I prefer item {index}." for index in range(48)]}, WORKER)
        with patch.object(WORKER, "infer", side_effect=[
            response('{"selected":[0,1,2,3,4,5,6]}'),
            response('{"eligible":[true,true,true,true,true,true,true,true]}'),
        ]) as infer:
            result, _, _, stats = WORKER.grounded_payload(rows, "local", adaptive=True)
        self.assertEqual(stats["eligible"], 32)
        self.assertEqual(stats["rejected"]["candidate_budget"], 16)
        self.assertEqual(stats["followup_reviewed"], 8)
        self.assertEqual(len(result), 8)
        self.assertEqual(infer.call_count, 2)
        with patch.object(WORKER, "infer", return_value=response('{"selected":[0,1,2,3,4,5,6,7]}')) as infer:
            WORKER.grounded_payload(rows, "local", adaptive=True)
        self.assertEqual(infer.call_count, 1)

    def test_adaptive_mode_is_opt_in(self):
        for setting, expected in (("0", 1), ("1", 2)):
            with self.subTest(setting=setting), patch.dict(os.environ, {
                "VOICE_DUPLEX_RELAYDB_ADAPTIVE_POSTCALL": setting,
            }), patch.object(WORKER, "infer", side_effect=[
                response('{"selected":[0]}'), response('{"eligible":[false,false,false]}'),
            ]) as infer:
                WORKER.grounded_payload(ROWS, "local")
            self.assertEqual(infer.call_count, expected)

    def test_source_scope_checks_run_before_any_inference(self):
        case = {"rows": [
            {"text": "I prefer noise.", "role": "assistant"},
            {"text": "I prefer noise.", "final": False},
            {"text": "I prefer noise.", "age": "expired"},
            {"text": "I prefer noise.", "age": "future"},
            "I prefer silence.",
        ]}
        rows = scoped_rows(case, WORKER)
        self.assertEqual([row["evidence"]["id"] for row in rows], ["4"])
        with patch.object(WORKER, "infer") as infer:
            result, _, _, stats = WORKER.grounded_payload(
                scoped_rows({**case, "consent": False}, WORKER), "local", adaptive=True,
            )
        self.assertEqual(result, [])
        self.assertEqual(stats["model_calls"], 0)
        infer.assert_not_called()


if __name__ == "__main__":
    unittest.main()
