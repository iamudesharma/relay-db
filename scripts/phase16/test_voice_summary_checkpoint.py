"""Exercise Voice Duplex summary review's source and publication fences."""
from copy import deepcopy
import hashlib
import json
from pathlib import Path
import os
import sys
import unittest
from unittest.mock import patch

from postcall_extraction_evaluation import module

VOICE_SCRIPTS = Path(__file__).resolve().parents[3] / "voice-duplex/scripts"
sys.path.insert(0, str(VOICE_SCRIPTS))
from postcall_summary import checkpoint, read_checkpoint, validate_sources


def digest(body):
    return hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()


class SummaryCheckpointTest(unittest.TestCase):
    def setUp(self):
        self.id = "8" * 64
        self.artifact = self.id + "-2"
        self.now = 1100
        self.retention = 1000
        self.head = 5
        self.session = {"version": 7}
        self.transcripts = {
            "first": {"session_id": "s", "role": "user", "final_chunk": True, "ts_ms": 1000},
            "second": {"session_id": "s", "role": "user", "final_chunk": True, "ts_ms": 1025},
        }
        self.sources = [
            {**body, "evidence": {"collection": "duplex_transcripts", "id": key, "version": 3}}
            for key, body in self.transcripts.items()
        ]
        self.job = {
            "id": self.id, "lease": {"generation": 2}, "state": "completed",
            "task": {"handler": "summary", "payload": {"session_id": "s"}},
        }
        summary = checkpoint("pinned-local", "a" * 64, "Generated", self.session, self.sources,
                             self.job, self.retention)
        self.body = {**summary, "session_id": "s", "kind": "summary",
                     "review_status": "unverified", "text": "Generated"}
        self.job["result"] = {"artifact_id": self.artifact, "artifact_version": 8,
                              "artifact_digest": digest(self.body)}

    def command(self, op, collection=None, id=None):
        if op == "event_head":
            return self.head
        if (collection, id) == ("duplex_postcall", self.artifact):
            return {"body": self.body, "version": 8}
        if collection == "duplex_transcripts" and id in self.transcripts:
            return {"body": self.transcripts[id], "version": 3}
        return None

    def retained_session(self, session, tenant, principal):
        if (session, tenant, principal) != ("s", "tenant", "owner"):
            raise ValueError("session scope refused")
        return self.session

    def records(self, collection, session):
        self.assertEqual((collection, session), ("duplex_transcripts", "s"))
        for row_id in sorted(self.transcripts):
            yield {"id": row_id, **self.command("get", collection, row_id)}

    def review(self, tenant="tenant", principal="owner", after_validation=None):
        def validate(body, tenant, principal):
            deadline = validate_sources(body, tenant, principal, self.records, self.retained_session,
                                        lambda: self.now, self.retention)
            if after_validation:
                after_validation()
            return deadline

        return read_checkpoint(self.artifact, tenant, principal, self.command,
                               lambda _: self.job, validate, digest, lambda: self.now)

    def test_generated_summary_continues_exact_provenance(self):
        result = self.review()
        self.assertEqual(result["artifact_version"], 8)
        self.assertEqual(result["model_revision"], "a" * 64)
        self.assertEqual(result["review_status"], "unverified")
        self.assertEqual(result["expires_at_ms"], 2000)
        self.assertEqual([row["id"] for row in result["sources"]], ["first", "second"])

    def test_forgetting_transcript_or_revised_consent_rejects(self):
        self.session["version"] += 1
        with self.assertRaisesRegex(ValueError, "session revision changed"):
            self.review()
        self.session["version"] -= 1
        del self.transcripts["first"]
        with self.assertRaisesRegex(ValueError, "transcript revision changed"):
            self.review()

    def test_expires_or_is_restricted_to_session_owner(self):
        for tenant, principal in [("tenant", "other"), ("other", "owner")]:
            with self.assertRaisesRegex(ValueError, "scope refused"):
                self.review(tenant, principal)
        self.now = 2000
        with self.assertRaisesRegex(ValueError, "expired"):
            self.review()

    def test_staged_or_mutated_artifact_rejected(self):
        self.job["state"] = "leased"
        with self.assertRaisesRegex(ValueError, "committed job result"):
            self.review()
        self.job["state"] = "completed"
        self.body["text"] = "mutated"
        with self.assertRaisesRegex(ValueError, "committed job result"):
            self.review()

    def test_concurrent_write_requires_resync(self):
        with self.assertRaisesRegex(ValueError, "RESYNC_REQUIRED"):
            self.review(after_validation=lambda: setattr(self, "head", self.head + 1))

    def test_expiry_at_publication_boundary(self):
        with self.assertRaisesRegex(ValueError, "expired before response"):
            self.review(after_validation=lambda: setattr(self, "now", 2000))

    def test_unpinned_models_empty_or_overbudget_refused(self):
        for text, model_revision, sources in [("", "a" * 64, self.sources),
                                               ("x", "floating", self.sources),
                                               ("x", "a" * 64, deepcopy(self.sources) * 129)]:
            with self.assertRaises(ValueError):
                checkpoint("model", model_revision, text, self.session, sources, self.job, self.retention)

    def test_summary_retries_share_a_fixed_budget_and_refuse_writes(self):
        worker = module(VOICE_SCRIPTS / "postcall-worker.py")
        admitted = worker.ReadRateLimited(22)
        read = worker.summary_reader()
        with patch.object(worker, "command", side_effect=[admitted, "head", admitted, admitted, "rows",
                                                         admitted]) as command:
            with patch.object(worker.time, "sleep") as sleep:
                self.assertEqual(read("event_head"), "head")
                self.assertEqual(read("list"), "rows")
                with self.assertRaises(worker.ReadRateLimited):
                    read("get")
                with self.assertRaises(ValueError):
                    read("transact")
            self.assertEqual(sleep.call_count, 3)
            self.assertEqual(command.call_count, 6)
            sleep.assert_called_with(0.022)

    def test_prompt_dependency_requires_source_session_seed_and_matching_memory_digest(self):
        worker = module(VOICE_SCRIPTS / "postcall-worker.py")
        scope = worker.private_memory_collection("tenant", "owner", "agent")
        original = {"collection": scope, "digest": "a" * 64}
        source = {"tenant": "tenant", "principal": "owner", "summary_memory_dependency": original}
        with patch.dict(os.environ, VOICE_DUPLEX_RELAYDB_SUMMARY_PROMPT="1",
                        VOICE_DUPLEX_RELAYDB_MEMORY_AGENT="agent"):
            with patch.object(worker, "command", return_value={"kind": "dependency_digest", **original}) as call:
                self.assertEqual(worker.current_prompt_dependency(source), original)
                self.assertIsNone(worker.current_prompt_dependency({"tenant": "tenant", "principal": "owner"}))
                self.assertIsNone(worker.current_prompt_dependency({**source, "principal": "other"}))
                call.assert_called_once_with("persistent_memory", collection=scope, scope="private",
                                             request={"op": "dependency_digest"})
            with patch.object(worker, "command", return_value={"kind": "dependency_digest", "digest": "b" * 64}):
                self.assertIsNone(worker.current_prompt_dependency(source))


if __name__ == "__main__":
    unittest.main()
