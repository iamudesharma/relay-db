"""Qualify grounded post-call approval, private context, and correction on disposable RelayDB roots."""

import argparse
import contextlib
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
from threading import Thread
import time

from postcall_extraction_evaluation import module
from voice_duplex_integration import cli_json, command, fingerprint, run_test, serve, stop


class FixtureModel(BaseHTTPRequestHandler):
    def do_POST(self):
        assert self.path == "/v1/chat/completions"
        payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        text = '{"selected":[0]}' if "response_format" in payload else "Fixture summary."
        reply = json.dumps({"choices": [{"finish_reason": "stop", "message": {"content": text}}]}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(reply)))
        self.end_headers()
        self.wfile.write(reply)

    def log_message(self, *_args):
        pass


@contextlib.contextmanager
def model_endpoint(configured, stub):
    if not stub:
        yield configured
        return
    with ThreadingHTTPServer(("127.0.0.1", 0), FixtureModel) as service:
        worker = Thread(target=service.serve_forever, daemon=True)
        worker.start()
        try:
            yield f"http://127.0.0.1:{service.server_port}/v1"
        finally:
            service.shutdown()
            worker.join()


def run(args, endpoint):
    args.output.mkdir(parents=True, exist_ok=False)
    script = args.app / "scripts/postcall-worker.py"
    worker = module(script)
    with tempfile.TemporaryDirectory(prefix="relaydb-i8-postcall-approval-") as root:
        cli = [args.relaydb, "--data-dir", root]
        if args.native:
            cli.extend(["--native-storage", "--global-wal"])
        subprocess.run([*cli, "init", "--shards", "1"], check=True, stdout=subprocess.DEVNULL)
        writer = cli_json(cli, "tenant-create", "test")
        outsider = cli_json(cli, "tenant-create", "other")
        reader = cli_json(cli, "credential-issue", "test", "default", "--role", "reader")
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        address = f"127.0.0.1:{port}"
        env = dict(
            os.environ,
            PYTHONDONTWRITEBYTECODE="1",
            VOICE_DUPLEX_DATABASE_URL=f"relaydb://{address}",
            VOICE_DUPLEX_TEST_DATABASE_URL=f"relaydb://{address}",
            VOICE_DUPLEX_TEST_RELAYDB_ADDR=address,
            VOICE_DUPLEX_TEST_TRANSCRIPT_DIR=str(Path(root) / "transcripts"),
            VOICE_DUPLEX_RELAYDB_TENANT="test",
            VOICE_DUPLEX_RELAYDB_PARTITION="default",
            VOICE_DUPLEX_RELAYDB_TOKEN=writer["api_key"],
            VOICE_DUPLEX_RELAYDB_MEMORY_AGENT="iteration8-postcall",
            VOICE_DUPLEX_RELAYDB_POSTCALL="1",
            VOICE_DUPLEX_RELAYDB_POSTCALL_STATUS="1",
            VOICE_DUPLEX_RELAYDB_GROUNDED_POSTCALL="1",
            VOICE_DUPLEX_TRANSCRIPT_RETENTION_DAYS="30",
            VOICE_DUPLEX_LOCAL_LLM_URL=endpoint,
            VOICE_DUPLEX_POSTCALL_MODEL="local",
        )
        if sherpa := env.get("SHERPA_ONNX_LIB_DIR"):
            inherited = env.get("DYLD_LIBRARY_PATH", "")
            env["DYLD_LIBRARY_PATH"] = f"{sherpa}:{inherited}" if inherited else sherpa
        if args.summary_revisions:
            env.update(VOICE_DUPLEX_RELAYDB_SUMMARY_CHECKPOINT="1",
                       VOICE_DUPLEX_POSTCALL_MODEL_REVISION=args.summary_model_revision)
        collection = worker.private_memory_collection("test", "tester", env["VOICE_DUPLEX_RELAYDB_MEMORY_AGENT"])

        def request(op, auth=writer, **kwargs):
            return command(port, auth["api_key"], op, **kwargs)

        def authority(credential):
            return worker.post(
                f"http://{address}/v1/agent/capabilities", None, credential["api_key"]
            )["agent_id"]

        def invoke(name, *arguments, child_env=env, expected_rejection=None):
            started = time.monotonic()
            result = subprocess.run([sys.executable, script, *arguments], cwd=args.app,
                                    env=child_env, capture_output=True, text=True, timeout=90)
            print(json.dumps({"phase": name, "exit": result.returncode,
                              "elapsed_ms": round((time.monotonic() - started) * 1000, 3)}), flush=True)
            if expected_rejection is not None:
                assert result.returncode != 0 and expected_rejection in result.stderr, name
                return None
            if result.returncode != 0:
                (args.output / f"{name}.stderr").write_text(result.stderr)
                raise RuntimeError(f"post-call step failed: {name}")
            return json.loads(result.stdout)

        def context(namespace=collection):
            query = {
                "memory_collection": namespace,
                "scope": "private",
                "sources": {"lexical": "replies", "structured": True},
                "recall": {"limit": 4, "max_bytes": 4096, "max_tokens": 512, "timeout_ms": 30},
                "candidate_budget": 8, "max_result_bytes": 8192, "max_context_tokens": 512,
            }
            answer = request("intelligent_context", query=query)
            return answer["context"]["records"]

        def memory(op, **values):
            return request("persistent_memory", collection=collection, scope="private",
                           request={"op": op, **values})

        def speech(name, expected):
            if args.speech is None:
                return
            report = run_test(
                args.speech, "local_pipeline_latency_benchmark", args.app,
                dict(env, VOICE_DUPLEX_RELAYDB_POSTCALL="0", VOICE_DUPLEX_BENCHMARK_TURNS="1"),
                args.output, name, ignored=True,
            )
            assert f"voice_duplex_contexts_attached_total {expected}\n" in report

        server = serve(cli, port, args.output / "server.log")
        try:
            env["VOICE_DUPLEX_RELAYDB_MEMORY_AUTHORITY_ID"] = authority(writer)
            run_test(args.contract, "postcall_fixture", args.app, env, args.output, "postcall-fixture", ignored=True)
            source = request("list", collection=worker.TRANSCRIPTS, after_id=None, limit=8)[0]["body"]
            excluded = [
                {"role": "assistant", "text": "I prefer verbose replies."},
                {"final_chunk": False, "text": "I prefer long replies."},
                {"ts_ms": source["ts_ms"] - 31 * 86400000, "text": "I prefer detailed replies."},
            ]
            request("transact", mutations=[
                {"op": "insert", "collection": worker.TRANSCRIPTS,
                 "document": {"id": f"fixture-excluded-{index}", "body": {**source, **fields}}}
                for index, fields in enumerate(excluded)
            ])
            for offset in range(0, args.summary_revisions, 32):
                request("transact", mutations=[
                    {"op": "insert", "collection": worker.TRANSCRIPTS,
                     "document": {"id": f"fixture-history-{index:03}",
                                  "body": {**source, "text": f"Can we look at example {index + 1}?"}}}
                    for index in range(offset, min(offset + 32, args.summary_revisions))
                ])
            assert invoke("drain") == {"completed": 3}
            assert invoke("drain_repeated") == {"completed": 0}
            assert context() == []
            artifacts = request("list", collection=worker.ARTIFACTS, after_id=None, limit=8)
            assert len(artifacts) == 2
            if args.summary_revisions:
                summary_id = next(row["id"] for row in artifacts if row["body"]["kind"] == "summary")
                inspect = ("--summary-checkpoint", summary_id, "--principal", "tester")
                checkpoint = invoke("summary_checkpoint", *inspect)
                assert checkpoint["checkpoint_format"] == "generated_summary_v1"
                assert checkpoint["model_revision"] == args.summary_model_revision
                assert checkpoint["review_status"] == "unverified"
                assert checkpoint["artifact_version"] > 0
                assert len(checkpoint["sources"]) == args.summary_revisions + 1
                assert all("fixture-excluded" not in source["id"] for source in checkpoint["sources"])
                stop(server)
                server = serve(cli, port, args.output / "summary-reopened.log")
                assert invoke("summary_checkpoint_after_reopen", *inspect) == checkpoint
                invoke("summary_foreign_principal", *inspect[:-1], "other",
                       expected_rejection="outside the consented review scope")
                invoke("summary_foreign_tenant", *inspect,
                       child_env=dict(env, VOICE_DUPLEX_RELAYDB_TOKEN=outsider["api_key"],
                                      VOICE_DUPLEX_RELAYDB_TENANT="other"),
                       expected_rejection="summary checkpoint is unavailable")
            artifact = next(row for row in artifacts if row["body"]["kind"] == "candidates")
            body = artifact["body"]
            assert body["review_status"] == "unverified"
            assert len(body["proposals"]) == 1
            assert body["diagnostics"]["accepted"] == body["diagnostics"]["eligible"] == 1
            pointer = artifact["id"]
            review = invoke("review", "--review", pointer, "--principal", "tester")
            proposal = review["proposals"][0]
            evidence = proposal["evidence"]
            assert proposal["quote"] == "I prefer short replies."
            approval = ("--approve", pointer, "--principal", "tester",
                        "--proposal", proposal["proposal_id"], "--confirm-user-statement")
            invoke("unconfirmed", *approval[:-1], expected_rejection="explicit confirmation")
            invoke("foreign_principal", "--review", pointer, "--principal", "other",
                   expected_rejection="outside the consented review scope")
            invoke("foreign_tenant", "--review", pointer, "--principal", "tester",
                   child_env=dict(env, VOICE_DUPLEX_RELAYDB_TOKEN=outsider["api_key"],
                                  VOICE_DUPLEX_RELAYDB_TENANT="other"),
                   expected_rejection="candidate artifact is unavailable")
            invoke("reader_write_denied", *approval,
                   child_env=dict(env, VOICE_DUPLEX_RELAYDB_TOKEN=reader["api_key"],
                                  VOICE_DUPLEX_RELAYDB_MEMORY_AUTHORITY_ID=authority(reader)),
                   expected_rejection="upstream status 403")
            assert context() == []
            identity = invoke("approve", *approval)["memory_id"]
            assert invoke("approve_retry", *approval)["memory_id"] == identity
            stored = memory("inspect", id=identity)["record"]
            assert stored["version"] == 1
            assert stored["properties"] == {"postcall_artifact": pointer,
                                            "transcript_collection": evidence["collection"],
                                            "transcript_id": evidence["id"],
                                            "transcript_version": evidence["version"]}
            expected_verification = "verified_reviewed_transcript" if args.summary_revisions else "supplied"
            assert stored["source_verification"] == expected_verification
            run_test(args.contract, "relaydb_store_satisfies_the_contract", args.app,
                     dict(env, VOICE_DUPLEX_RELAYDB_POSTCALL="0"), args.output,
                     "later-session-store", ignored=True)
            assert any(row["id"] == identity and row["text"] == proposal["quote"] for row in context())
            speech("speech-with-approved-proposal", 1)
            foreign = worker.private_memory_collection("test", "other", env["VOICE_DUPLEX_RELAYDB_MEMORY_AGENT"])
            assert context(foreign) == []
            changed = request("get", collection=worker.TRANSCRIPTS, id=evidence["id"])
            request("transact", mutations=[{
                "op": "compare_and_swap", "collection": worker.TRANSCRIPTS,
                "document": {"id": changed["id"], "body": changed["body"]}, "expected_version": changed["version"],
            }])
            invoke("changed_source", *approval, expected_rejection="candidate transcript revision is unavailable")
            if args.summary_revisions:
                invoke("summary_changed_source", *inspect,
                       expected_rejection="summary checkpoint transcript revision changed")
            corrected = "I prefer detailed replies."
            memory("correct", id=identity, mutation_id="fixture-correction", expected_version=1,
                   input={"category": "preference", "key": "reply_length", "text": corrected,
                          "source": {"kind": "user", "reference": "follow-up-assertion"},
                          "retention_until_ms": stored["retention_until_ms"]})
            assert any(row["id"] == identity and row["text"] == corrected for row in context())
            assert all(row["text"] != proposal["quote"] for row in context())
            memory("forget", id=identity, mutation_id="fixture-forget", expected_version=2)
            assert context() == []
            speech("speech-after-forgetting-proposal", 0)
            request("transact", mutations=[{
                "op": "compare_and_swap", "collection": worker.ARTIFACTS,
                "document": {"id": pointer, "body": body}, "expected_version": artifact["version"],
            }])
            invoke("changed_artifact", "--review", pointer, "--principal", "tester",
                   expected_rejection="candidate artifact is not the committed job result")
        finally:
            stop(server)
        server = serve(cli, port, args.output / "reopened.log")
        try:
            assert context() == []
            assert memory("inspect", id=identity)["record"] is None
            assert invoke("drain_after_restart") == {"completed": 0}
            if args.summary_revisions:
                invoke("summary_changed_source_after_restart", *inspect,
                       expected_rejection="summary checkpoint transcript revision changed")
        finally:
            stop(server)
        print(json.dumps({
            "backend": "native" if args.native else "sqlite",
            "model_stub": args.stub_model,
            "relaydb_sha256": fingerprint(args.relaydb),
            "store_contract_sha256": fingerprint(args.contract),
            "grounded_proposals": len(body["proposals"]),
            "diagnostics": body["diagnostics"],
            "later_context": True,
            "real_speech_context_recheck": args.speech is not None,
            "correction_visible": True,
            "assistant_partial_expired_excluded": True,
            "forgotten_after_restart": True,
            "worker_duplicate_completions": 0,
            **({"validated_summary_revisions": len(checkpoint["sources"]),
                "summary_bytes": len(checkpoint["text"].encode()),
                "summary_checkpoint_survived_restart": True,
                "summary_invalidation_survived_restart": True} if args.summary_revisions else {}),
        }), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("relaydb", "app", "contract", "output"):
        parser.add_argument(f"--{name}", required=True, type=lambda path: Path(path).resolve())
    parser.add_argument("--speech", type=lambda path: Path(path).resolve(),
                        help="Frozen local speech test, with configured STT/LLM/TTS and relevant audio")
    parser.add_argument("--native", action="store_true")
    parser.add_argument("--summary-revisions", type=int, default=0, choices=[0, 96])
    parser.add_argument("--summary-model-revision")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--endpoint")
    mode.add_argument("--stub-model", action="store_true")
    args = parser.parse_args()
    if args.speech is not None and args.stub_model:
        parser.error("real speech recheck requires a local provider endpoint")
    if args.summary_revisions and not args.summary_model_revision:
        if not args.stub_model:
            parser.error("supply the digest of the pinned external model")
        args.summary_model_revision = sha256(Path(__file__).read_bytes()).hexdigest()
    with model_endpoint(args.endpoint, args.stub_model) as endpoint:
        run(args, endpoint)


if __name__ == "__main__":
    main()
