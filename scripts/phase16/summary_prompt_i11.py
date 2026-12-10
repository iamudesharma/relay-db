"""Verify a revision-fenced long-history summary in the actual local voice prompt."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from tempfile import TemporaryDirectory

from postcall_extraction_evaluation import module
from spoken_memory_i9 import prompt_probe
from voice_duplex_integration import cli_json, command, fingerprint, run_test, serve, stop
from voice_haru_i8 import free_port


def hash_text(text):
    return hashlib.sha256(text.encode()).hexdigest()


def run_paced_fixture_worker(script):
    """Offer fixture setup traffic at no more than 60 commands per second."""
    worker = module(script)
    command = worker.command
    last_start = 0.0

    def paced(op, **fields):
        nonlocal last_start
        delay = last_start + 1 / 60 - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        last_start = time.monotonic()
        return command(op, **fields)

    worker.command = paced
    print(json.dumps({"completed": worker.drain()}), flush=True)


def run(args):
    out = args.output
    out.mkdir(parents=True)
    script = args.app / "scripts/postcall-worker.py"
    worker = module(script)
    summaries = []
    prompt_bytes = []
    on_next_attachment = None

    def observe(envelope, request_bytes):
        nonlocal on_next_attachment
        summary = envelope.get("unverified_generated_summary")
        if summary:
            summaries.append({
                "artifact_id": summary["artifact_id"],
                "model_revision": summary["model_revision"],
                "source_turns": summary["source_turns"],
                "text_sha256": hash_text(summary["text"]),
                "summary_utf8_bytes": len(summary["text"].encode()),
                "request_bytes": request_bytes,
            })
            if on_next_attachment is not None:
                callback, on_next_attachment = on_next_attachment, None
                callback()

    print(json.dumps({
        "backend": args.backend, "scenario": args.scenario,
        "inputs": {str(path): fingerprint(path) for path in
                   (args.relaydb, args.contract, args.speech, args.wav, args.model, script)},
    }), flush=True)
    with TemporaryDirectory(prefix="relaydb-i11-summary-prompt-") as root:
        with prompt_probe(args.llm_url, observe_envelope=observe,
                          observe_request=prompt_bytes.append) as (proxy, captures):
            cli = [args.relaydb, "--data-dir", root]
            if args.backend == "native":
                cli.extend(["--native-storage", "--global-wal"])
            subprocess.run([*cli, "init", "--shards", "1"], check=True, stdout=subprocess.DEVNULL)
            issued = cli_json(cli, "tenant-create", "test")
            port = free_port()
            address = f"127.0.0.1:{port}"
            env = dict(
                os.environ, PYTHONDONTWRITEBYTECODE="1", VOICE_DUPLEX_SETUP_TRACE="1",
                VOICE_DUPLEX_DATABASE_URL=f"relaydb://{address}",
                VOICE_DUPLEX_TEST_DATABASE_URL=f"relaydb://{address}",
                VOICE_DUPLEX_TEST_RELAYDB_ADDR=address,
                VOICE_DUPLEX_TEST_TRANSCRIPT_DIR=str(Path(root) / "transcripts"),
                VOICE_DUPLEX_RELAYDB_TENANT="test", VOICE_DUPLEX_RELAYDB_PARTITION="default",
                VOICE_DUPLEX_RELAYDB_TOKEN=issued["api_key"],
                VOICE_DUPLEX_RELAYDB_COMPOUND_SETUP="1", VOICE_DUPLEX_RELAYDB_REUSE_CONNECTIONS="1",
                VOICE_DUPLEX_RELAYDB_MEMORY_AGENT="iteration11-summary",
                VOICE_DUPLEX_RELAYDB_POSTCALL="1", VOICE_DUPLEX_RELAYDB_POSTCALL_STATUS="1",
                VOICE_DUPLEX_RELAYDB_GROUNDED_POSTCALL="1",
                VOICE_DUPLEX_RELAYDB_ADAPTIVE_POSTCALL="0",
                VOICE_DUPLEX_RELAYDB_SUMMARY_CHECKPOINT="1", VOICE_DUPLEX_RELAYDB_SUMMARY_PROMPT="1",
                VOICE_DUPLEX_POSTCALL_MODEL_REVISION=fingerprint(args.model),
                VOICE_DUPLEX_TRANSCRIPT_RETENTION_DAYS="30", VOICE_DUPLEX_POSTCALL_MODEL="local",
                VOICE_DUPLEX_SYNTHETIC_LIFECYCLE="1", VOICE_DUPLEX_BENCHMARK_TURNS="1",
                VOICE_DUPLEX_LOCAL_VAD_SILENCE_MS="650", VOICE_DUPLEX_LOCAL_LLM_URL=proxy,
                VOICE_DUPLEX_LOCAL_SAMPLE_WAV=str(args.wav),
            )
            collection = worker.private_memory_collection("test", "tester", "iteration11-summary")

            def request(op, **kwargs):
                return command(port, issued["api_key"], op, **kwargs)

            def memory(mutation):
                return request("persistent_memory", collection=collection, scope="private", request=mutation)

            def create_history(source, source_text, extra_revisions=96):
                run_test(args.contract, "postcall_fixture", args.app,
                         dict(env, VOICE_DUPLEX_TEST_SUMMARY_SOURCE_ID=source,
                              VOICE_DUPLEX_TEST_SUMMARY_SOURCE_TEXT=source_text), out,
                         f"source-{source}", ignored=True)
                session = request("get", collection=worker.SESSIONS, id=source)["body"]
                if not session.get("summary_memory_dependency"):
                    current = memory({"op": "dependency_digest"})
                    print(json.dumps({"phase": "source-admission", "seed_present": False,
                                      "digest_read_available_after_admission": bool(current.get("digest"))}),
                          flush=True)
                    raise AssertionError("the source session has no opt-in prompt dependency seed")
                now_ms = int(time.time() * 1000)
                for start in range(0, extra_revisions, 32):
                    request("transact", mutations=[
                        {
                            "op": "insert", "collection": worker.TRANSCRIPTS,
                            "document": {"id": f"{source}-history-{i:03}", "body": {
                                "session_id": source, "role": "user", "final_chunk": True,
                                "generation": i + 1, "ts_ms": now_ms,
                                "text": f"Can we look at example {i}?", "response_id": None,
                            }},
                        }
                        for i in range(start, min(start + 32, extra_revisions))
                    ])
                # Fixture insertion precedes the worker's independently paced window.
                time.sleep(1)
                p = subprocess.run([sys.executable, Path(__file__).resolve(),
                                    "--paced-fixture-worker", script], env=env, cwd=args.app,
                                   capture_output=True, text=True, timeout=90)
                (out / f"postcall-{source}.stdout").write_text(p.stdout)
                (out / f"postcall-{source}.stderr").write_text(p.stderr)
                print(json.dumps({"phase": f"postcall-{source}", "exit": p.returncode,
                                  "fixture_worker_max_commands_per_second": 60}), flush=True)
                p.check_returncode()
                assert json.loads(p.stdout) == {"completed": 3}
                artifact, = [
                    row for row in request("list", collection=worker.ARTIFACTS, after_id=None, limit=8)
                    if row["body"]["kind"] == "summary" and row["body"]["session_id"] == source
                ]
                assert artifact["body"]["prompt_dependency"] == session["summary_memory_dependency"]
                assert len(artifact["body"]["sources"]) == extra_revisions + 1
                return artifact

            def speech(phase, artifact, expected, *, turns=1, after_attachment=None, **overrides):
                nonlocal on_next_attachment
                previous_prompts, previous_summaries = len(captures), len(summaries)
                on_next_attachment = after_attachment
                try:
                    log = run_test(
                        args.speech, "local_pipeline_latency_benchmark", args.app,
                        dict(env, VOICE_DUPLEX_RELAYDB_POSTCALL="0", VOICE_DUPLEX_BENCHMARK_TURNS=str(turns),
                             VOICE_DUPLEX_BENCHMARK_SUMMARY_CHECKPOINT=artifact["id"], **overrides),
                        out, phase, ignored=True,
                    )
                    assert on_next_attachment is None
                finally:
                    on_next_attachment = None
                assert len(captures) == previous_prompts + turns
                observed = summaries[previous_summaries:]
                status = [line for line in log.splitlines() if 'stage="turn_summary' in line
                          or 'stage="turn_generated_summary"' in line]
                assert len(prompt_bytes) == len(captures)
                print(json.dumps({"phase": phase, "observed": observed,
                                  "request_bytes": prompt_bytes[-1], "private_trace": status}),
                      flush=True)
                assert len(observed) == expected, (phase, observed)
                for summary in observed:
                    assert summary["artifact_id"] == artifact["id"]
                    assert summary["text_sha256"] == hash_text(artifact["body"]["text"])
                    assert summary["source_turns"] == len(artifact["body"]["sources"])
                    assert summary["model_revision"] == env["VOICE_DUPLEX_POSTCALL_MODEL_REVISION"]
                return status

            def fact(text):
                return {"category": "preference", "key": "style", "text": text,
                        "source": {"kind": "user", "reference": "synthetic-summary-i11"}}

            server = serve(cli, port, out / "relaydb.log")
            try:
                origin = "summary-origin"
                if args.scenario == "cache-freshness":
                    artifact = create_history(origin, "I prefer clear workflow examples.")
                    cold = speech("summary-full-revalidation", artifact, 2, turns=2,
                                  VOICE_DUPLEX_RELAYDB_SUMMARY_FRESHNESS_CACHE="0")
                    warm = speech("summary-reuse-unchanged", artifact, 2, turns=2,
                                  VOICE_DUPLEX_RELAYDB_SUMMARY_FRESHNESS_CACHE="1")
                    assert sum('outcome="fully_checked"' in line for line in cold) == 2
                    assert sum('outcome="reused"' in line for line in warm) == 1

                    def edit_source():
                        source_id = artifact["body"]["sources"][0]["id"]
                        row = request("get", collection=worker.TRANSCRIPTS, id=source_id)
                        row["body"]["text"] = "I asked about a different topic."
                        request("transact", mutations=[{
                            "op": "compare_and_swap", "collection": worker.TRANSCRIPTS,
                            "document": {"id": row["id"], "body": row["body"]},
                            "expected_version": row["version"],
                        }])

                    speech("summary-cache-invalidated-by-edit", artifact, 1, turns=2,
                           after_attachment=edit_source,
                           VOICE_DUPLEX_RELAYDB_SUMMARY_FRESHNESS_CACHE="1")
                elif args.scenario == "correction":
                    preference = "I prefer short replies."
                    memory({"op": "remember", "id": "style", "mutation_id": "remember-i11",
                            "input": fact(preference)})
                    artifact = create_history(origin, preference)
                    speech("exact-summary-before-correction", artifact, 1)
                    speech("summary-omitted-on-source-expiry", artifact, 0,
                           VOICE_DUPLEX_TRANSCRIPT_RETENTION_DAYS="0")
                    memory({"op": "correct", "id": "style", "expected_version": 1,
                            "mutation_id": "correct-i11", "input": fact("I prefer long replies.")})
                    speech("summary-omitted-after-correction", artifact, 0)
                elif args.scenario == "forget":
                    preference = "I prefer long replies."
                    memory({"op": "remember", "id": "style", "mutation_id": "remember-i11",
                            "input": fact(preference)})
                    artifact = create_history(origin, preference)
                    speech("fresh-summary-before-forget", artifact, 1)
                    memory({"op": "forget", "id": "style", "expected_version": 1,
                            "mutation_id": "forget-i11"})
                    speech("summary-omitted-after-forget", artifact, 0)
                else:
                    artifact = create_history(origin, "I asked for workflow examples.", 8)
                    source_id = artifact["body"]["sources"][0]["id"]
                    if args.scenario == "consent":
                        row = request("get", collection=worker.SESSIONS, id=origin)
                        row["body"]["spec"]["recording_consent"] = False
                        change_operation = {"op": "compare_and_swap", "collection": worker.SESSIONS,
                                            "document": {"id": row["id"], "body": row["body"]},
                                            "expected_version": row["version"]}
                        label = "summary-omitted-after-consent-revocation"
                    elif args.scenario == "source-edit":
                        row = request("get", collection=worker.TRANSCRIPTS, id=source_id)
                        row["body"]["text"] = "That question was recorded incorrectly."
                        change_operation = {"op": "compare_and_swap", "collection": worker.TRANSCRIPTS,
                                            "document": {"id": row["id"], "body": row["body"]},
                                            "expected_version": row["version"]}
                        label = "summary-omitted-after-transcript-edit"
                    else:
                        change_operation = {"op": "delete", "collection": worker.TRANSCRIPTS,
                                            "id": source_id}
                        label = "summary-omitted-after-transcript-delete"
                    request("transact", mutations=[change_operation])
                    speech(label, artifact, 0)
            finally:
                stop(server)
                print(json.dumps({"relaydb_child_exit": server.returncode}), flush=True)


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--paced-fixture-worker":
        run_paced_fixture_worker(Path(sys.argv[2]))
        sys.exit(0)
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("relaydb", "contract", "speech", "app", "wav", "model", "output"):
        parser.add_argument(f"--{name}", required=True, type=lambda path: Path(path).resolve())
    parser.add_argument("--backend", choices=("sqlite", "native"), required=True)
    parser.add_argument("--scenario", choices=("correction", "forget", "consent", "source-edit", "source-delete",
                                               "cache-freshness"),
                        required=True)
    parser.add_argument("--llm-url", required=True)
    run(parser.parse_args())
