"""Check committed task results in actual Voice Duplex requests forwarded to local LFM."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

from spoken_memory_i9 import prompt_probe
from voice_duplex_integration import cli_json, command, fingerprint, run_test, serve, stop
from voice_haru_i8 import free_port


TENANT = "test"
PRINCIPAL = "tester"


def task_collection():
    digest = hashlib.sha256()
    for value in (TENANT, PRINCIPAL):
        encoded = value.encode()
        digest.update(len(encoded).to_bytes(8, "big"))
        digest.update(encoded)
    return f"duplex_task_{digest.hexdigest()}"


def task_id(owner, session):
    digest = hashlib.sha256(b"relaydb:agent-task:id:v1")
    digest.update(json.dumps([owner, f"voice-session:{session}"], separators=(",", ":")).encode())
    return digest.hexdigest()


def job(port, credential, feature, request_op, **fields):
    return command(
        port, credential, "durable_workflow", collection=task_collection(),
        request={"op": feature, "request": {"op": request_op, **fields}},
    )


def checkpoint(port, credential, operation, **fields):
    return job(port, credential, "task_checkpoint", operation, **fields)["checkpoint"]


def inbox(port, credential, operation, **fields):
    return job(port, credential, "agent_inbox", operation, **fields)["result"]


def transition(port, credential, task, operation_key, **action):
    return checkpoint(
        port, credential, "transition", id=task["id"], expected_version=task["version"],
        operation_key=operation_key, action=action,
    )


def issue_agent_credential(cli, identity, collection=None):
    flags = [] if collection is None else ["--collection", collection]
    return cli_json(
        cli, "agent-identity", "issue", TENANT, "default", identity,
        "--role", "writer", *flags,
    )


def provision(cli, collection=None):
    identity = cli_json(cli, "agent-identity", "create", TENANT, "default")["id"]
    return identity, issue_agent_credential(cli, identity, collection)["api_key"]


def peer_tool():
    configuration = json.load(sys.stdin)
    port, key, task = (configuration[name] for name in ("port", "credential", "task"))
    delivery, = inbox(port, key, "watch", task_id=task, limit=8)["deliveries"]
    request = delivery["message"]
    assert request["sender_agent_id"] == configuration["owner"]
    payload = request["payload"]
    assert payload == {"tool": "square", "input": 19}
    result = {"request_id": request["id"], "tool": "square", "value": payload["input"] ** 2}
    delivery_id = inbox(
        port, key, "send", task_id=task, recipient_agent_id=request["sender_agent_id"],
        idempotency_key="voice-task-result", expires_at_ms=configuration["expiry"], payload=result,
    )["message"]["id"]
    inbox(port, key, "acknowledge_fenced", id=request["id"], revision=delivery["revision"])
    print(json.dumps({"delivery": delivery_id}), flush=True)


def memory_collection():
    digest = hashlib.sha256()
    for value in (TENANT, PRINCIPAL, "iteration12-task-context"):
        encoded = value.encode()
        digest.update(len(encoded).to_bytes(8, "big"))
        digest.update(encoded)
    return f"duplex_mem_{digest.hexdigest()}"


def fact(text):
    return {"category": "preference", "key": "voice-format", "text": text,
            "source": {"kind": "application", "reference": "voice-checkpoint-fixture"}}


def memory(port, key, operation, **fields):
    return command(port, key, "persistent_memory", collection=memory_collection(), scope="private",
                   request={"op": operation, **fields})


def prepare_context(port, admin, owner, key, task, peer_result):
    memory(port, key, "remember", id="voice-format", mutation_id="context-memory",
           input=fact("I prefer concise spoken examples."))
    policy = {"agent_id": owner, "operation": "verify", "approval_required": True,
              "max_attempts": 1, "allow_retry": False, "enabled": True}
    job(port, admin, "tool_execution", "set_policy", **policy)
    fields = {"task_id": task["id"], "task_version": task["version"], "call_key": "context-verify",
              "arguments": {"request_id": peer_result["request_id"]}, "ttl_seconds": 600}
    try:
        job(port, key, "tool_execution", "request", operation="unsupported_publish", **fields)
    except RuntimeError as error:
        assert "FORBIDDEN" in str(error), error
    else:
        raise AssertionError("registered agent executed an operation outside its policy")
    call = job(port, key, "tool_execution", "request", operation="verify", **fields)["call"]

    def apply(current, actor, operation_key, action, **options):
        return job(port, actor, "tool_execution", "transition", id=current["id"],
                   expected_revision=current["revision"], operation_key=operation_key,
                   action={"action": action, **options})

    approved = apply(call, admin, "approve-verify", "approve")["call"]
    started = apply(approved, key, "start-verify", "start", lease_seconds=60)
    assert started["execute"]
    result = {"verified_tool": peer_result["tool"], "value": peer_result["value"]}
    completed = apply(started["call"], key, "complete-verify", "complete", attempt=1, result=result)["call"]
    pins = [{"id": completed["id"], "revision": completed["revision"]}]
    return voice_context_query(task, pins), result


def voice_context_query(task, pins):
    return {
        "task": {
            "collection": task_collection(),
            "id": task["id"],
            "expected_version": task["version"],
            "tool_results": [],
            "ledger_tools": pins,
        },
        "retrieval": {
            "memory_collection": memory_collection(), "scope": "private",
            "sources": {"structured": True},
            "recall": {"limit": 1, "max_bytes": 1024, "max_tokens": 256, "timeout_ms": 30},
            "candidate_budget": 4, "max_result_bytes": 2048, "max_context_tokens": 512,
        },
        "timeout_ms": 40,
        "max_result_bytes": 8192,
        "max_context_tokens": 2048,
    }


def save_context(port, key, query, include_error_reason=False):
    result = command(port, key, "unified_agent_context",
                     include_error_reason=include_error_reason,
                     query={**query, "checkpoint": {"op": "save", "ttl_seconds": 60}})
    assert result["complete"] and result["checkpoint"]["task_version"] == query["task"]["expected_version"]
    return result["checkpoint"]["id"]


def run_context_replay(port, owner_key, outsider_key, task, query, saved, expected, speech):
    def voice(case, checkpoint_id, attached, **overrides):
        _session, payload = speech(case, attached=attached,
                                   VOICE_DUPLEX_BENCHMARK_TASK_CHECKPOINT=task["id"],
                                   VOICE_DUPLEX_BENCHMARK_CONTEXT_CHECKPOINT=checkpoint_id,
                                   VOICE_DUPLEX_BENCHMARK_CONTEXT_TOOLS=json.dumps(
                                       query["task"]["ledger_tools"], separators=(",", ":")),
                                   **overrides)
        return payload

    restored = voice("checkpoint-resumed-with-ledger", saved, True)
    assert restored["context_checkpoint"]["id"] == saved
    assert restored["revision"] == task["version"]
    row, = restored["tool_ledger"]
    assert {name: row[name] for name in ("id", "revision")} == query["task"]["ledger_tools"][0]
    assert row["result"] == expected
    assert restored["memory_revisions"] == [{"id": "voice-format", "version": 1}]
    try:
        command(port, outsider_key, "unified_agent_context",
                query={**query, "checkpoint": {"op": "resume", "id": saved}})
    except RuntimeError as error:
        assert any(code in str(error) for code in (
            "NOT_FOUND", "FORBIDDEN", "UNAUTHORIZED", "RESYNC_REQUIRED",
        )), error
        print(json.dumps({"phase": "checkpoint-other-agent-api-denied", "error": str(error)}), flush=True)
    else:
        raise AssertionError("different registered agent could resume the checkpoint")
    voice("checkpoint-other-agent-denied", saved, False, VOICE_DUPLEX_RELAYDB_TOKEN=outsider_key)
    memory(port, owner_key, "correct", id="voice-format", expected_version=1, mutation_id="correct-voice-format",
           input=fact("I prefer detailed spoken examples."))
    voice("checkpoint-memory-correction", saved, False)
    corrected = save_context(port, owner_key, query)
    assert corrected != saved
    memory(port, owner_key, "forget", id="voice-format", expected_version=2, mutation_id="forget-voice-format")
    voice("checkpoint-memory-forgetting", corrected, False)
    memory(port, owner_key, "remember", id="another-memory", mutation_id="new-voice-format",
           input={**fact("I prefer fresh spoken examples."), "key": "fresh-voice-format"})
    final = save_context(port, owner_key, query)
    transition(port, owner_key, task, "cancel-checkpoint-voice-task", action="cancel")
    voice("checkpoint-task-cancelled", final, False)


def run(args):
    args.output.mkdir(parents=True)
    print(json.dumps({
        "backend": args.backend,
        "inputs": {str(path): fingerprint(path) for path in
                   (args.relaydb, args.speech, args.wav, args.model, Path(__file__))},
    }), flush=True)
    observations = []
    request_sizes = []
    spoken_inputs = []

    def observe(envelope, _size):
        if "application_task" in envelope:
            observations.append(envelope["application_task"])

    with tempfile.TemporaryDirectory(prefix="relaydb-i12-task-prompt-") as root:
        cli = [args.relaydb, "--data-dir", root]
        if args.backend == "native":
            cli.extend(["--native-storage", "--global-wal"])
        cli_json(cli, "init", "--shards", "1")
        admin = cli_json(cli, "tenant-create", TENANT)["api_key"]
        owner, owner_key = provision(cli)
        peer, peer_key = provision(cli, None if args.declared else task_collection())
        outsider = provision(cli)[1] if args.context_checkpoint else None
        retiring = issue_agent_credential(cli, owner) if args.context_checkpoint else None
        port = free_port()
        address = f"127.0.0.1:{port}"

        with prompt_probe(args.llm_url, observe_envelope=observe,
                          observe_request=request_sizes.append,
                          observe_spoken_input=spoken_inputs.append if args.declared else None) as (proxy, _captures):
            env = dict(
                os.environ, PYTHONDONTWRITEBYTECODE="1", VOICE_DUPLEX_SETUP_TRACE="1",
                VOICE_DUPLEX_DATABASE_URL=f"relaydb://{address}",
                VOICE_DUPLEX_TEST_DATABASE_URL=f"relaydb://{address}",
                VOICE_DUPLEX_TEST_RELAYDB_ADDR=address,
                VOICE_DUPLEX_TEST_TRANSCRIPT_DIR=str(Path(root) / "transcripts"),
                VOICE_DUPLEX_RELAYDB_TENANT=TENANT, VOICE_DUPLEX_RELAYDB_PARTITION="default",
                VOICE_DUPLEX_RELAYDB_TOKEN=owner_key,
                VOICE_DUPLEX_RELAYDB_REUSE_CONNECTIONS="1", VOICE_DUPLEX_RELAYDB_TASK_PROMPT="1",
                VOICE_DUPLEX_RELAYDB_MEMORY_AGENT="iteration12-task-context",
                VOICE_DUPLEX_RELAYDB_POSTCALL="0", VOICE_DUPLEX_RELAYDB_SUMMARY_PROMPT="0",
                VOICE_DUPLEX_SYNTHETIC_LIFECYCLE="1", VOICE_DUPLEX_BENCHMARK_TURNS="1",
                VOICE_DUPLEX_LOCAL_VAD_SILENCE_MS="650", VOICE_DUPLEX_LOCAL_LLM_URL=proxy,
                VOICE_DUPLEX_LOCAL_SAMPLE_WAV=str(args.wav),
            )
            env.pop("VOICE_DUPLEX_BENCHMARK_TASK_START", None)
            env.pop("VOICE_DUPLEX_BENCHMARK_TASK_CHECKPOINT", None)
            env.pop("VOICE_DUPLEX_BENCHMARK_CONTEXT_CHECKPOINT", None)
            env.pop("VOICE_DUPLEX_BENCHMARK_CONTEXT_TOOLS", None)
            env.pop("VOICE_DUPLEX_BENCHMARK_SUMMARY_CHECKPOINT", None)

            def speech(phase, *, attached, **metadata):
                before, seen, heard = len(request_sizes), len(observations), len(spoken_inputs)
                log = run_test(
                    args.speech, "local_pipeline_latency_benchmark", args.app,
                    dict(env, **metadata), args.output, phase, ignored=True,
                )
                assert len(request_sizes) == before + 1, phase
                if phase == "declared-spoken-start":
                    print(json.dumps({"phase": "declared-fixture-asr", "synthetic_input": spoken_inputs[heard:]}),
                          flush=True)
                current = observations[seen:]
                assert len(current) == int(attached), (phase, len(current))
                sessions = [row["finalized_fixture_session"] for line in log.splitlines()
                            if line.startswith('{"finalized_fixture_session"')
                            for row in (json.loads(line),)]
                record, = sessions
                print(json.dumps({
                    "phase": phase, "session": record, "attached": current,
                    "request_bytes": request_sizes[-1],
                }), flush=True)
                return record, current[0] if current else None

            if args.declared:
                import declared_voice_i14 as declared

                api = sys.modules[__name__]
                server = serve(cli, port, args.output / "database-before.log")
                try:
                    replay = declared.begin(api, port, admin, owner, owner_key, peer, peer_key, speech, args)
                finally:
                    stop(server)
                server = serve(cli, port, args.output / "database-after-restart.log")
                try:
                    declared.finish(api, port, peer_key, speech, *replay)
                finally:
                    stop(server)
                return

            server = serve(cli, port, args.output / "database-before.log")
            try:
                origin, initial = speech("task-start", attached=True, VOICE_DUPLEX_BENCHMARK_TASK_START="1")
                assert initial["id"] == task_id(owner, origin)
                task = checkpoint(port, owner_key, "inspect", id=initial["id"])
                assert task["version"] == initial["revision"] == 1
                assert task["context"]["source_session_id"] == origin
                offered = transition(port, owner_key, task, "offer-tool", action="offer", agent_id=peer)
                expiry = int(time.time() * 1000) + 600_000
                request = inbox(
                    port, owner_key, "send", task_id=task["id"], recipient_agent_id=peer,
                    idempotency_key="voice-task-request", expires_at_ms=expiry,
                    payload={"tool": "square", "input": 19},
                )["message"]
                peer_process = subprocess.run(
                    [sys.executable, Path(__file__), "--peer"], input=json.dumps({
                        "port": port, "credential": peer_key, "task": task["id"],
                        "owner": owner, "expiry": expiry,
                    }), capture_output=True, text=True, timeout=20,
                )
                (args.output / "peer.stderr").write_text(peer_process.stderr)
                peer_process.check_returncode()
                delivery_id = json.loads(peer_process.stdout)["delivery"]
                delivery, = inbox(port, owner_key, "watch", task_id=task["id"], limit=8)["deliveries"]
                returned = delivery["message"]
                assert returned["sender_agent_id"] == peer and returned["id"] == delivery_id
                assert returned["payload"] == {"request_id": request["id"], "tool": "square", "value": 361}
                destination = {"id": delivery_id, "body": returned["payload"]}
                command(
                    port, owner_key, "transact", idempotency_key="save-voice-result",
                    mutations=[{"op": "insert", "collection": task_collection(), "document": destination}],
                )
                outcome = command(port, owner_key, "get", collection=task_collection(), id=delivery_id)
                progress = {**task["context"], "step": "computed", "tool_result_versions": {
                    "square": outcome["version"],
                }}
                tools = [{"key": "square", "outcome_id": delivery_id, "outcome": "completed"}]
                if args.context_checkpoint:
                    progress["voice_checkpoint_memory"] = True
                    progress.pop("tool_result_versions")
                    tools = []
                checkpoint_with_result = transition(
                    port, owner_key, offered, "pin-voice-result", action="save",
                    context=progress,
                    tools=tools,
                )
                inbox(port, owner_key, "acknowledge_fenced", id=delivery_id, revision=delivery["revision"])
                if args.context_checkpoint:
                    query, expected = prepare_context(port, admin, owner, owner_key,
                                                      checkpoint_with_result, returned["payload"])
                    saved = save_context(port, owner_key, query)
                    resume_query = {**query, "checkpoint": {"op": "resume", "id": saved}}
                    before_revoke = command(port, retiring["api_key"], "unified_agent_context", query=resume_query)
                    assert before_revoke["checkpoint"]["id"] == saved
            finally:
                stop(server)

            if retiring:
                cli_json(cli, "credential-revoke", retiring["credential_id"])
            server = serve(cli, port, args.output / "database-after-restart.log")
            try:
                if args.context_checkpoint:
                    try:
                        command(port, retiring["api_key"], "unified_agent_context", query=resume_query)
                    except RuntimeError as error:
                        assert "UNAUTHORIZED" in str(error), error
                        print(json.dumps({"phase": "checkpoint-auth-change", "revoked_credential_denied": True}),
                              flush=True)
                    else:
                        raise AssertionError("revoked credential could resume the checkpoint after restart")
                    run_context_replay(port, owner_key, outsider, checkpoint_with_result,
                                       query, saved, expected, speech)
                    return
                selector = {"VOICE_DUPLEX_BENCHMARK_TASK_CHECKPOINT": task["id"]}
                resumed, payload = speech("task-resume", attached=True, **selector)
                assert resumed != origin and payload["id"] == task["id"]
                assert payload["revision"] == checkpoint_with_result["version"]
                assert payload["tool_results_complete"]
                assert payload["tool_results"] == [{
                    "key": "square", "id": delivery_id, "version": outcome["version"],
                    "body": returned["payload"],
                }]
                command(
                    port, owner_key, "transact", idempotency_key="correct-voice-result",
                    mutations=[{"op": "upsert", "collection": task_collection(),
                                "document": {"id": delivery_id, "body": {**returned["payload"], "value": 362}}}],
                )
                _, stale = speech("stale-result-omitted", attached=True, **selector)
                assert not stale["tool_results_complete"] and stale["tool_results"] == []
                transition(port, owner_key, checkpoint_with_result, "cancel-voice-task", action="cancel")
                speech("cancelled-task-omitted", attached=False, **selector)
            finally:
                stop(server)


def main():
    if sys.argv[1:] == ["--peer"]:
        peer_tool()
        return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--relaydb", type=Path, required=True)
    parser.add_argument("--speech", type=Path, required=True)
    parser.add_argument("--app", type=Path, required=True)
    parser.add_argument("--wav", type=Path, required=True)
    parser.add_argument("--model", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--backend", choices=("sqlite", "native"), required=True)
    parser.add_argument("--llm-url", required=True)
    parser.add_argument("--context-checkpoint", action="store_true")
    parser.add_argument("--declared", type=Path, help="recorded explicit speech request WAV")
    run(parser.parse_args())


if __name__ == "__main__":
    main()
