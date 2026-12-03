"""Run frozen Voice Duplex contract, transport and speech tests against a fresh RelayDB."""

import argparse
from functools import cache
import hashlib
import http.client
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
from uuid import uuid4


@cache
def fingerprint(path):
    with Path(path).open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def run_test(binary, case, root, env, out, name, ignored=False, **labels):
    args = [binary, case, "--exact", "--nocapture"]
    if ignored:
        args.append("--ignored")
    path = out / f"{name}.log"
    until = time.monotonic() + 180
    with path.open("w") as log:
        child = subprocess.Popen(args, cwd=root, env=env, stdout=log, stderr=log)
        while True:
            pid, status, usage = os.wait4(child.pid, os.WNOHANG)
            if pid:
                child.returncode = os.waitstatus_to_exitcode(status)
                break
            if time.monotonic() >= until:
                child.kill()
                child.wait()
                raise RuntimeError(f"test exceeded its deadline: {name}")
            time.sleep(0.01)
    entry = {
        "test": case, "capture": name, "binary_sha256": fingerprint(binary),
        "exit": child.returncode, "cpu_user_s": usage.ru_utime, "cpu_system_s": usage.ru_stime,
        "max_rss_bytes": usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
        **labels,
    }
    print(json.dumps(entry), flush=True)
    output = path.read_text()
    if child.returncode or "1 passed" not in output:
        raise RuntimeError(f"test did not pass: {name}")
    return output


def cli_json(cli, *args):
    return json.loads(subprocess.check_output([*cli, *args], text=True))


def command(port, token, op, **request):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=8)
    try:
        conn.request("POST", "/v1/command", json.dumps({
            "version": 1, "request_id": uuid4().hex,
            "command": {"op": op, **request},
        }), {"Content-Type": "application/json", "Authorization": f"Bearer {token}"})
        response = conn.getresponse()
        status = response.status
        reply = json.loads(response.read(1024 * 1024))
        if status != 200:
            raise RuntimeError(f"{op}: HTTP {status}, {reply.get('error', {}).get('code')}")
        return reply["result"]
    finally:
        conn.close()


def serve(cli, port, logfile):
    with logfile.open("w") as output:
        server = subprocess.Popen([*cli, "serve", "--listen", f"127.0.0.1:{port}"],
                                  stdout=output, stderr=output)
    for _ in range(100):
        if server.poll() is not None:
            raise RuntimeError("RelayDB stopped during startup")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return server
        except OSError:
            time.sleep(0.05)
    stop(server)
    raise RuntimeError("RelayDB startup deadline exceeded")


def stop(server):
    server.terminate()
    try:
        server.wait(timeout=10)
    except subprocess.TimeoutExpired:
        server.kill()
        server.wait()


def workflow_smoke(args, port, issued, reader, env):
    start = command(port, issued["api_key"], "event_head")
    worker_env = dict(env, VOICE_DUPLEX_RELAYDB_POSTCALL="1",
                      VOICE_DUPLEX_RELAYDB_POSTCALL_STATUS="1",
                      VOICE_DUPLEX_DATABASE_URL=env["VOICE_DUPLEX_TEST_DATABASE_URL"])
    run_test(args.contract, "postcall_fixture", args.app, worker_env, args.output,
             "postcall-fixture", ignored=True)
    worker = ["python3", str(args.app / "scripts/postcall-worker.py")]
    denied = subprocess.run(worker, env=dict(worker_env, VOICE_DUPLEX_RELAYDB_TOKEN=reader["api_key"]),
                            capture_output=True, text=True, timeout=60)
    assert denied.returncode and "403" in denied.stderr
    initial = json.loads(subprocess.check_output(worker, env=worker_env, text=True, timeout=90))
    repeat = json.loads(subprocess.check_output(worker, env=worker_env, text=True, timeout=90))
    assert initial["completed"] == 3 and repeat["completed"] == 0, (initial, repeat)
    page = command(port, reader["api_key"], "replay", after=start, limit=64,
                   filter={"collection": "duplex_sessions", "topic": "relaydb.workflow.status.v1"})
    statuses = [row for row in page["events"] if row["operation"] == "workflow_status"]
    assert len(statuses) >= 2
    assert statuses[-1]["conversation_id"] == "completed"
    assert len({row["record_id"] for row in statuses}) == 1
    artifacts = command(port, reader["api_key"], "list", collection="duplex_postcall",
                        after_id=None, limit=8)
    assert sorted(row["body"]["kind"] for row in artifacts) == ["candidates", "summary"]
    assert all(row["body"]["review_status"] == "unverified" for row in artifacts)
    print(json.dumps({
        "postcall_jobs_completed": initial["completed"], "duplicate_completions": repeat["completed"],
        "ordered_status_sequences": [row["sequence"] for row in statuses],
        "reader_worker_denied": True, "unverified_artifacts": len(artifacts),
        "grounded_proposals": sum(len(row["body"].get("proposals", [])) for row in artifacts),
    }), flush=True)


def speech(args, port, issued, env):
    token = issued["api_key"]
    run_test(args.contract, "seed_audio_preference", args.app, env, args.output,
             "seed-preference", ignored=True)
    for attempt in (1, 2):
        report = run_test(args.speech, "local_pipeline_latency_benchmark", args.app, env,
                          args.output, f"speech-{attempt}", ignored=True)
        assert "voice_duplex_contexts_attached_total 1\n" in report
    if args.mixed:
        mixed = run_test(args.speech, "local_pipeline_latency_benchmark", args.app,
                         dict(env, VOICE_DUPLEX_MIXED_LOAD="1"), args.output,
                         "speech-mixed", ignored=True)
        cycles = next(json.loads(line)["mixed_cycles"] for line in mixed.splitlines()
                      if line.startswith('{"mixed_cycles":'))
        assert cycles > 0
    run_test(args.smoke, "local_models_end_to_end_smoke", args.app, env,
             args.output, "speech-barge", ignored=True)
    run_test(args.contract, "forget_audio_preference", args.app, env, args.output,
             "forget-preference", ignored=True)
    forgotten = run_test(args.speech, "local_pipeline_latency_benchmark", args.app, env,
                         args.output, "speech-after-forget", ignored=True)
    assert "voice_duplex_contexts_attached_total 0\n" in forgotten
    cursor = None
    roles = {}
    transcript_sessions = set()
    for _ in range(8):
        rows = command(port, token, "list", collection="duplex_transcripts", after_id=cursor, limit=8)
        if not rows:
            break
        for row in rows:
            body = row["body"]
            assert body["final_chunk"]
            roles[body["role"]] = roles.get(body["role"], 0) + 1
            transcript_sessions.add(body["session_id"])
        cursor = rows[-1]["id"]
    else:
        raise RuntimeError("transcript inspection exhausted its fixture budget")
    assert roles.get("user", 0) >= 2 and roles.get("assistant", 0) >= 2, roles
    assert len(transcript_sessions) >= 2
    print(json.dumps({"transcript_roles": roles, "transcript_sessions": len(transcript_sessions),
                      "partial_rows": 0, "cross_session_context": 2,
                      "context_after_forgetting": 0}), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("relaydb", "app", "contract", "duplex", "output"):
        parser.add_argument(f"--{name}", required=True, type=lambda path: Path(path).resolve())
    for name in ("speech", "smoke"):
        parser.add_argument(f"--{name}", type=lambda path: Path(path).resolve())
    parser.add_argument("--native", action="store_true")
    parser.add_argument("--postcall", action="store_true")
    parser.add_argument("--mixed", action="store_true")
    parser.add_argument("--mock-runs", type=int, default=10)
    args = parser.parse_args()
    if bool(args.speech) != bool(args.smoke) or not 1 <= args.mock_runs <= 30:
        parser.error("specify both speech binaries and 1–30 mock runs")
    args.output.mkdir(parents=True, exist_ok=False)
    print(json.dumps({"backend": "native" if args.native else "sqlite",
                      "relaydb_sha256": fingerprint(args.relaydb), "host_load": os.getloadavg()}), flush=True)
    with tempfile.TemporaryDirectory(prefix="relaydb-i6-voice-") as root:
        cli = [args.relaydb, "--data-dir", root]
        if args.native:
            cli.extend(["--native-storage", "--global-wal"])
        subprocess.run([*cli, "init", "--shards", "1"], check=True, stdout=subprocess.DEVNULL)
        issued = cli_json(cli, "tenant-create", "test")
        other = cli_json(cli, "tenant-create", "other")
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        env = dict(os.environ, VOICE_DUPLEX_RELAYDB_TENANT="test",
                   VOICE_DUPLEX_RELAYDB_PARTITION="default",
                   VOICE_DUPLEX_RELAYDB_TOKEN=issued["api_key"],
                   VOICE_DUPLEX_TEST_RELAYDB_ADDR=f"127.0.0.1:{port}",
                   VOICE_DUPLEX_TEST_DATABASE_URL=f"relaydb://127.0.0.1:{port}",
                   VOICE_DUPLEX_TEST_TRANSCRIPT_DIR=str(Path(root) / "app-transcripts"),
                   VOICE_DUPLEX_RELAYDB_MEMORY_AGENT="iter6-voice",
                   VOICE_DUPLEX_BENCHMARK_TURNS="1", VOICE_DUPLEX_RELAYDB_REUSE_CONNECTIONS="1",
                   VOICE_DUPLEX_RELAYDB_POSTCALL="0", VOICE_DUPLEX_RELAYDB_POSTCALL_STATUS="0")
        server = serve(cli, port, args.output / "server.log")
        try:
            for case in ("relaydb_store_satisfies_the_contract", "durable_operation_timings",
                         "memory_correction_and_forgetting"):
                run_test(args.contract, case, args.app, env, args.output, case, ignored=True)
            aligned = env.get("VOICE_DUPLEX_RELAYDB_PLAYBACK_ALIGNMENT") == "1"
            if aligned:
                run_test(args.contract, "relaydb_aligned_turn_seals_confirmed_prefix",
                         args.app, env, args.output, "aligned-seal", ignored=True)
            run_test(args.contract, "independent_tenant_cannot_read_primary_session",
                     args.app, dict(env, VOICE_DUPLEX_RELAYDB_TOKEN=other["api_key"],
                                    VOICE_DUPLEX_RELAYDB_TENANT="other"),
                     args.output, "wrong-tenant", ignored=True)
            for scope, misbound in [
                ("tenant", dict(env, VOICE_DUPLEX_RELAYDB_TOKEN=other["api_key"])),
                ("partition", dict(env, VOICE_DUPLEX_RELAYDB_PARTITION="other")),
            ]:
                run_test(args.contract, "relaydb_rejects_misbound_credential",
                         args.app, misbound, args.output, f"misbound-{scope}", ignored=True)
            assert command(port, other["api_key"], "get", collection="duplex_sessions",
                           id="must-not-exist") is None
            for index in range(args.mock_runs):
                # Alternate order on the fixed schedule to reduce ordering effects.
                for reuse in (index % 2, 1 - index % 2):
                    run_test(args.duplex, "mock_provider_streams_audio_and_supports_barge_in",
                             args.app, dict(env, VOICE_DUPLEX_RELAYDB_REUSE_CONNECTIONS=str(reuse)),
                             args.output, f"mock-{index:02}-reuse-{reuse}", reuse=bool(reuse))
            if args.speech:
                speech(args, port, issued, env)
            if args.postcall:
                # Issue the denial credential in the offline operator domain.
                stop(server)
                reader = cli_json(cli, "credential-issue", "test", "default", "--role", "reader")
                server = serve(cli, port, args.output / "postcall-server.log")
                workflow_smoke(args, port, issued, reader, env)
        finally:
            stop(server)
        server = serve(cli, port, args.output / "reopened-server.log")
        try:
            run_test(args.contract, "relaydb_recovered_contract_state", args.app, env, args.output,
                     "recovered", ignored=True)
            if aligned:
                run_test(args.contract, "relaydb_aligned_turn_reopens_without_unheard_text",
                         args.app, env, args.output, "aligned-reopened", ignored=True)
            for case in ("sessions_resume_with_a_signed_resume_token",
                         "concurrent_mock_sessions_are_isolated"):
                run_test(args.duplex, case, args.app, env, args.output, case)
        finally:
            stop(server)
        subprocess.run([*cli, "credential-revoke", issued["credential_id"]], check=True,
                       stdout=subprocess.DEVNULL)
        server = serve(cli, port, args.output / "revoked-server.log")
        try:
            run_test(args.contract, "relaydb_rejects_revoked_credential", args.app, env, args.output,
                     "revoked", ignored=True)
        finally:
            stop(server)


if __name__ == "__main__":
    main()
