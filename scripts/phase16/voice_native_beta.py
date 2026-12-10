"""Run a pinned, loopback-only Voice Duplex beta on an experimental Native root."""
import argparse
from contextlib import ExitStack, contextmanager
from http.client import HTTPConnection, HTTPException
import json
import os
from pathlib import Path
import secrets
import signal
import subprocess
from tempfile import TemporaryDirectory
import time
from voice_duplex_integration import cli_json, command, fingerprint, stop
from voice_haru_i8 import free_port


def path(value):
    return Path(value).resolve()


def pin(args):
    zipformer = args.models / "stt/zipformer-streaming-en-20m"
    files = {
        "relaydb": args.relaydb, "voice": args.voice,
        "llama": args.llama_server,
        "llm_weights": args.models / "llm/LFM2.5-350M-Q5_K_M.gguf",
        "pocket": args.models / "tts/pocket/pocket-tts",
        "stt_tokens": zipformer / "tokens.txt",
    }
    graphs = sorted(zipformer.glob("*.onnx"))
    if len(graphs) != 3:
        raise ValueError("expected exactly three pinned streaming Zipformer graphs")
    files.update({model.name: model for model in graphs})
    pinned = {name: {"path": str(file), "sha256": fingerprint(file)} for name, file in files.items()}
    with args.manifest.open("x") as output:
        json.dump({"version": 1, "inputs": pinned}, output, indent=2)
        output.write("\n")


def read_pins(manifest):
    values = json.loads(manifest.read_text())
    if values["version"] != 1:
        raise ValueError("unsupported beta manifest version")
    files = {}
    for name, value in values["inputs"].items():
        file = path(value["path"])
        if fingerprint(file) != value["sha256"]:
            raise ValueError(f"pinned beta input changed ({name})")
        files[name] = file
    expected_stt = {file for file in files.values() if file.suffix == ".onnx"}
    live_stt = set(files["stt_tokens"].parent.glob("*.onnx"))
    if len(expected_stt) != 3 or live_stt != expected_stt:
        raise ValueError("streaming Zipformer graph set changed")
    return files


def cli(files, root):
    return [files["relaydb"], "--data-dir", root, "--native-storage", "--global-wal"]


def init(files, state):
    state.mkdir(mode=0o700)
    args = cli(files, state / "db")
    subprocess.run([*args, "init", "--shards", "1"], check=True, stdout=subprocess.DEVNULL)
    issued = cli_json(args, "tenant-create", "default")
    descriptor = os.open(state / "auth.json", os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(descriptor, "w") as output:
        json.dump({"relaydb_token": issued["api_key"], "voice_key": secrets.token_urlsafe(32),
                   "ticket_secret": secrets.token_urlsafe(48)}, output)


def spawn(stack, logs, children, name, args, env=None):
    file = stack.enter_context((logs / f"{name}.log").open("x"))
    child = subprocess.Popen(args, stdout=file, stderr=file, env=env)
    children[name] = child
    stack.callback(stop_and_record, child, logs / f"{name}.status")
    return child


def stop_and_record(child, status):
    expected = child.poll() is None
    if expected and status.stem in ("relaydb", "restored", "rollback"):
        child.send_signal(signal.SIGINT)
        try:
            child.wait(timeout=15)
        except subprocess.TimeoutExpired:
            stop(child)
    else:
        stop(child)
    status.write_text(json.dumps({"exit": child.returncode, "shutdown_requested": expected}) + "\n")


def voice_env(files, auth, db_port, voice_port, llm_port, tts_port):
    origin = f"http://127.0.0.1:{voice_port}"
    # Keep an operator's unrelated Voice Duplex configuration out of the beta.
    env = {
        key: value for key, value in os.environ.items()
        if not key.startswith("VOICE_DUPLEX_")
        and key not in ("OPENAI_API_KEY", "GEMINI_API_KEY", "OPENAI_API_KEY_FILE", "GEMINI_API_KEY_FILE")
        and not key.lower().endswith("_proxy")
    }
    return dict(
        env, NO_PROXY="127.0.0.1,localhost,::1", no_proxy="127.0.0.1,localhost,::1",
        RUST_LOG="voice_duplex=info",
        VOICE_DUPLEX_HOST="127.0.0.1", VOICE_DUPLEX_PORT=str(voice_port),
        VOICE_DUPLEX_PUBLIC_BASE_URL=origin, VOICE_DUPLEX_DEV_MODE="true",
        VOICE_DUPLEX_API_KEY=auth["voice_key"], VOICE_DUPLEX_TICKET_SECRET=auth["ticket_secret"],
        VOICE_DUPLEX_DATABASE_URL=f"relaydb://127.0.0.1:{db_port}",
        VOICE_DUPLEX_RELAYDB_TOKEN=auth["relaydb_token"], VOICE_DUPLEX_RELAYDB_TENANT="default",
        VOICE_DUPLEX_RELAYDB_PARTITION="default", VOICE_DUPLEX_RELAYDB_COMPOUND_SETUP="1",
        VOICE_DUPLEX_RELAYDB_REUSE_CONNECTIONS="1", VOICE_DUPLEX_TRANSCRIPTS_ENABLED="false",
        VOICE_DUPLEX_SETUP_TRACE="1",
        VOICE_DUPLEX_REQUIRED_PROVIDERS="local_models",
        VOICE_DUPLEX_MAX_LOCAL_MODEL_SESSIONS="1", VOICE_DUPLEX_LOCAL_STT_PROVIDER="zipformer",
        VOICE_DUPLEX_LOCAL_ZIPFORMER_DIR=str(files["stt_tokens"].parent),
        VOICE_DUPLEX_LOCAL_LLM_URL=f"http://127.0.0.1:{llm_port}/v1",
        VOICE_DUPLEX_LOCAL_TTS_PROVIDER="pocket",
        VOICE_DUPLEX_LOCAL_TTS_URL=f"http://127.0.0.1:{tts_port}",
    )


def await_bound(child, log, marker):
    for _ in range(120):
        if child.poll() is not None:
            raise RuntimeError(f"beta child exited before binding ({child.returncode})")
        with log.open() as output:
            if marker in output.read(32 * 1024):
                return
        time.sleep(0.1)
    raise TimeoutError("beta child did not announce its listening address")


def await_http(child, port, endpoint, token=None, *, attempts=240):
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    for _ in range(attempts):
        if child.poll() is not None:
            raise RuntimeError(f"beta child exited at startup ({child.returncode})")
        connection = HTTPConnection("127.0.0.1", port, timeout=1)
        try:
            connection.request("GET", endpoint, headers=headers)
            reply = connection.getresponse()
            if reply.status == 200:
                data = reply.read(256 * 1024 + 1)
                if len(data) > 256 * 1024:
                    raise ValueError("beta readiness reply exceeded its budget")
                return data
            if token and reply.status in (401, 403):
                raise RuntimeError("RelayDB beta credential was refused")
        except (OSError, HTTPException):
            pass
        finally:
            connection.close()
        time.sleep(0.25)
    raise TimeoutError(f"beta child on loopback port {port} did not become ready")


def await_relaydb(db, db_port, token, log):
    await_bound(db, log, f"RelayDB listening on 127.0.0.1:{db_port}")
    scope = json.loads(await_http(db, db_port, "/v1/agent/capabilities", token))
    if (scope["tenant"], scope["project"], scope["backend"]) != ("default", "default", "native"):
        raise ValueError("capabilities do not match the beta tenant, partition and Native backend")
    allowed = ("backend", "agent_inbox", "workflow_event_triggers", "intelligent_context_http",
               "unified_agent_context", "agent_tool_execution", "agent_context_checkpoints",
               "agent_declarative_execution")
    return {field: scope[field] for field in allowed if field in scope}


def runtime_flags(profile):
    if profile == "reference":
        return []
    return ["--native-compact-wal", "--native-adaptive-groups", "--bounded-background-progress"]


def voice_status(child, port, log):
    scalars = {"voice_duplex_active_sessions", "voice_duplex_active_provider_tasks"}
    snapshot = {"provider_input_queue_depth_max": 0, "provider_input_queue_samples": 0,
                "audio_output_pressure_transitions": 0, "audio_output_stall_entries": 0}
    with log.open("rb") as trace:
        size = os.fstat(trace.fileno()).st_size
        tail = min(size, 256 * 1024)
        trace.seek(size - tail)
        for line in trace.read(tail).splitlines():
            if b'stage="output_queue_pressure"' in line:
                snapshot["audio_output_pressure_transitions"] += 1
                if b"stalled=true" in line:
                    snapshot["audio_output_stall_entries"] += 1
    snapshot["pressure_log_tail_limited"] = tail < size
    try:
        body = await_http(child, port, "/metrics", attempts=1).decode()
    except (OSError, RuntimeError):
        snapshot["metrics_endpoint"] = "unavailable"
        return snapshot
    snapshot["metrics_endpoint"] = "ok"
    for line in body.splitlines():
        name, _, value = line.partition(" ")
        if name in scalars:
            snapshot[name.removeprefix("voice_duplex_")] = int(value)
        elif name.startswith("voice_duplex_queue_depth{") and 'direction="audio_input"' in name:
            snapshot["provider_input_queue_depth_max"] = max(snapshot["provider_input_queue_depth_max"], int(value))
            snapshot["provider_input_queue_samples"] += 1
    return snapshot


@contextmanager
def service(files, state, logs, ports, profile="reference"):
    auth = json.loads((state / "auth.json").read_text())
    logs.mkdir(mode=0o700)
    (logs / "runtime-profile.json").write_text(json.dumps({"profile": profile, "flags": runtime_flags(profile)}) + "\n")
    db_port, voice_port, llm_port, tts_port = ports
    children = {}
    with ExitStack() as stack:
        db = spawn(stack, logs, children, "relaydb",
                   [*cli(files, state / "db"), *runtime_flags(profile),
                    "serve", "--listen", f"127.0.0.1:{db_port}", "--metrics-on-shutdown"])
        capabilities = await_relaydb(db, db_port, auth["relaydb_token"], logs / "relaydb.log")
        (logs / "backend-capabilities.json").write_text(json.dumps(capabilities) + "\n")
        llm = spawn(stack, logs, children, "llm", [
            files["llama"], "-m", files["llm_weights"], "--host", "127.0.0.1",
            "--port", str(llm_port), "-np", "1", "-c", "4096", "-ngl", "99", "--no-webui",
        ])
        tts = spawn(stack, logs, children, "tts", [
            files["pocket"], "serve", "--language", "english_18m_2026-10", "--host", "127.0.0.1",
            "--port", str(tts_port), "--quantize",
        ], dict(os.environ, HF_HUB_OFFLINE="1"))
        await_http(llm, llm_port, "/health")
        await_http(tts, tts_port, "/health")
        voice = spawn(stack, logs, children, "voice", [files["voice"]],
                      voice_env(files, auth, *ports))
        await_bound(voice, logs / "voice.log", f"address=127.0.0.1:{voice_port}")
        await_http(voice, voice_port, "/readyz")
        yield auth, children
        (logs / "voice-status.json").write_text(json.dumps(voice_status(voice, voice_port, logs / "voice.log")) + "\n")


def smoke_session(port, key, logs):
    data = json.dumps({
        "provider": "local_models", "model": "local", "turn_detection": "server_vad",
        "audio": {"input_sample_rate": 16000, "output_sample_rate": 24000, "channels": 1},
    })

    def request(token):
        connection = HTTPConnection("127.0.0.1", port, timeout=10)
        try:
            connection.request("POST", "/v1/sessions", data, {
                "Authorization": f"Bearer {token}", "Content-Type": "application/json",
            })
            result = connection.getresponse()
            return result.status, json.loads(result.read(64 * 1024))
        finally:
            connection.close()

    if request(secrets.token_urlsafe(32))[0] != 401:
        raise ValueError("an unauthorized application key reached session creation")
    status, session = request(key)
    if status != 200:
        raise ValueError(f"authenticated beta session creation failed (HTTP {status})")
    driver_path = Path(__file__).with_name("voice_native_beta_smoke.mjs")
    with (logs / "session-driver.log").open("x") as log:
        result = subprocess.run(
            ["node", driver_path], text=True, timeout=30,
            input=json.dumps({"origin": f"http://127.0.0.1:{port}", **session}),
            stdout=log, stderr=log,
        )
    (logs / "session-driver.status").write_text(f"exit={result.returncode}\n")
    result.check_returncode()
    return session["session_id"]

def smoke_shutdown_metrics(logs, name):
    result = json.loads((logs / f"{name}.status").read_text())
    if result != {"exit": 0, "shutdown_requested": True}:
        raise RuntimeError(f"{name} did not finish graceful shutdown")
    with (logs / f"{name}.log").open("rb") as log:
        log.seek(max(0, os.fstat(log.fileno()).st_size - 256 * 1024))
        lines = log.read(256 * 1024).splitlines()
    for line in reversed(lines):
        if not line.startswith(b"{"):
            continue
        snapshot = json.loads(line)
        if {"write_queues", "write_budget", "native_durability"} <= snapshot.keys():
            domains = snapshot["native_durability"]
            if not domains or any(domain["recovery_required"] for domain in domains):
                raise ValueError(f"{name} did not report healthy Native WAL domains")
            return len(domains)
    raise ValueError(f"{name} did not report durability and write admission metrics")


def smoke(files, logs, profile="reference"):
    with TemporaryDirectory(prefix="relaydb-native-beta-") as tmp:
        state = Path(tmp) / "original"
        init(files, state)
        ports = set()
        while len(ports) != 4:
            ports.add(free_port())
        ports = tuple(sorted(ports))
        with service(files, state, logs, ports, profile) as (auth, _):
            document = {"id": "recovery", "body": {"fixture": "native-voice-beta"}}
            receipt = command(ports[0], auth["relaydb_token"], "transact", mutations=[
                {"op": "insert", "collection": "beta_verify", "document": document},
            ], idempotency_key="beta-recovery-fixture")
            if not receipt["committed"]:
                raise ValueError("beta recovery fixture did not commit")
            session_id = smoke_session(ports[1], auth["voice_key"], logs)
        live_domains = smoke_shutdown_metrics(logs, "relaydb")
        archive = Path(tmp) / "archive"
        subprocess.run([*cli(files, state / "db"), "backup", archive], check=True)
        restored = Path(tmp) / "restored"
        subprocess.run([*cli(files, restored), "restore", archive], check=True)
        children = {}
        with ExitStack() as stack:
            db = spawn(stack, logs, children, "restored", [
                *cli(files, restored), *runtime_flags(profile),
                "serve", "--listen", f"127.0.0.1:{ports[0]}", "--metrics-on-shutdown",
            ])
            await_relaydb(db, ports[0], auth["relaydb_token"], logs / "restored.log")
            recovered = command(ports[0], auth["relaydb_token"], "get", collection="beta_verify", id="recovery")
            if recovered["body"] != document["body"]:
                raise ValueError("restored document changed")
            session = command(ports[0], auth["relaydb_token"], "get",
                              collection="duplex_sessions", id=session_id)
            if (session["body"]["tenant"], session["body"]["status"]) != ("default", "ended"):
                raise ValueError("restored voice session changed")
        restored_domains = smoke_shutdown_metrics(logs, "restored")
        rollback_domains = None
        if profile == "experimental":
            with ExitStack() as stack:
                db = spawn(stack, logs, children, "rollback", [
                    *cli(files, state / "db"), "serve", "--listen", f"127.0.0.1:{ports[0]}",
                    "--metrics-on-shutdown",
                ])
                await_relaydb(db, ports[0], auth["relaydb_token"], logs / "rollback.log")
                original = command(ports[0], auth["relaydb_token"], "get",
                                   collection="beta_verify", id="recovery")
                if original["body"] != document["body"]:
                    raise ValueError("reference profile did not reopen the original root")
            rollback_domains = smoke_shutdown_metrics(logs, "rollback")
        for root in (state / "db", archive, restored):
            for file in root.rglob("*"):
                if file.is_file():
                    with file.open("rb") as item:
                        if item.read(16) == b"SQLite format 3\0":
                            raise ValueError("unexpected SQLite-format file in Native beta")
    print(json.dumps({"local_provider_readiness": "ok", "restored_authenticated_read": "ok",
                      "authenticated_session_ended_and_restored": True,
                      "live_archive_restored_sqlite_format_matches": 0,
                      "live_native_wal_domains": live_domains,
                      "reference_rollback_domains": rollback_domains,
                      "restored_native_wal_domains": restored_domains}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="operation", required=True)
    define = commands.add_parser("pin")
    for name in ("relaydb", "voice", "llama-server", "models"):
        define.add_argument(f"--{name}", required=True, type=path)
    define.add_argument("manifest", type=path)
    for name in ("init", "serve", "smoke", "backup", "restore"):
        commands.add_parser(name).add_argument("manifest", type=path)
    for name in ("init", "serve", "backup"):
        commands.choices[name].add_argument("state", type=path)
    launch = commands.choices["serve"]
    launch.add_argument("--ports", nargs=4, type=int, default=[17400, 18080, 18088, 58013])
    for name in ("serve", "smoke"):
        commands.choices[name].add_argument("logs", type=path)
        commands.choices[name].add_argument("--runtime-profile", default="reference",
                                            choices=("reference", "experimental"))
    for name in ("backup", "restore"):
        commands.choices[name].add_argument("archive", type=path)
    commands.choices["restore"].add_argument("new_database_root", type=path)
    args = parser.parse_args()
    if args.operation == "pin":
        return pin(args)
    files = read_pins(args.manifest)
    match args.operation:
        case "init":
            init(files, args.state)
        case "serve":
            if len(set(args.ports)) != 4 or any(not 1024 <= port <= 65535 for port in args.ports):
                parser.error("expected four distinct unprivileged numeric ports")
            signal.signal(signal.SIGTERM, lambda *_: signal.raise_signal(signal.SIGINT))
            with service(files, args.state, args.logs, args.ports, args.runtime_profile) as (_, children):
                print(json.dumps({"voice_readiness": f"http://127.0.0.1:{args.ports[1]}/readyz"}), flush=True)
                try:
                    while all(child.poll() is None for child in children.values()):
                        try:
                            children["voice"].wait(timeout=0.5)
                        except subprocess.TimeoutExpired:
                            continue
                    raise RuntimeError("beta service child exited")
                except KeyboardInterrupt:
                    pass
        case "backup":
            subprocess.run([*cli(files, args.state / "db"), "backup", args.archive], check=True)
        case "restore":
            subprocess.run([*cli(files, args.new_database_root), "restore", args.archive], check=True)
        case "smoke":
            smoke(files, args.logs, args.runtime_profile)


if __name__ == "__main__":
    main()
