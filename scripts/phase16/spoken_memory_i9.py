"""Verify reviewed memories in real local Cascade prompts on a disposable RelayDB."""

from contextlib import closing, contextmanager
import argparse
import hashlib
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread
from urllib.parse import urlsplit
import wave

from postcall_extraction_evaluation import module
from voice_duplex_integration import cli_json, command, fingerprint, run_test, serve, stop
from voice_haru_i8 import free_port


@contextmanager
def prompt_probe(upstream, *, observe_envelope=None, observe_request=None, observe_spoken_input=None):
    """Inspect only the synthetic request's retrieved memory entries and forward inference."""
    address = urlsplit(upstream)
    assert address.hostname == "127.0.0.1"
    captures = []

    class Proxy(BaseHTTPRequestHandler):
        def do_POST(self):
            size = int(self.headers["Content-Length"])
            if self.path != "/v1/chat/completions" or size > 128 * 1024:
                self.send_error(400)
                return
            request = self.rfile.read(size)
            payload = json.loads(request)
            records = []
            if payload.get("stream"):
                if observe_request is not None:
                    observe_request(len(request))
                for message in payload["messages"]:
                    if message["role"] != "user":
                        continue
                    if not message["content"].startswith("{"):
                        if observe_spoken_input is not None:
                            observe_spoken_input(message["content"])
                        continue
                    try:
                        envelope = json.loads(message["content"])
                    except ValueError:
                        continue
                    if isinstance(envelope, dict) and observe_envelope is not None:
                        observe_envelope(envelope, len(request))
                    retrieved = envelope.get("retrieved") if isinstance(envelope, dict) else None
                    if retrieved:
                        records.extend(json.loads(retrieved)["records"])
                captures.append([
                    {"id": item["id"], "version": item["version"],
                     "verification": item["source_verification"],
                     "text_sha256": hashlib.sha256(item["text"].encode()).hexdigest()}
                    for item in records
                ])
            with closing(http.client.HTTPConnection(address.hostname, address.port, timeout=60)) as conn:
                conn.request("POST", self.path, request, {"Content-Type": "application/json"})
                reply = conn.getresponse()
                self.send_response(reply.status)
                self.send_header("Content-Type", reply.getheader("Content-Type", "application/json"))
                self.end_headers()
                try:
                    while data := reply.read1(4096):
                        self.wfile.write(data)
                        self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError):
                    pass

        def log_message(self, *_args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Proxy) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/v1", captures
        finally:
            server.shutdown()
            thread.join()


def synthesize(out, name, statement):
    with TemporaryDirectory(prefix="relaydb-i9-fixture-audio-") as root:
        source = Path(root) / "source.wav"
        converted = Path(root) / "converted.wav"
        # Pocket's pinned local English voice generates reproducible synthetic
        # input without any user recording or remote synthesis.
        subprocess.run(["curl", "-fsS", "--max-time", "30", "-F", f"text={statement}",
                        "-o", source, os.environ["VOICE_DUPLEX_LOCAL_TTS_URL"] + "/tts"], check=True)
        subprocess.run(["/usr/bin/afconvert", "-f", "WAVE", "-d", "LEI16@16000", "-c", "1",
                        source, converted], check=True)
        with wave.open(str(converted)) as recording:
            assert (recording.getnchannels(), recording.getsampwidth(), recording.getframerate()) == (1, 2, 16_000)
            samples = recording.readframes(recording.getnframes())
    wav = out / f"{name}.wav"
    with wave.open(str(wav), "wb") as output:
        output.setparams((1, 2, 16_000, 0, "NONE", "not compressed"))
        output.writeframes(bytes(9_600) + samples)
    return wav


def run(args):
    out = args.output
    out.mkdir(parents=True)
    phrases = {
        "origin": "I prefer short replies.",
        "question": "What kind of replies do I prefer?",
        "correction": "I prefer long replies.",
    }
    samples = {}
    for kind, phrase in phrases.items():
        if captured := os.environ.get("RELAYDB_SPOKEN_WAV_FIXTURE"):
            retained = out / f"{kind}.wav"
            shutil.copyfile(Path(captured) / retained.name, retained)
            samples[kind] = retained
        else:
            samples[kind] = synthesize(out, kind, phrase)
    script = args.app / "scripts/postcall-worker.py"
    worker = module(script)
    print(json.dumps({
        "backend": args.backend,
        "sha256": {p.name: fingerprint(p) for p in [args.relaydb, args.speech, script, *samples.values()]},
    }), flush=True)
    with TemporaryDirectory(prefix="relaydb-i9-spoken-memory-") as root, prompt_probe(args.llm_url) as (proxy, captures):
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
            VOICE_DUPLEX_RELAYDB_MEMORY_AGENT="iteration9-spoken",
            VOICE_DUPLEX_RELAYDB_POSTCALL_STATUS="1", VOICE_DUPLEX_RELAYDB_GROUNDED_POSTCALL="1",
            VOICE_DUPLEX_RELAYDB_PLAYBACK_ALIGNMENT=str(int(args.align)),
            VOICE_DUPLEX_TRANSCRIPT_RETENTION_DAYS="30", VOICE_DUPLEX_POSTCALL_MODEL="local",
            VOICE_DUPLEX_SYNTHETIC_LIFECYCLE="1", VOICE_DUPLEX_BENCHMARK_TURNS="1",
            VOICE_DUPLEX_LOCAL_VAD_SILENCE_MS="650", VOICE_DUPLEX_LOCAL_LLM_URL=proxy,
        )
        collection = worker.private_memory_collection("test", "tester", env["VOICE_DUPLEX_RELAYDB_MEMORY_AGENT"])

        def request(op, **kwargs):
            return command(port, issued["api_key"], op, **kwargs)

        def records(collection):
            cursor = None
            for _ in range(8):
                page = request("list", collection=collection, after_id=cursor, limit=8)
                yield from page
                if len(page) < 8:
                    return
                cursor = page[-1]["id"]
            raise RuntimeError("synthetic fixture exceeded its record budget")

        def invoke(phase, *flags):
            completed = subprocess.run([sys.executable, script, *flags], env=env, cwd=args.app,
                                       capture_output=True, text=True, timeout=90)
            print(json.dumps({"phase": phase, "exit": completed.returncode}), flush=True)
            if completed.returncode:
                (out / f"{phase}.stderr").write_text(completed.stderr)
                completed.check_returncode()
            return json.loads(completed.stdout)

        def speech(phase, stimulus, postcall, expected):
            start = len(captures)
            log = run_test(args.speech, "local_pipeline_latency_benchmark", args.app,
                           dict(env, VOICE_DUPLEX_RELAYDB_POSTCALL=str(int(postcall)),
                                VOICE_DUPLEX_LOCAL_SAMPLE_WAV=str(samples[stimulus])),
                           out, phase, ignored=True)
            session = re.search(r'"finalized_fixture_session":"([^"]+)"', log)[1]
            source, = [row for row in records(worker.TRANSCRIPTS)
                       if row["body"]["session_id"] == session and row["body"]["role"] == "user"
                       and row["body"]["final_chunk"]]
            prompt, = captures[start:]
            assert [(row["id"], row["version"], row["text_sha256"]) for row in prompt] == expected, (phase, prompt)
            assert all(row["verification"] == "verified_reviewed_transcript" for row in prompt), phase
            print(json.dumps({"phase": phase, "synthetic_recognition": source["body"]["text"],
                              "prompt_memory": prompt}), flush=True)
            return session, source

        def approve(session, source, original=None):
            assert invoke("drain") == {"completed": 3}
            assert invoke("drain-idempotent") == {"completed": 0}
            artifact, = [row for row in request("list", collection=worker.ARTIFACTS, after_id=None, limit=8)
                         if row["body"]["kind"] == "candidates" and row["body"]["session_id"] == session]
            reviewed = invoke("review", "--review", artifact["id"], "--principal", "tester")
            assert len(reviewed["proposals"]) == 1, artifact["body"]["diagnostics"]
            proposal, = reviewed["proposals"]
            evidence = proposal["evidence"]
            assert (evidence["id"], evidence["version"], proposal["quote"]) == (
                source["id"], source["version"], source["body"]["text"],
            )
            assert proposal["attribute"] == "reply_length"
            flags = ("--approve", artifact["id"], "--principal", "tester",
                     "--proposal", proposal["proposal_id"], "--confirm-user-statement")
            if original is not None:
                flags += ("--correct-memory", original, "--expected-version", "1")
            identity = invoke("approve", *flags)["memory_id"]
            assert invoke("approve-idempotent", *flags)["memory_id"] == identity
            return identity, hashlib.sha256(proposal["quote"].encode()).hexdigest()

        def memory(op, **values):
            return request("persistent_memory", collection=collection, scope="private",
                           request={"op": op, **values})

        server = serve(cli, port, out / "server.log")
        try:
            env["VOICE_DUPLEX_RELAYDB_MEMORY_AUTHORITY_ID"] = worker.post(
                f"http://{address}/v1/agent/capabilities", None, issued["api_key"]
            )["agent_id"]
            session, source = speech("origin", "origin", True, [])
            if args.preflight:
                assert invoke("drain") == {"completed": 3}
                artifacts = request("list", collection=worker.ARTIFACTS, after_id=None, limit=8)
                candidates, = [row for row in artifacts if row["body"]["kind"] == "candidates"]
                assert candidates["body"]["proposals"], candidates["body"]["diagnostics"]
                print(json.dumps({"outcome": "origin-preflight", "candidates": len(candidates["body"]["proposals"])}),
                      flush=True)
                return
            identity, original = approve(session, source)
            recorded = memory("inspect", id=identity)["record"]
            assert recorded["version"] == 1 and recorded["lifecycle"] == "semantic"
            speech("later-session", "question", False, [(identity, 1, original)])
            correction, corrected = speech("correction", "correction", True, [(identity, 1, original)])
            same_id, revision = approve(correction, corrected, original=identity)
            assert same_id == identity and revision != original
            assert memory("inspect", id=identity)["record"]["version"] == 2
            speech("corrected-session", "question", False, [(identity, 2, revision)])
            memory("forget", id=identity, mutation_id="forget-fixture", expected_version=2)
            speech("forgotten-session", "question", False, [])
        finally:
            stop(server)
        server = serve(cli, port, out / "reopened.log")
        try:
            assert memory("inspect", id=identity)["record"] is None
            speech("reopened-session", "question", False, [])
        finally:
            stop(server)
    print(json.dumps({"outcome": "pass", "backend": args.backend, "reviewed": True,
                      "corrected": True, "forgotten_after_restart": True}), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=["sqlite", "native"], required=True)
    parser.add_argument("--llm-url", required=True)
    parser.add_argument("--align", action="store_true")
    parser.add_argument("--preflight", action="store_true")
    for name in ("relaydb", "app", "speech", "output"):
        parser.add_argument(f"--{name}", type=lambda path: Path(path).resolve(), required=True)
    run(parser.parse_args())
