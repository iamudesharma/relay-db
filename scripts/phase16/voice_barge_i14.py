"""Record the original two-turn speech barge fixture and controlled overlap."""

import argparse
from contextlib import closing, contextmanager
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import os
from pathlib import Path
import struct
import tempfile
from threading import Lock, Thread
import time
from urllib.parse import urlsplit
import wave

from voice_duplex_integration import cli_json, fingerprint, run_test, serve, stop
from voice_haru_i8 import free_port


def describe_wav(path):
    with wave.open(str(path)) as source:
        assert (source.getnchannels(), source.getsampwidth(), source.getframerate()) == (1, 2, 16000)
        pcm = source.readframes(source.getnframes())
    frames = list(struct.unpack(f"<{len(pcm) // 2}h", pcm))
    onset = next(index for index in range(0, len(frames), 320)
                 if math.sqrt(sum(value ** 2 for value in frames[index:index + 320])
                              / len(frames[index:index + 320])) >= 350)
    return {"file": str(path), "sha256": fingerprint(path), "duration_ms": len(frames) / 16,
            "first_frame_above_350_rms_ms": onset / 16}


@contextmanager
def held_first_stream(upstream, log):
    """Forward both real model calls, holding the first server response before dispatch."""
    upstream = urlsplit(upstream)
    if upstream.hostname != "127.0.0.1":
        raise ValueError("local LFM endpoint required")
    lock = Lock()
    started = time.monotonic()
    count = 0

    class Proxy(BaseHTTPRequestHandler):
        def do_POST(self):
            nonlocal count
            length = int(self.headers.get("Content-Length", "0"))
            if self.path != "/v1/chat/completions" or not 0 < length <= 128 * 1024:
                self.send_error(400)
                return
            body = self.rfile.read(length)
            with lock:
                count += 1
                first = count == 1
                with log.open("a") as output:
                    output.write(json.dumps({"ordinal": count, "request_ms": 1000 * (time.monotonic() - started),
                                             "delay_ms": 1200 if first else 0}) + "\n")
            if first:
                time.sleep(1.2)
            with closing(HTTPConnection(upstream.hostname, upstream.port, timeout=45)) as connection:
                connection.request("POST", self.path, body, {"Content-Type": "application/json"})
                answer = connection.getresponse()
                try:
                    self.send_response(answer.status)
                    self.send_header("Content-Type", answer.getheader("Content-Type", "application/json"))
                    self.end_headers()
                    while chunk := answer.read1(4096):
                        self.wfile.write(chunk)
                except (BrokenPipeError, ConnectionResetError):
                    return

        def log_message(self, *_args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Proxy) as server:
        server.daemon_threads = False
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/v1"
        finally:
            server.shutdown()
            thread.join()


def observe(args, env, name, wav):
    env = dict(env, VOICE_DUPLEX_LOCAL_SAMPLE_WAV=str(wav), VOICE_DUPLEX_BARGE_TRACE="1",
               VOICE_DUPLEX_BARGE_TIMEOUT_SECONDS="12")
    failure = None
    try:
        output = run_test(args.smoke, "local_models_end_to_end_smoke", args.app, env, args.output,
                          name, ignored=True)
    except RuntimeError as error:
        failure = str(error)
        output = (args.output / f"{name}.log").read_text()
    events = [row for line in output.splitlines() if line.startswith("{")
              if "event" in (row := json.loads(line))]
    starts = [row for row in events if row["event"] == "input_audio.started"]
    created = next((row for row in events if row["event"] == "response.created"), None)
    generation = None if created is None else created["generation"]
    done = next((row for row in events if row["event"] == "response.done"
                 and row["generation"] == generation), None)
    cleared = next((row for row in events if row["event"] == "audio.cleared"
                    and row["generation"] == generation), None)
    outcome = "unclassified"
    if failure is None and cleared:
        outcome = "interrupted"
    elif done and done["status"] == "completed" and len(starts) >= 2 and done["elapsed_us"] < starts[1]["elapsed_us"]:
        outcome = "completed_before_second_vad"
    elif cleared and "STALE_FENCE" in output:
        outcome = "stale_fence_after_clear"
    print(json.dumps({"case": name, "outcome": outcome, "failure": failure,
                      "first_created": created, "first_completed": done,
                      "second_vad": starts[1] if len(starts) > 1 else None, "first_cleared": cleared}), flush=True)
    return outcome


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("relaydb", "app", "smoke", "wav", "long-wav", "output"):
        parser.add_argument(f"--{name}", required=True, type=lambda path: Path(path).resolve())
    parser.add_argument("--backend", required=True, choices=("sqlite", "native"))
    parser.add_argument("--llm-url", required=True)
    parser.add_argument("--repeat-short", type=int, default=1)
    args = parser.parse_args()
    if not 1 <= args.repeat_short <= 5:
        parser.error("the short-wave repetitions must be between 1 and 5")
    args.output.mkdir(parents=True)
    print(json.dumps({"backend": args.backend, "relaydb_sha256": fingerprint(args.relaydb),
                      "short": describe_wav(args.wav), "long": describe_wav(args.long_wav)}), flush=True)
    with tempfile.TemporaryDirectory(prefix="relaydb-i14-barge-") as root:
        cli = [args.relaydb, "--data-dir", root]
        if args.backend == "native":
            cli.extend(["--native-storage", "--global-wal"])
        cli_json(cli, "init", "--shards", "1")
        issued = cli_json(cli, "tenant-create", "test")
        port = free_port()
        env = dict(os.environ, VOICE_DUPLEX_LOCAL_LLM_URL=args.llm_url,
                   VOICE_DUPLEX_RELAYDB_TENANT="test", VOICE_DUPLEX_RELAYDB_PARTITION="default",
                   VOICE_DUPLEX_RELAYDB_TOKEN=issued["api_key"], VOICE_DUPLEX_RELAYDB_REUSE_CONNECTIONS="1",
                   VOICE_DUPLEX_TEST_DATABASE_URL=f"relaydb://127.0.0.1:{port}",
                   VOICE_DUPLEX_TEST_TRANSCRIPT_DIR=str(Path(root) / "transcripts"))
        server = serve(cli, port, args.output / "server.log")
        try:
            originals = []
            for index in range(args.repeat_short):
                name = "short-original" if index == 0 else f"short-original-{index + 1}"
                originals.append(observe(args, env, name, args.wav))
            with held_first_stream(args.llm_url, args.output / "held-provider.jsonl") as endpoint:
                held = observe(args, dict(env, VOICE_DUPLEX_LOCAL_LLM_URL=endpoint), "short-held-first-stream", args.wav)
            long = observe(args, env, "long-control", args.long_wav)
            memory = env.copy()
            memory.pop("VOICE_DUPLEX_TEST_DATABASE_URL")
            without_database = observe(args, memory, "short-memory-control", args.wav)
            acceptable = ("interrupted", "completed_before_second_vad")
            assert all(result in acceptable for result in originals) and without_database in acceptable
            assert held == long == "interrupted"
        finally:
            stop(server)


if __name__ == "__main__":
    main()
