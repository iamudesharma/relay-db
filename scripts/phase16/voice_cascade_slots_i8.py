"""Exercise separate real cascade sessions with matched provider slot counts."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import os
from pathlib import Path
import secrets
import subprocess
from tempfile import TemporaryDirectory
from threading import Event
import time
from urllib.request import urlopen
import wave

from voice_duplex_integration import cli_json, command, fingerprint, serve, stop
from voice_haru_i8 import free_port


def ready(proc, url):
    for _ in range(240):
        if proc.poll() is not None:
            raise RuntimeError(f"process exited before readiness ({proc.returncode})")
        try:
            with urlopen(url, timeout=.5):
                return
        except OSError:
            time.sleep(.25)
    raise RuntimeError("provider readiness timeout")


def fixture(app, output, zipformer):
    wav = zipformer / "test_wavs/0.wav"
    with wave.open(str(wav)) as audio:
        assert (audio.getnchannels(), audio.getsampwidth(), audio.getframerate()) == (1, 2, 16_000)
        pcm = output / "stimulus.pcm"
        pcm.write_bytes(audio.readframes(audio.getnframes()))
    official = app / "scripts/benchmark-local-voice.mjs"
    source = official.read_text()
    anchor = '      if (event.type === \'session.ready\') streamInput().catch(fail);'
    assert source.count(anchor) == 1
    source = source.replace(anchor, """      if (event.type === 'session.created' && event.session_id !== session.session_id) {
        fail(Error('session identity crossed WebSockets'));
      }
      if (event.type === 'session.ready') streamInput().catch(fail);""")
    source = source.replace("assistant_text: transcript.trim(),", "assistant_characters: transcript.trim().length,")
    start = source.index("for (let turn = 1; turn <= turns; turn++) {")
    source = source[:start] + """const results = await Promise.allSettled(Array.from({length: turns}, (_, i) => runTrial(i + 1)));
for (const outcome of results) {
  if (outcome.status === 'fulfilled') console.log(JSON.stringify({ outcome: 'ok', ...outcome.value }));
  else console.log(JSON.stringify({ outcome: 'failed', error: outcome.reason.message }));
}
if (results.some(result => result.status !== 'fulfilled')) process.exitCode = 1;
"""
    script = output / "cascade-fixture.mjs"
    script.write_text(source)
    return wav, pcm, script


def document_pressure(port, token, hz, stop_signal, output):
    began = time.monotonic()
    elapsed = 0
    count = 0
    failures = 0
    with output.open("x") as log:
        while not stop_signal.wait(max(0, began + count / hz - time.monotonic())):
            sent = time.monotonic()
            op = "transact" if count % 5 == 0 else "get"
            try:
                if op == "transact":
                    result = command(port, token, op, idempotency_key=f"voice-pressure-{count}",
                                     mutations=[{"op": "upsert", "collection": "pressure",
                                                 "document": {"id": "fixture", "body": {"position": count}}}])
                    if not result["committed"]:
                        raise ValueError("pressure write did not commit")
                else:
                    result = command(port, token, op, collection="pressure", id="fixture")
                    if not result or result["id"] != "fixture":
                        raise ValueError("pressure fixture row is missing")
                outcome = "ok"
            except (OSError, ValueError, RuntimeError, KeyError) as error:
                failures += 1
                outcome = str(error) if isinstance(error, RuntimeError) else type(error).__name__
            elapsed = time.monotonic() - began
            log.write(json.dumps({"ordinal": count, "operation": op, "due_s": count / hz,
                                  "sent_s": sent - began, "done_s": elapsed, "outcome": outcome}) + "\n")
            count += 1
    return {"offered": count, "succeeded": count - failures, "elapsed_s": elapsed, "rate": hz}


def run(args):
    args.output.mkdir(parents=True)
    models = args.models
    llm = models / "llm/LFM2.5-350M-Q5_K_M.gguf"
    pocket = models / "tts/pocket/pocket-tts"
    zipformer = models / "stt/zipformer-streaming-en-20m"
    wav, pcm, driver = fixture(args.app, args.output, zipformer)
    if args.multiturn:
        driver = Path(__file__).with_name("voice_cascade_multiturn_i9.mjs").resolve()
    fingerprints = {str(path): fingerprint(path) for path in (
        args.relaydb, args.voice, llm, pocket, wav, pcm, driver, *sorted(zipformer.glob("*.onnx")),
    )}
    with TemporaryDirectory(prefix="relaydb-cascade-") as root:
        cli = [args.relaydb, "--data-dir", root]
        if args.native:
            cli.extend(["--native-storage", "--global-wal"])
        subprocess.run([*cli, "init", "--shards", "1"], check=True, stdout=subprocess.DEVNULL)
        issued = cli_json(cli, "tenant-create", "default")
        pressure_credential = cli_json(cli, "tenant-create", "voice-pressure") if args.pressure_hz else None
        ports = set()
        while len(ports) < 4:
            ports.add(free_port())
        db_port, voice_port, llm_port, pocket_port = sorted(ports)
        sampled = {"voice": 0, "llm": 0, "pocket": 0, "relaydb": 0, "aggregate": 0}
        with ExitStack() as cleanup:
            db = serve(cli, db_port, args.output / "relaydb.log")
            cleanup.callback(stop, db)

            pressure_driver = document_pressure
            if args.pressure_profile == "mixed":
                import voice_mixed_pressure

                voice_mixed_pressure.seed(db_port, pressure_credential["api_key"])
                pressure_driver = voice_mixed_pressure.run
                fingerprints[str(Path(voice_mixed_pressure.__file__))] = fingerprint(voice_mixed_pressure.__file__)

            def launch(label, command, env=None):
                output = cleanup.enter_context((args.output / f"{label}.log").open("w"))
                proc = subprocess.Popen(command, stdout=output, stderr=output, env=env)
                cleanup.callback(stop, proc)
                return proc

            settings = dict(os.environ, HF_HUB_OFFLINE="1")
            llm_proc = launch("llm", ["llama-server", "-m", llm, "--host", "127.0.0.1", "--port",
                                     str(llm_port), "-np", str(args.slots), "-c", str(args.slots * 4096),
                                     "-ngl", "99", "--no-webui"], settings)
            pocket_proc = launch("pocket", [pocket, "serve", "--language", "english_18m_2026-10",
                                           "--host", "127.0.0.1", "--port", str(pocket_port), "--quantize"], settings)
            ready(llm_proc, f"http://127.0.0.1:{llm_port}/health")
            ready(pocket_proc, f"http://127.0.0.1:{pocket_port}/health")
            endpoint = f"http://127.0.0.1:{voice_port}"
            env = dict(os.environ, VOICE_DUPLEX_DEV_MODE="true", VOICE_DUPLEX_HOST="127.0.0.1",
                       VOICE_DUPLEX_PORT=str(voice_port), VOICE_DUPLEX_PUBLIC_BASE_URL=endpoint,
                       VOICE_DUPLEX_API_KEYS="", VOICE_DUPLEX_API_KEY=secrets.token_urlsafe(32),
                       VOICE_DUPLEX_DATABASE_URL=f"relaydb://127.0.0.1:{db_port}",
                       VOICE_DUPLEX_RELAYDB_TOKEN=issued["api_key"], VOICE_DUPLEX_RELAYDB_TENANT="default",
                       VOICE_DUPLEX_RELAYDB_PARTITION="default", VOICE_DUPLEX_RELAYDB_COMPOUND_SETUP="1",
                       VOICE_DUPLEX_RELAYDB_REUSE_CONNECTIONS="1",
                       VOICE_DUPLEX_MAX_LOCAL_MODEL_SESSIONS=str(args.slots),
                       VOICE_DUPLEX_LOCAL_STT_PROVIDER="zipformer",
                       VOICE_DUPLEX_LOCAL_ZIPFORMER_DIR=str(zipformer),
                       VOICE_DUPLEX_LOCAL_LLM_URL=f"http://127.0.0.1:{llm_port}/v1",
                       VOICE_DUPLEX_LOCAL_TTS_PROVIDER="pocket",
                       VOICE_DUPLEX_LOCAL_TTS_URL=f"http://127.0.0.1:{pocket_port}",
                       VOICE_DUPLEX_TRANSCRIPTS_ENABLED="false", VOICE_BENCH_URL=endpoint)
            if args.screen_seconds:
                env.update(VOICE_DUPLEX_SETUP_TRACE="1", RUST_LOG="warn,voice_duplex::readiness=info")
            app = launch("voice", [args.voice], env)
            ready(app, endpoint + "/healthz")
            pressure_result = None
            if args.pressure_hz:
                executor = cleanup.enter_context(ThreadPoolExecutor(max_workers=1))
                stop_pressure = Event()
                cleanup.callback(stop_pressure.set)
                pressure_result = executor.submit(
                    pressure_driver, db_port, pressure_credential["api_key"], args.pressure_hz,
                    stop_pressure, args.output / "pressure.jsonl",
                )
            began = time.monotonic()
            if args.screen_seconds:
                env["VOICE_BENCH_SCREEN_SECONDS"] = str(args.screen_seconds)
            with (args.output / "turns.jsonl").open("w") as raw, (args.output / "driver.stderr").open("w") as errors:
                command_line = ["node", driver, "local_models", pcm, args.output, str(args.slots)]
                if args.multiturn:
                    children = {"voice": app, "llm": llm_proc, "pocket": pocket_proc, "relaydb": db}
                    by_pid = {child.pid: name for name, child in children.items()}
                    with (args.output / "process-samples.jsonl").open("w") as samples, subprocess.Popen(
                        command_line, env=env, stdout=raw, stderr=errors,
                    ) as result:
                        cleanup.callback(lambda: result.kill() if result.poll() is None else None)
                        while result.poll() is None:
                            elapsed = time.monotonic() - began
                            timeout = args.screen_seconds + 60 if args.screen_seconds else 90
                            if elapsed > timeout:
                                result.kill()
                                raise TimeoutError("multi-turn fixture exceeded its outer deadline")
                            listing = subprocess.run(
                                ["ps", "-o", "pid=,rss=,%cpu=", "-p", ",".join(map(str, by_pid))],
                                check=True, capture_output=True, text=True,
                            )
                            observed = {}
                            for line in listing.stdout.splitlines():
                                pid, rss, cpu = line.split()
                                name = by_pid[int(pid)]
                                observed[name] = {"rss_bytes": int(rss) * 1024, "cpu_percent": float(cpu)}
                                sampled[name] = max(sampled[name], int(rss) * 1024)
                            aggregate = sum(value["rss_bytes"] for value in observed.values())
                            sampled["aggregate"] = max(sampled["aggregate"], aggregate)
                            samples.write(json.dumps({"elapsed_s": elapsed, "processes": observed}) + "\n")
                            time.sleep(.5)
                else:
                    result = subprocess.run(command_line, env=env, stdout=raw, stderr=errors, timeout=90)
            duration = time.monotonic() - began
            if pressure_result is not None:
                stop_pressure.set()
                pressure = pressure_result.result(timeout=10)
            with urlopen(endpoint + "/metrics", timeout=5) as metrics:
                (args.output / "voice-metrics.prom").write_bytes(metrics.read(1024 * 1024))
            turns = [json.loads(line) for line in (args.output / "turns.jsonl").read_text().splitlines()]
            sessions = []
            for _ in range(100):
                sessions = command(db_port, issued["api_key"], "list",
                                   collection="duplex_sessions", after_id=None, limit=8)
                if len(sessions) == args.slots and all(row["body"]["status"] == "ended" for row in sessions):
                    break
                time.sleep(.05)
            ended = sum(row["body"]["status"] == "ended" for row in sessions)
    accepted = sum(row.get("first_audible_after_input_ms") is not None for row in turns)
    summary = {
        "offered": args.slots, "accepted_with_audio": accepted, "durable_ended": ended,
        "driver_exit": result.returncode, "duration_s": duration, "turns": turns, "sha256": fingerprints,
        "backend": "native" if args.native else "sqlite",
    }
    if args.multiturn:
        summary.update(process_peak_rss_bytes=sampled, child_exits={
            role: child.returncode for role, child in children.items()
        })
    if args.screen_seconds:
        summary["requested_screen_s"] = args.screen_seconds
    if args.pressure_hz:
        key = "mixed_pressure" if args.pressure_profile == "mixed" else "document_pressure"
        summary[key] = pressure
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    return int(result.returncode != 0 or accepted != args.slots or ended != args.slots
               or (args.pressure_hz and pressure["offered"] != pressure["succeeded"]))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("relaydb", "app", "voice", "models", "output"):
        parser.add_argument(f"--{name}", type=lambda path: Path(path).resolve(), required=True)
    parser.add_argument("--slots", type=int, choices=[1, 2, 4], required=True)
    parser.add_argument("--native", action="store_true")
    parser.add_argument("--multiturn", action="store_true")
    parser.add_argument("--screen-seconds", type=int, choices=[30, 300])
    parser.add_argument("--pressure-hz", type=int, choices=[0, 4], default=0)
    parser.add_argument("--pressure-profile", choices=["documents", "mixed"], default="documents")
    args = parser.parse_args()
    if args.screen_seconds and not args.multiturn:
        parser.error("--screen-seconds requires --multiturn")
    if args.pressure_hz and not args.screen_seconds:
        parser.error("--pressure-hz requires --screen-seconds")
    if args.pressure_profile == "mixed" and not args.pressure_hz:
        parser.error("--pressure-profile mixed requires --pressure-hz 4")
    raise SystemExit(run(args))
