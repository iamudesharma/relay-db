"""Qualify the existing Haru provider over disposable loopback RelayDB storage."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import time
from urllib.request import urlopen
import wave

from voice_duplex_integration import cli_json, command, fingerprint, serve, stop


WEIGHTS = "e0e5fdd049b41c0510cac04f30468795565ec7f532aeb4552730d75406be19df"
LIBRARY = "06e1e5191af2967434ec3e1f766e683f7d0bd73f1c9bf6f072d2d8a65b7e79cf"


def free_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def scenario(app_runner, output, wav):
    with wave.open(str(wav)) as input_audio:
        assert (input_audio.getnchannels(), input_audio.getsampwidth(), input_audio.getframerate()) == (1, 2, 16000)
        pcm = input_audio.readframes(input_audio.getnframes())
    sample_ms = len(pcm) / 32
    pause_ms = 540
    fixture = output / "stimulus.pcm"
    fixture.write_bytes(pcm + bytes(pause_ms * 32) + pcm)
    original = app_runner.read_text()
    source = original

    def amend(anchor, replacement):
        nonlocal source
        assert source.count(anchor) == 1, anchor
        source = source.replace(anchor, replacement)

    amend("  const session = await response.json();", """  const session = await response.json();
  if (session.resume_token != null) throw Error('Haru incorrectly offered signed resume');""")
    amend("  let sentSamples = 0;", """  let sentSamples = 0;
  let firstPCM;
  let audibleOverlap = 0;
  const generations = new Set();
  const fixtureMS = Number(process.env.HARU_FIXTURE_CLIP_MS);
  const pauseMS = Number(process.env.HARU_FIXTURE_PAUSE_MS);""")
    amend("        const arrived = performance.now();", """        const arrived = performance.now();
        firstPCM ??= arrived;
        generations.add(new DataView(data).getBigUint64(12).toString());
        const position = arrived - inputStart;
        const duringClip = (position >= 0 && position < fixtureMS)
          || (position >= fixtureMS + pauseMS && position < 2 * fixtureMS + pauseMS);
        if (duringClip) {
          for (let offset = 0; offset + 960 <= frame.length; offset += 960) {
            if (rms(frame.subarray(offset, offset + 960)) >= 327.68) { audibleOverlap++; break; }
          }
        }""")
    amend("    assistant_text: transcript.trim(),", """    assistant_characters: transcript.trim().length,
    first_delivered_pcm_after_input_start_ms: firstPCM === undefined ? null : Math.round(firstPCM - inputStart),
    audible_output_frames_while_sending_clips: audibleOverlap,
    output_generation_count: generations.size,
    resume_advertised: false,""")
    driver = output / "provider-fixture.mjs"
    driver.write_text(source)
    return fixture, driver, {
        "HARU_FIXTURE_CLIP_MS": str(sample_ms), "HARU_FIXTURE_PAUSE_MS": str(pause_ms),
        "voice_runner_sha256": hashlib.sha256(original.encode()).hexdigest(),
    }


def run(args):
    args.output.mkdir(parents=True)
    assert fingerprint(args.model) == WEIGHTS
    assert fingerprint(args.library) == LIBRARY
    fixture, driver, sample = scenario(args.app / "scripts/benchmark-local-voice.mjs", args.output, args.wav)
    output = {"backend": args.backend, "sample": sample, "artifacts": {
        name: fingerprint(path) for name, path in (
            ("relaydb", args.relaydb), ("voice_duplex", args.voice), ("audio", args.wav),
            ("stimulus", fixture), ("runner", driver),
        )}, "assets": {"model": WEIGHTS, "library": LIBRARY}, "load": list(os.getloadavg())}
    report = args.output / "summary.json"
    report.write_text(json.dumps(output, indent=2) + "\n")
    with tempfile.TemporaryDirectory(prefix="relaydb-i8-haru-") as root:
        cli = [args.relaydb, "--data-dir", root]
        if args.backend == "native":
            cli.extend(("--native-storage", "--global-wal"))
        subprocess.run([*cli, "init", "--shards", "1"], check=True, stdout=subprocess.DEVNULL)
        tenant = cli_json(cli, "tenant-create", "default")
        db_port, app_port = free_port(), free_port()
        while app_port == db_port:
            app_port = free_port()
        db = serve(cli, db_port, args.output / "relaydb.log")
        app = None
        started = time.monotonic()
        try:
            endpoint = f"http://127.0.0.1:{app_port}"
            env = dict(os.environ, VOICE_DUPLEX_DEV_MODE="true", VOICE_DUPLEX_HOST="127.0.0.1",
                       VOICE_DUPLEX_PORT=str(app_port), VOICE_DUPLEX_PUBLIC_BASE_URL=endpoint,
                       VOICE_DUPLEX_API_KEYS="", VOICE_DUPLEX_API_KEY=secrets.token_urlsafe(32),
                       VOICE_DUPLEX_DATABASE_URL=f"relaydb://127.0.0.1:{db_port}",
                       VOICE_DUPLEX_RELAYDB_TOKEN=tenant["api_key"], VOICE_DUPLEX_RELAYDB_TENANT="default",
                       VOICE_DUPLEX_RELAYDB_PARTITION="default", VOICE_DUPLEX_RELAYDB_COMPOUND_SETUP="1",
                       VOICE_DUPLEX_HARU_MODEL=str(args.model), VOICE_DUPLEX_HARU_LIBRARY=str(args.library),
                       VOICE_DUPLEX_HARU_DEVICE="gpu", VOICE_DUPLEX_HARU_CONNECT_TIMEOUT_SECONDS="60",
                       VOICE_DUPLEX_TRANSCRIPTS_ENABLED="false", VOICE_BENCH_URL=endpoint,
                       HARU_FIXTURE_CLIP_MS=sample["HARU_FIXTURE_CLIP_MS"],
                       HARU_FIXTURE_PAUSE_MS=sample["HARU_FIXTURE_PAUSE_MS"])
            with (args.output / "voice.log").open("w") as handle:
                app = subprocess.Popen([args.voice], env=env, stdout=handle, stderr=handle)
            for _ in range(200):
                if app.poll() is not None:
                    raise RuntimeError("Voice Duplex exited before readiness")
                try:
                    with urlopen(endpoint + "/healthz", timeout=.5):
                        break
                except OSError:
                    time.sleep(.05)
            else:
                raise RuntimeError("Voice Duplex failed to become ready")
            with (args.output / "frames.jsonl").open("w") as capture, (args.output / "driver.stderr").open("w") as errors:
                probe = subprocess.run(["node", driver, "haru", fixture, args.output, "1"],
                                       env=env, stdout=capture, stderr=errors, timeout=95)
            output["driver_exit"] = probe.returncode
            if probe.returncode:
                raise RuntimeError("Haru PCM fixture failed")
            frames = json.loads((args.output / "frames.jsonl").read_text())
            if not frames["pcm_duration_seconds"] or frames["output_generation_count"] != 1:
                raise RuntimeError("Haru stream did not yield continuous single-generation PCM")
            output["frames"] = frames
            with urlopen(endpoint + "/metrics", timeout=5) as metrics:
                (args.output / "voice-metrics.prom").write_bytes(metrics.read(1024 * 1024))
            for _ in range(100):
                sessions = command(db_port, tenant["api_key"], "list", collection="duplex_sessions",
                                   after_id=None, limit=8)
                if len(sessions) == 1 and sessions[0]["body"]["status"] == "ended":
                    break
                time.sleep(.05)
            else:
                raise RuntimeError("Haru session termination did not reach durable store")
            output["durable_session_ended"] = True
            stop(db)
            db = serve(cli, db_port, args.output / "relaydb-reopen.log")
            row = command(db_port, tenant["api_key"], "get", collection="duplex_sessions",
                          id=sessions[0]["id"])
            assert row["body"]["status"] == "ended"
            output["ended_survived_reopen"] = True
        finally:
            if app is not None:
                stop(app)
                output["app_exit"] = app.returncode
            stop(db)
            output["relaydb_exit"] = db.returncode
            output["elapsed_s"] = time.monotonic() - started
            report.write_text(json.dumps(output, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("relaydb", "voice", "app", "model", "library", "wav", "output"):
        parser.add_argument(f"--{name}", required=True, type=lambda path: Path(path).resolve())
    parser.add_argument("--backend", choices=["sqlite", "native"], required=True)
    run(parser.parse_args())
