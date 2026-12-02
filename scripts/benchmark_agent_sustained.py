#!/usr/bin/env python3
"""Measure scheduled audio frame delivery and scoped graph/vector reads over SQLite."""

import argparse
import asyncio
from collections import Counter
from contextlib import asynccontextmanager
import hashlib
import http.client
from importlib.metadata import version
from itertools import count
import json
import math
import os
from pathlib import Path
import platform
import shutil
import tempfile
import time
from urllib.parse import urlsplit

from websockets.asyncio.client import connect

from benchmark_agent_ecosystem import CLEAN_ENV, PREFIX, database, task_report
from verify_release_archive import verify_archive

TOOL = PREFIX + "context"
ARGS = {"collection": "knowledge", "graph_start": "catalog", "embedding": [1, 0]}
AUDIO = [0] * 640
AUDIO_RATE = 50
READER_RATE = 5
READER_COUNT = 4
ARM_TYPES = ("control", "http", "stdio", "paired")
DEFAULT_ARMS = ("control", "http", "stdio", "control")
START_DELAY = 0.25


def quantiles(values):
    ordered = sorted(values)
    return {f"p{percent}": round(ordered[math.ceil(len(ordered) * percent / 100) - 1] * 1000, 3)
            for percent in (50, 95, 99)} if ordered else {}


async def ws_call(channel, request_id, operation):
    await channel.send(json.dumps({"version": 1, "request_id": request_id, "command": operation}))
    reply = json.loads(await asyncio.wait_for(channel.recv(), 5))
    if reply.get("request_id") != request_id or reply.get("type") != "response":
        raise RuntimeError(reply.get("error", {}).get("code", "UNEXPECTED_VOICE_RESPONSE"))
    return reply["result"]


async def paced(start, seconds, rate, offset, call):
    outcomes = Counter()
    latencies = []
    schedule_to_completion = []
    for slot in range(round(seconds * rate)):
        due = start + (slot + offset) / rate
        if time.monotonic() < due:
            await asyncio.sleep(max(0, due - time.monotonic()))
        began = time.monotonic()
        if began >= due + 1 / rate:
            outcomes["missed_before_send"] += 1
            continue
        try:
            await call(slot)
        except (RuntimeError, OSError, TimeoutError) as error:
            code = str(error)
            outcomes[code if code.isupper() and len(code) <= 65 else type(error).__name__] += 1
        else:
            finished = time.monotonic()
            latencies.append(finished - began)
            schedule_to_completion.append(finished - due)
    return {"offered": round(seconds * rate), "completed": len(latencies), "errors": dict(outcomes),
            "service_ms": quantiles(latencies), "scheduled_to_completion_ms": quantiles(schedule_to_completion)}


async def voice(origin, token, label, begin, seconds):
    endpoint = origin.replace("http://", "ws://") + "/v1/ws"
    settings = {"additional_headers": {"Authorization": "Bearer " + token}, "proxy": None}
    async with connect(endpoint, **settings) as publisher, connect(endpoint, **settings) as playback:
        session = await ws_call(publisher, "open", {"op": "voice_open", "session_id": label,
                                                    "conversation_id": "benchmark", "ttl_seconds": 900})
        async def lease(fence, previous=None):
            return (await ws_call(publisher, "lease", {"op": "voice_manage", "request": {
                "action": "acquire", "fence": fence, "previous": previous, "ttl_seconds": 60,
            }}))["data"]
        active = await lease(session["fence"])
        await ws_call(playback, "subscribe", {"op": "voice_frames", "fence": active["fence"]})
        renew_at = time.monotonic() + 40
        media = []

        async def publish(slot):
            nonlocal active, renew_at
            if time.monotonic() >= renew_at:
                renewed = await lease(active["fence"], active["token"])
                assert renewed["fence"] == active["fence"]
                active = renewed
                renew_at = time.monotonic() + 40
            sent = time.monotonic()
            frame = {"fence": active["fence"], "sequence": slot, "data": {"kind": "audio", "bytes": AUDIO}}
            response = await ws_call(publisher, str(slot), {
                "op": "voice_frame_publish", "lease": active["token"], "frame": frame,
            })
            if not response.get("accepted"):
                raise RuntimeError("AUDIO_REJECTED")
            delivered = json.loads(await asyncio.wait_for(playback.recv(), 5))
            assert delivered["type"] == "voice_frame" and delivered["frame"] == frame
            media.append(time.monotonic() - sent)

        result = await paced(await begin(), seconds, AUDIO_RATE, 0, publish)
        result["audio_send_to_delivery_ms"] = quantiles(media)
        return result


def verify(result):
    if "error" in result:
        raise RuntimeError(result["error"]["code"])
    kinds = {entry["type"] for entry in result["result"]["items"]}
    assert {"graph_path", "vector"} <= kinds
    assert result["evidence"]


@asynccontextmanager
async def http_reader(origin, token):
    connection = http.client.HTTPConnection(urlsplit(origin).netloc, timeout=5)
    data = json.dumps(ARGS)
    headers = {"Authorization": "Bearer " + token, "Content-Type": "application/json"}

    def get():
        connection.request("POST", "/v1/agent/tools/" + TOOL, data, headers)
        response = connection.getresponse()
        return json.load(response)

    async def call(_):
        verify(await asyncio.to_thread(get))

    try:
        yield call
    finally:
        connection.close()


@asynccontextmanager
async def stdio_reader(binary, origin, token):
    process = await asyncio.create_subprocess_exec(
        binary, "mcp", "stdio", env={**CLEAN_ENV, "RELAYDB_URL": origin, "RELAYDB_API_KEY": token},
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )
    request_ids = count(1)

    async def rpc(method, params, notification=False):
        message = {"jsonrpc": "2.0", "method": method, "params": params}
        if not notification:
            message["id"] = next(request_ids)
        process.stdin.write((json.dumps(message) + "\n").encode())
        await process.stdin.drain()
        if not notification:
            reply = json.loads(await asyncio.wait_for(process.stdout.readline(), 5))
            assert reply["id"] == message["id"]
            if "error" in reply:
                raise RuntimeError("MCP_RPC_ERROR")
            return reply["result"]

    async def call(_):
        result = await rpc("tools/call", {"name": TOOL, "arguments": ARGS})
        verify(result["structuredContent"])

    try:
        await rpc("initialize", {"protocolVersion": "2025-11-25", "capabilities": {},
                  "clientInfo": {"name": "relaydb-sustained", "version": "1"}})
        await rpc("notifications/initialized", {}, notification=True)
        yield call
    finally:
        process.stdin.close()
        try:
            await asyncio.wait_for(process.wait(), 5)
        except TimeoutError:
            process.kill()
            await process.wait()


async def agent(binary, origin, token, transport, begin, seconds, offset):
    connection = http_reader(origin, token) if transport == "http" else stdio_reader(binary, origin, token)
    async with connection as call:
        # Warm clients in separate slots. Start-up synchronization can overflow
        # the shared reader before the intended timed arrival pattern starts.
        await asyncio.sleep(offset)
        for attempt in range(3):
            try:
                await call(0)
                break
            except RuntimeError as error:
                if str(error) not in {"OVERLOADED", "RATE_LIMITED"} or attempt == 2:
                    raise
                await asyncio.sleep(0.12)
        return {"transport": transport, **await paced(await begin(), seconds, READER_RATE, offset, call)}


async def run_arm(binary, origin, writer, reader, seconds, index, transport):
    lanes = {
        "control": (),
        "paired": ("http", "stdio", "stdio", "http"),
    }.get(transport, (transport,) * READER_COUNT)
    # Audio and reader setup must finish before arrival slots enter the window.
    ready = asyncio.Barrier(len(lanes) + 2)
    start = asyncio.get_running_loop().create_future()

    async def begin():
        await ready.wait()
        return await start

    async with asyncio.TaskGroup() as group:
        audio = group.create_task(voice(origin, writer, f"voice-{index}", begin, seconds))
        retrievals = [
            group.create_task(agent(binary, origin, reader, lane_transport, begin, seconds, lane / len(lanes)))
            for lane, lane_transport in enumerate(lanes)
        ]
        async with asyncio.timeout(15):
            await ready.wait()
        start.set_result(time.monotonic() + START_DELAY)
    return {"arm": transport, "arm_index": index, "seconds": seconds, "audio": audio.result(),
            "retrieval_lanes": [task.result() for task in retrievals]}


def fingerprint(file):
    with file.open("rb") as contents:
        return hashlib.file_digest(contents, "sha256").hexdigest()


def environment(binary, seconds, arms, archive):
    digest = fingerprint(binary)
    metadata = {
        "type": "environment", "schema_version": 2, "platform": platform.platform(),
        "logical_cpu_count": os.cpu_count(), "python_version": platform.python_version(),
        "websockets_version": version("websockets"), "binary_sha256": digest,
        "harness_sha256": fingerprint(Path(__file__)),
        "fixture_sha256": fingerprint(Path(__file__).with_name("benchmark_agent_ecosystem.py")),
        "backend": "sqlite", "payload": "640 zero bytes", "audio_offered_hz": AUDIO_RATE,
        "retrieval_offered_hz": READER_COUNT * READER_RATE, "agent_lanes": READER_COUNT,
        "seconds_per_arm": seconds, "planned_arms": arms, "utc_epoch": time.time(),
    }
    if archive is not None:
        release = verify_archive(archive)
        if release["executable_sha256"] != digest:
            raise ValueError("the benchmark executable differs from the verified release archive")
        metadata["release"] = release
    return metadata


async def main(binary, seconds, arms, archive):
    with tempfile.TemporaryDirectory(prefix="relaydb-agent-bin-") as directory:
        pinned = Path(directory) / binary.name
        shutil.copy2(binary, pinned)
        print(json.dumps(environment(pinned, seconds, arms, archive)), flush=True)
        with database(str(pinned)) as (origin, port, writer, reader):
            task_report(origin, port, writer, reader)
            for index, transport in enumerate(arms, start=1):
                result = await run_arm(str(pinned), origin, writer, reader, seconds, index, transport)
                print(json.dumps(result), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--arms", nargs="+", choices=ARM_TYPES, default=DEFAULT_ARMS)
    parser.add_argument("--release-archive", type=Path,
                        help="verify the release ZIP and bind its SHA-256 to this capture")
    options = parser.parse_args()
    if not 5 <= options.seconds <= 600:
        parser.error("--seconds must be 5..600")
    asyncio.run(main(options.binary.resolve(), options.seconds, options.arms, options.release_archive))
