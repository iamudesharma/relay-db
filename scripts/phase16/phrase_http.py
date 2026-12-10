#!/usr/bin/env python3
"""Benchmark persistent authenticated HTTP phrase searches on both backends."""

import argparse
from contextlib import closing
import hashlib
from http.client import HTTPConnection
import json
import math
import os
from pathlib import Path
import re
import signal
import subprocess
import tempfile
import time


def cli(base, env, *command):
    return json.loads(subprocess.check_output([*base, *command], env=env))


def measure(binary, backend, language_fixture=None):
    env = {key: value for key, value in os.environ.items() if not key.startswith("RELAYDB_")}
    with tempfile.TemporaryDirectory(prefix="relaydb-phrase-http-") as temporary:
        directory = Path(temporary)
        base = [str(binary), "--data-dir", str(directory / "db")]
        if backend == "native":
            base.extend(["--native-storage", "--global-wal"])
        cli(base, env, "init", "--shards", "1")
        writer = cli(base, env, "tenant-create", "phrases")["api_key"]
        reader = cli(base, env, "credential-issue", "phrases", "default", "--role", "reader")["api_key"]
        log = directory / "server.log"
        with log.open("w") as stream:
            server = subprocess.Popen([*base, "serve", "--listen", "127.0.0.1:0"],
                                      env=env, stdout=stream, stderr=stream)
        try:
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline and server.poll() is None:
                ready = re.search(r"^RelayDB listening on 127\.0\.0\.1:(\d+)$", log.read_text(), re.M)
                if ready:
                    break
                time.sleep(.025)
            else:
                raise RuntimeError(f"{backend} did not announce loopback readiness")
            with closing(HTTPConnection("127.0.0.1", int(ready[1]), timeout=10)) as connection:
                return workloads(connection, writer, reader, language_fixture)
        finally:
            if server.poll() is None:
                server.send_signal(signal.SIGINT)
                try:
                    server.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    server.kill()
                    server.wait()


def workloads(connection, writer, reader, language_fixture=None):
    sequence = 0
    last_sent = 0.0

    def call(command, token, expected=200):
        nonlocal sequence, last_sent
        sequence += 1
        payload = json.dumps(dict(version=1, request_id=str(sequence), command=command))
        time.sleep(max(0, last_sent + .015 - time.monotonic()))
        last_sent = time.monotonic()
        start = time.perf_counter_ns()
        connection.request("POST", "/v1/command", payload, {
            "Authorization": "Bearer " + token, "Content-Type": "application/json",
        })
        reply = connection.getresponse()
        data = json.loads(reply.read())
        elapsed = time.perf_counter_ns() - start
        assert reply.status == expected and data.get("request_id") == str(sequence), (
            command["op"], reply.status, data.get("error"),
        )
        return data.get("result"), elapsed

    rows = []
    count = 64
    profiles = []
    for profile, text, phrase, matches in (
        ("near-limit", "a " * 16_000, "a r", True),
        ("dense", "a " * 4_095, "a r", True),
        ("short", "a ", "a r", True),
        ("rare-first", "a " * 4_095, "r a", False),
    ):
        documents = [text + ("r" if i % 2 == 0 else "g r") for i in range(count)]
        expected = [[f"{i:03}", None] for i in range(0, count, 2)] if matches else []
        profiles.append((profile, documents, [(profile, phrase, expected)]))
    if language_fixture:
        profiles.append(("language", language_fixture["documents"], [
            (f"language-{i}", q["phrase"], q["expected"])
            for i, q in enumerate(language_fixture["queries"])
        ]))
    for profile, documents, queries in profiles:
        count = len(documents)
        definition = dict(source="documents", model="phrase", model_version="v1",
                          dimensions=384, max_records=count, max_index_bytes=64 << 20)
        schema = dict(op="graph_transact", collection=profile,
                      mutations=[dict(op="define_search_index", value=definition)])
        call(schema, reader, expected=403)
        call(schema, writer)
        for first in range(0, count, 4):
            mutations = [
                dict(op="insert", collection=profile,
                     document=dict(id=f"{i:03}", body=dict(text=documents[i])))
                for i in range(first, min(first + 4, count))
            ]
            receipt, _ = call(dict(op="transact", mutations=mutations), writer)
            assert receipt["committed"]
        for task in ("rebuild", "verify"):
            index, _ = call(dict(op="search", collection=profile, request=dict(op=task)), writer)
            assert index["state"]["ready"] and index["state"]["records"] == count

        for label, phrase, expected in queries:
            query = dict(op="search", collection=profile, request=dict(op="query", query=dict(
                valid_at=0, text=dict(mode="phrase", text=phrase), limit=32,
                rank_window=64, require_complete=True,
            )))
            samples = []
            for sample in range(55):
                result, elapsed = call(query, reader)
                assert [hit["id"] for hit in result["hits"]] == [row[0] for row in expected], label
                for hit, (_, score) in zip(result["hits"], expected, strict=True):
                    assert score is None or math.isclose(hit["text_score"], score, rel_tol=1e-12), label
                assert result["plan"] == "bm25" and not result["incomplete"]
                assert result["watermark"] == index["state"]["indexed_watermark"]
                if sample >= 5:
                    samples.append(elapsed)
            rows.append(dict(profile=label, query=phrase, documents=count,
                             matches=len(expected), elapsed_ns=samples))
        call(dict(op="search", collection=profile, request=dict(op="release")), writer)
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--language-fixture", type=Path)
    args = parser.parse_args()
    binaries = {"before": args.before.resolve(), "after": args.after.resolve()}
    digest = {label: hashlib.sha256(path.read_bytes()).hexdigest()
              for label, path in binaries.items()}
    fixture = args.language_fixture.read_bytes() if args.language_fixture else None
    language = json.loads(fixture) if fixture else None
    arms = [("sqlite", "before"), ("native", "after"), ("native", "before"), ("sqlite", "after")]
    with args.output.open("x") as output:
        for repeat, order in enumerate((arms, reversed(arms))):
            for backend, variant in order:
                load = os.getloadavg()
                for result in measure(binaries[variant], backend, language):
                    print(json.dumps(dict(backend=backend, variant=variant,
                                          sha256=digest[variant], repeat=repeat,
                                          language_sha256=hashlib.sha256(fixture).hexdigest() if fixture else None,
                                          load_1_5_15=load, **result)), file=output, flush=True)


if __name__ == "__main__":
    main()
