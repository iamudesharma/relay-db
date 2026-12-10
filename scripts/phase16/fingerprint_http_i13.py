#!/usr/bin/env python3
"""Match version-one replay semantics and measure authenticated request latency."""
import argparse
from collections import defaultdict
import json
from pathlib import Path
import subprocess
import tempfile
import time

from passage_retrieval import percentile, server_connection, sha


def workload():
    profiles = {
        "small": [{"text": "hello"}],
        "nested": [{"items": [
            {"item": i, "properties": {"available": True, "text": "métrique"}}
            for i in range(80)
        ]} for _ in range(4)],
        "escaped": [{"text": 'é\\\"' * 2600} for _ in range(8)],
    }
    for name, values in profiles.items():
        yield name, dict(op="transact", idempotency_key=f"stored-{name}",
                         mutations=[dict(op="insert", collection="receipts",
                                         document=dict(id=f"{name}-{i}", body=body))
                                    for i, body in enumerate(values)])


class Client:
    def __init__(self, connection, key, timing=False):
        self.connection = connection
        self.headers = {"Authorization": f"Bearer {key}", "Content-Type": "application/json"}
        self.sent = self.sequence = 0
        self.timings = {}
        if timing:
            self.headers["X-RelayDB-Timing"] = "1"

    def call(self, command, expected=200):
        time.sleep(max(0, self.sent + .015 - time.monotonic()))
        payload = json.dumps(dict(version=1, request_id=str(self.sequence), command=command),
                             ensure_ascii=False, separators=(",", ":")).encode()
        self.sequence += 1
        self.sent = time.monotonic()
        self.connection.request("POST", "/v1/command", payload, self.headers)
        response = self.connection.getresponse()
        self.timings = {
            name.strip(): float(duration)
            for field in (response.getheader("server-timing") or "").split(",")
            if ";dur=" in field
            for name, duration in [field.split(";dur=", 1)]
        }
        raw = response.read()
        elapsed = (time.monotonic() - self.sent) * 1000
        result = json.loads(raw)
        if response.status != expected:
            raise RuntimeError(f"{command['op']} returned {response.status} {result.get('error', {}).get('code')}")
        return result, elapsed


def run(backend, out, old, new, *, matched=False, pairs=2):
    out.mkdir()
    cases = list(workload())
    backend_flags = ["--native-storage", "--global-wal"] if backend == "native" else []
    records = []
    with tempfile.TemporaryDirectory(prefix="relaydb-i13-digest-") as root:
        arguments = ["--data-dir", root, *backend_flags]
        reference = ["--benchmark-reference-fingerprint"] if matched else []
        initial = [str(old), *arguments, *reference]
        subprocess.run([*initial, "init"], check=True, capture_output=True)
        credentials = subprocess.check_output([*initial, "tenant-create", "replay"])
        key = json.loads(credentials)["api_key"]
        with server_connection(initial, out / "seed.log", out / "seed.status") as (_, connection):
            client = Client(connection, key)
            for _, command in cases:
                result, _ = client.call(command)
                assert result["result"]["committed"]
            baseline, _ = client.call(dict(op="event_head"))
        orders = (("before", "after"), ("after", "before"))
        for pair in range(pairs):
            order = orders[pair % len(orders)]
            for arm in order:
                binary = old if arm == "before" else new
                flags = reference if arm == "before" else []
                prefix = f"{pair}-{arm}"
                with server_connection([str(binary), *arguments, *flags], out / f"{prefix}.log",
                                       out / f"{prefix}.status") as (_, connection):
                    client = Client(connection, key, timing=matched)
                    for name, command in cases:
                        for i in range(70):
                            result, elapsed = client.call(command)
                            assert result["result"]["committed"]
                            if i >= 5:
                                records.append(dict(arm=arm, pair=pair, profile=name, ms=elapsed,
                                                    server_ms=client.timings))
                    _, original = cases[0]
                    changed = json.loads(json.dumps(original))
                    changed["mutations"][0]["document"]["body"]["text"] = "changed"
                    result, _ = client.call(changed, 409)
                    assert result["error"]["code"] == "IDEMPOTENCY_CONFLICT"
                    cursor, _ = client.call(dict(op="event_head"))
                    assert cursor["result"] == baseline["result"]
    with (out / "samples.jsonl").open("x") as stream:
        for row in records:
            print(json.dumps(row), file=stream)
    groups = defaultdict(list)
    for row in records:
        groups[row["arm"], row["pair"], row["profile"]].append(row["ms"])
    results = [dict(arm=arm, pair=pair, profile=profile, samples=len(values),
                    p50_ms=percentile(values, .5), p95_ms=percentile(values, .95),
                    p99_ms=percentile(values, .99))
               for (arm, pair, profile), values in sorted(groups.items())]
    with (out / "summary.json").open("x") as output:
        json.dump(dict(backend=backend, before_sha256=sha(old), after_sha256=sha(new), matched=matched,
                       receipt_replay_queries=len(records), results=results), output, indent=2)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("backend", choices=("sqlite", "native"))
    for argument in ("output", "before", "after"):
        parser.add_argument(argument, type=Path)
    parser.add_argument("--matched", action="store_true", help="switch both arms in one benchmark executable")
    parser.add_argument("--pairs", type=int, choices=range(1, 9), default=2)
    args = parser.parse_args()
    if args.matched and sha(args.before) != sha(args.after):
        parser.error("matched mode requires an identical executable")
    run(args.backend, args.output, args.before.resolve(), args.after.resolve(),
        matched=args.matched, pairs=args.pairs)


if __name__ == "__main__":
    main()
