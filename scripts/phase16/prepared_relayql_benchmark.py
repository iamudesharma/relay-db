"""Compare direct and prepared RelayQL over one authenticated loopback HTTP connection."""

import argparse
import hashlib
import http.client
import json
import os
from pathlib import Path
import socket
import statistics
import subprocess
import tempfile
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=lambda value: Path(value).resolve())
    parser.add_argument("output", type=Path)
    parser.add_argument("--backend", choices=("sqlite", "native"), default="sqlite")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    with args.binary.open("rb") as release:
        sha256 = hashlib.file_digest(release, "sha256").hexdigest()
    host_before = os.getloadavg()
    with tempfile.TemporaryDirectory(prefix="relaydb-prepared-query-") as directory:
        cli = [args.binary, "--data-dir", directory]
        if args.backend == "native":
            cli.extend(["--native-storage", "--global-wal"])
        subprocess.run([*cli, "init", "--shards", "1"], check=True, capture_output=True)
        issued = json.loads(subprocess.check_output([*cli, "tenant-create", "prepared"]))
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        with (args.output / "server.log").open("w") as log:
            server = subprocess.Popen([*cli, "serve", "--listen", f"127.0.0.1:{port}"],
                                      stdout=log, stderr=log)
        try:
            for _ in range(100):
                if server.poll() is not None:
                    raise RuntimeError("isolated server exited during startup")
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                        break
                except OSError:
                    time.sleep(0.03)
            else:
                raise TimeoutError("isolated server did not start")
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            headers = {"Content-Type": "application/json",
                       "Authorization": f"Bearer {issued['api_key']}"}
            with (args.output / "observations.jsonl").open("w") as trace:
                results = run(connection, headers, trace)
            connection.close()
        finally:
            server.terminate()
            try:
                server.wait(timeout=10)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()
    summary = {"backend": args.backend, "executable_sha256": sha256,
               "host_load_before": host_before, "host_load_after": os.getloadavg(),
               "results": results}
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")


def run(connection, headers, trace):
    command_number = 0

    def command(payload, **labels):
        nonlocal command_number
        command_number += 1
        body = json.dumps({"version": 1, "request_id": str(command_number), "command": payload})
        started = time.perf_counter_ns()
        connection.request("POST", "/v1/command", body, headers)
        response = connection.getresponse()
        received = response.read()
        taken = time.perf_counter_ns() - started
        value = json.loads(received)
        fields = {"request": command_number, "status": response.status,
                  "roundtrip_ns": taken, "request_bytes": len(body.encode()), **labels}
        trace.write(json.dumps(fields) + "\n")
        trace.flush()
        if response.status != 200:
            raise RuntimeError(f"{payload['op']} returned {response.status}: {value.get('error')}")
        return value["result"], fields

    document = {"amount": 7, "category": "voice", "tenant": "fixture", "eligible": True,
                "readiness": "ready", "provider": "local", "media": "pcm", "state": "open"}
    command({"op": "transact", "mutations": [
        {"op": "insert", "collection": "observations", "document": {"id": "m1", "body": document}}
    ]}, mode="seed")
    profiles = {
        "compact": (
            "SELECT amount FROM observations WHERE category = $category AND amount <= $cap LIMIT 4",
            {"category": "text", "cap": "number"},
        ),
        "eight_predicates": (
            "SELECT amount, category FROM observations WHERE category = $category AND amount <= $cap "
            "AND tenant = $tenant AND eligible = $eligible AND readiness = $readiness "
            "AND provider = $provider AND media = $media AND state = $state ORDER BY id ASC LIMIT 4",
            {"category": "text", "cap": "number", "tenant": "text", "eligible": "boolean",
             "readiness": "text", "provider": "text", "media": "text", "state": "text"},
        ),
    }
    collected = {}
    for profile, (statement, declarations) in profiles.items():
        registered, preparation = command({"op": "relayql_prepare", "statement": statement, "scan_limit": 32,
                                           "parameter_types": declarations}, mode="prepare", profile=profile)
        collected[profile] = {"preparation": preparation, "direct": [], "prepared": []}
        for batch in range(4):
            # Forty paired requests plus setup stay below the fixed 100/s tenant
            # cap. Drain each pass before starting the next.
            time.sleep(1.05)
            for sample in range(20):
                index = batch * 20 + sample
                params = {name: document[name] for name in declarations if name != "cap"}
                params["cap"] = 7 + (index % 4)
                queries = {
                    "direct": {"op": "relayql", "statement": statement, "parameters": params,
                               "scan_limit": 32, "timeout_ms": 1000},
                    "prepared": {"op": "relayql_execute", "handle": registered["handle"],
                                 "parameters": params, "timeout_ms": 1000},
                }
                paired = []
                for mode in (("direct", "prepared") if index % 2 == 0 else ("prepared", "direct")):
                    value, measurement = command(queries[mode], mode=mode, profile=profile, pair=index)
                    paired.append(value)
                    collected[profile][mode].append(measurement)
                assert paired[0] == paired[1]
                assert paired[0]["complete"] and paired[0]["records"][0]["id"] == "m1"
        command({"op": "relayql_invalidate", "handle": registered["handle"]},
                mode="invalidate", profile=profile)
    for profile in collected.values():
        for mode in ("direct", "prepared"):
            measurements = profile[mode]
            durations = sorted(row["roundtrip_ns"] for row in measurements)
            profile[mode] = {"samples": len(measurements), "median_us": statistics.median(durations) / 1000,
                             "p95_us": durations[75] / 1000, "max_us": durations[-1] / 1000,
                             "median_request_bytes": statistics.median(row["request_bytes"] for row in measurements)}
    return collected


if __name__ == "__main__":
    main()
