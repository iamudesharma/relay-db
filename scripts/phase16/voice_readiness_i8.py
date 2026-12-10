"""Matched setup commands and readiness on one disposable tenant per arm."""

import argparse
from collections import Counter, defaultdict
import json
import os
from pathlib import Path
import socket
from statistics import median
import subprocess
import tempfile

from voice_duplex_integration import cli_json, fingerprint, run_test, serve, stop


def summarize(log):
    sessions, sent, retries, stages = [], defaultdict(Counter), Counter(), defaultdict(list)
    for line in log.splitlines():
        if not line.startswith("{"):
            continue
        row = json.loads(line)
        if row.get("workload") == "paced_readiness":
            sessions.append(row)
            continue
        trace = row.get("span", {}).get("trace")
        if not trace:
            continue
        fields = row.get("fields", {})
        stage = fields.get("stage")
        if stage == "store_command_sent":
            sent[trace][fields["operation"]] += 1
        if fields.get("refusal") == "relaydb_tenant_admission":
            retries[trace] += 1
        if stage is not None and "elapsed_us" in fields:
            stages[stage].append(fields["elapsed_us"])
    assert sorted(row["ordinal"] for row in sessions) == list(range(16))
    ready = [row for row in sessions if row["outcome"] == "ready"]
    samples = sorted(row["ready_us"] for row in ready)
    command_counts = [sent[row["trace"]].total() for row in ready]
    assert all(command_counts)
    return {
        "offered": len(sessions),
        "outcomes": dict(Counter(row["outcome"] for row in sessions)),
        "ready_median_us": median(samples) if samples else None,
        "ready_max_us": max(samples, default=None),
        "ready_commands_median": median(command_counts) if command_counts else None,
        "ready_commands_max": max(command_counts, default=None),
        "operation_counts_in_ready": dict(sum((sent[row["trace"]] for row in ready), Counter())),
        "refusal_warnings_by_correlated_trace": dict(retries),
        "stages": {name: {"samples": len(values), "median_us": median(values), "max_us": max(values)}
                   for name, values in sorted(stages.items())},
        "ingress": sessions,
    }


def run(args, engine, rate, reuse, compound):
    name = f"{engine}-{rate}-reuse{reuse}-compound{compound}"
    binary = args.native if engine == "native" else args.dual
    with tempfile.TemporaryDirectory(prefix="relaydb-i8-readiness-") as root:
        cli = [binary, "--data-dir", root]
        if engine == "native":
            cli.extend(["--native-storage", "--global-wal"])
        subprocess.run([*cli, "init", "--shards", "1"], check=True, stdout=subprocess.DEVNULL)
        tenant = cli_json(cli, "tenant-create", "test")
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        address = f"127.0.0.1:{port}"
        env = dict(os.environ, VOICE_DUPLEX_RELAYDB_TENANT="test",
                   VOICE_DUPLEX_RELAYDB_PARTITION="default", VOICE_DUPLEX_RELAYDB_TOKEN=tenant["api_key"],
                   VOICE_DUPLEX_TEST_RELAYDB_ADDR=address, VOICE_DUPLEX_TEST_DATABASE_URL=f"relaydb://{address}",
                   VOICE_DUPLEX_RELAYDB_COMPOUND_SETUP=str(compound), VOICE_DUPLEX_SETUP_TRACE="1",
                   VOICE_DUPLEX_SETUP_RATE=str(rate), VOICE_DUPLEX_RELAYDB_REUSE_CONNECTIONS=str(reuse),
                   VOICE_DUPLEX_RELAYDB_POSTCALL="0")
        server = serve(cli, port, args.output / f"{name}-server.log")
        try:
            log = run_test(args.duplex, "paced_relaydb_session_readiness", args.app, env, args.output,
                           name, ignored=True, rate=rate, reuse=reuse, compound=compound)
        finally:
            stop(server)
    report = summarize(log)
    report.update(backend=engine, rate=rate, reuse=bool(reuse), compound=bool(compound),
                  relaydb_sha256=fingerprint(binary), app_sha256=fingerprint(args.duplex))
    (args.output / f"{name}.json").write_text(json.dumps(report, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("native", "dual", "app", "duplex", "output"):
        parser.add_argument(f"--{name}", type=lambda path: Path(path).resolve(), required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True)
    treatments = [(0, 0), (0, 1), (1, 1), (1, 0)]
    for index, rate in enumerate((2, 8)):
        sequence = ("sqlite", "native") if index == 0 else ("native", "sqlite")
        for arm, engine in enumerate(sequence):
            order = treatments if (index + arm) % 2 == 0 else list(reversed(treatments))
            for reuse, compound in order:
                run(args, engine, rate, reuse, compound)


if __name__ == "__main__":
    main()
