"""Compare window-aware admission retries with legacy replies at the same tenant limit."""

import argparse
from collections import Counter
import json
import math
import os
from pathlib import Path
import subprocess
import tempfile
from concurrent.futures import ThreadPoolExecutor

from voice_duplex_integration import cli_json, fingerprint, run_test, serve, stop
from voice_haru_i8 import free_port
from voice_readiness_i8 import summarize


def percentile(values, q):
    ordered = sorted(values)
    return ordered[math.ceil(len(ordered) * q) - 1] if ordered else None


def run(args, binary, engine, rate, tenants, control):
    label = f"{engine}-{rate}s-{tenants}tenant-" + ("legacy" if control else "hint")
    output = args.output / label
    output.mkdir()
    with tempfile.TemporaryDirectory(prefix="relaydb-i9-readiness-") as root:
        cli = [binary, "--data-dir", root]
        if engine == "native":
            cli.extend(["--native-storage", "--global-wal"])
        subprocess.run([*cli, "init", "--shards", "1"], check=True, stdout=subprocess.DEVNULL)
        credentials = [(f"test{index}", cli_json(cli, "tenant-create", f"test{index}"))
                       for index in range(tenants)]
        port = free_port()
        address = f"127.0.0.1:{port}"
        database = serve(cli, port, output / "server.log")
        try:
            def measure(pair):
                tenant, issued = pair
                env = dict(os.environ, VOICE_DUPLEX_RELAYDB_TENANT=tenant,
                           VOICE_DUPLEX_RELAYDB_PARTITION="default", VOICE_DUPLEX_RELAYDB_TOKEN=issued["api_key"],
                           VOICE_DUPLEX_TEST_RELAYDB_ADDR=address, VOICE_DUPLEX_TEST_DATABASE_URL=f"relaydb://{address}",
                           VOICE_DUPLEX_RELAYDB_COMPOUND_SETUP="1", VOICE_DUPLEX_SETUP_TRACE="1",
                           VOICE_DUPLEX_SETUP_RATE=str(rate), VOICE_DUPLEX_RELAYDB_REUSE_CONNECTIONS="1",
                           VOICE_DUPLEX_RELAYDB_POSTCALL="0")
                log = run_test(args.duplex, "paced_relaydb_session_readiness", args.app, env, output,
                               tenant, ignored=True, rate=rate, engine=engine, control=control)
                report = summarize(log)
                samples = [row["ready_us"] for row in report["ingress"] if row["outcome"] == "ready"]
                retry_hints = Counter()
                for line in log.splitlines():
                    if line.startswith("{"):
                        fields = json.loads(line).get("fields", {})
                        if type(fields.get("retry_ms")) is int:
                            retry_hints[fields["retry_ms"]] += 1
                report.update(ready_p95_us=percentile(samples, .95),
                              ready_p99_us=percentile(samples, .99), retry_hints=retry_hints)
                return tenant, report

            with ThreadPoolExecutor(max_workers=tenants) as workers:
                reports = dict(workers.map(measure, credentials))
        finally:
            stop(database)
    (output / "summary.json").write_text(json.dumps({
        "backend": engine, "rate_per_tenant": rate, "control_legacy": control, "tenant_count": tenants,
        "workflows": reports, "relaydb_sha256": fingerprint(binary), "app_sha256": fingerprint(args.duplex),
    }, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("native", "dual", "prior-native", "prior-dual", "app", "duplex", "output"):
        parser.add_argument(f"--{name}", type=lambda path: Path(path).resolve(), required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True)
    for index, (rate, tenants) in enumerate([(2, 1), (4, 1), (8, 1), (8, 2)]):
        engines = ("sqlite", "native") if index % 2 == 0 else ("native", "sqlite")
        for arm, engine in enumerate(engines):
            candidate, control = (args.native, args.prior_native) if engine == "native" else (args.dual, args.prior_dual)
            for baseline in ((True, False) if (arm + index) % 2 == 0 else (False, True)):
                run(args, control if baseline else candidate, engine, rate, tenants, baseline)


if __name__ == "__main__":
    main()
