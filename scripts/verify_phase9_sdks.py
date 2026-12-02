"""Run three SDKs against one graph-enabled server and a temporary default SQLite root."""
import argparse
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile
from verify_phase4_sdks import ROOT, line


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--relaydb", type=Path, default=ROOT / "target/debug/relaydb")
    parser.add_argument("--python", default="python3")
    parser.add_argument("--dart", default="dart")
    parser.add_argument("--retrieval-probe", type=Path, help="also verify the Phase 10 clients and this Rust WebSocket example")
    parser.add_argument("--native", action="store_true", help="exercise a new experimental native root")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="relaydb-graph-sdk-") as temp:
        command = [str(args.relaydb.resolve()), "--data-dir", temp]
        if args.native:
            command.append("--native-storage")
        subprocess.run([*command, "init"], check=True, capture_output=True)
        token = json.loads(subprocess.check_output([*command, "tenant-create", "interop"]))["api_key"]
        server = subprocess.Popen([*command,"serve","--listen","127.0.0.1:0"], stdout=subprocess.DEVNULL,
                                  stderr=subprocess.PIPE, text=True)
        try:
            endpoint = "http://" + line(server, "stderr").split()[-1]
            env = {**os.environ, "RELAYDB_ENDPOINT":endpoint, "RELAYDB_API_KEY":token,
                   "PYTHONPATH":str(ROOT / "sdks/python")}
            clients = [[args.python,"sdks/python/tests/graph.py"], ["node","sdks/javascript/test/graph.js"],
                       [args.dart,"run","sdks/dart/test/graph.dart"]]
            if args.retrieval_probe:
                clients.extend([[args.python, "sdks/python/tests/search.py"], ["node", "sdks/javascript/test/search.js"],
                                [str(args.retrieval_probe.resolve())], [args.dart, "run", "sdks/dart/test/search.dart"]])
            for argv in clients:
                subprocess.run(argv, env=env, cwd=ROOT, check=True, timeout=60)
        finally:
            if server.poll() is None:
                server.send_signal(signal.SIGINT)
                server.wait(timeout=15)


if __name__ == "__main__":
    main()
