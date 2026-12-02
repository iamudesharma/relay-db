"""Run Phase 9 workspace and standalone regression checks, preserving each outcome."""
import argparse
import datetime as dt
import json
import os
from pathlib import Path
import re
import subprocess

LAB = ["--manifest-path", "experiments/native-storage/Cargo.toml"]
BUILD = ["--locked", "--offline", "--jobs", "1"]
SERIAL = ["--", "--test-threads=1"]
STRICT = ["--", "-D", "warnings"]


def checks():
    yield "format", ["cargo", "fmt", "--all", "--", "--check"]
    yield "research-format", ["cargo", "fmt", *LAB, "--all", "--", "--check"]
    for name, features in (("default", []), ("all-features", ["--all-features"])):
        yield f"clippy-{name}", ["cargo", "clippy", *BUILD, "--workspace", "--all-targets", *features, *STRICT]
        yield f"tests-{name}", ["cargo", "test", *BUILD, "--workspace", *features, *SERIAL]
    for name, target in (("native-storage", "native_storage"), ("native-shared-wal", "native_shared_wal"),
                         ("native-multimodel", "phase9_query")):
        yield f"tests-{name}", ["cargo", "test", *BUILD, "-p", "relay-core", "--features", name, "--test", target, *SERIAL]
    yield "research-clippy", ["cargo", "clippy", *LAB, *BUILD, "--all-targets", "--all-features", *STRICT]
    yield "research-tests", ["cargo", "test", *LAB, *BUILD, "--all-targets", "--all-features", *SERIAL]
    yield "release", ["cargo", "build", "--release", *BUILD, "--workspace"]
    yield "graph-release", ["cargo", "build", "--release", *BUILD, "-p", "relay-cli", "--features", "graph,native-shared-wal"]
    yield "research-release", ["cargo", "build", *LAB, *BUILD, "--all-features", "--release", "--examples"]


def utc():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="new directory for logs and summary")
    parser.add_argument("--only", nargs="+", choices=dict(checks()).keys())
    args = parser.parse_args()
    args.directory.mkdir(parents=True, exist_ok=False)
    any_failed = False
    with (args.directory / "summary.jsonl").open("x", buffering=1) as out:
        for name, command in checks():
            if args.only and name not in args.only:
                continue
            started = utc()
            print(started, name, flush=True)
            path = args.directory / (name + ".log")
            with path.open("xb") as log:
                status = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT).returncode
            counts = re.findall(r"test result: (?:ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored", path.read_text(errors="replace"))
            row = {"name": name, "command": command, "cwd": str(Path.cwd()), "started": started,
                   "ended": utc(), "status": status, "target_dir": os.environ.get("CARGO_TARGET_DIR")}
            if counts:
                row.update({key: sum(map(int, values)) for key, values in
                            zip(("passed","failed","ignored"), zip(*counts), strict=True)})
            print(json.dumps(row), file=out)
            any_failed |= status != 0
    return int(any_failed)


if __name__ == "__main__":
    raise SystemExit(main())
