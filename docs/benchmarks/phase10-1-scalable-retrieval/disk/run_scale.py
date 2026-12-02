"""Run one timed disk-index scale screen with durable per-process exit records."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import platform
import subprocess


def digest(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def fixture(root, manifest):
    metadata = json.loads(manifest.read_text())
    corpus = root / "clustered.f32"
    query = root / "query.f32"
    if digest(corpus) != metadata["corpus_sha256"] or digest(query) != metadata["query_sha256"]:
        raise ValueError(f"fixture digest mismatch for {root}")
    return metadata, corpus, query


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", choices=("native-million", "wider"))
    parser.add_argument("binary", type=Path)
    parser.add_argument("fixtures", type=Path)
    parser.add_argument("manifests", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--expected-binary-sha256")
    args = parser.parse_args()
    exe = args.binary.resolve(strict=True)
    binary_sha = digest(exe)
    if args.expected_binary_sha256 and args.expected_binary_sha256 != binary_sha:
        raise ValueError("benchmark executable digest mismatch")
    args.output.mkdir(parents=True, exist_ok=False)
    run = []
    if args.case == "native-million":
        meta, corpus, query = fixture(args.fixtures, args.manifests / "clustered-fixture.json")
        if (meta["rows"], meta["queries"], meta["dimensions"]) != (1_000_000, 4, 384):
            raise ValueError("the matched million-vector fixture uses 1M rows, four queries and 384 dimensions")
        run.append(("clustered-1m-native", ["native", "1000000", str(corpus), str(query), "4"], meta))
    else:
        for i, dimensions in enumerate((768, 1536, 3072)):
            meta, corpus, query = fixture(
                args.fixtures / str(dimensions), args.manifests / f"clustered-{dimensions}-fixture.json",
            )
            if (meta["rows"], meta["queries"], meta["dimensions"]) != (10_000, 8, dimensions):
                raise ValueError("wide fixtures use 10K rows and eight different holdouts per dimension")
            backends = ("sqlite", "native") if i % 2 == 0 else ("native", "sqlite")
            for backend in backends:
                cmd = [
                    backend, "10000", str(corpus), str(query), "8", str(dimensions),
                    f"synthetic-clustered-{dimensions}",
                ]
                run.append((f"clustered-10k-{dimensions}-{backend}", cmd, meta))
    if platform.system() != "Darwin":
        raise RuntimeError("this process counter capture uses the macOS time command")
    failed = False
    with (args.output / "process-ledger.jsonl").open("x", buffering=1) as ledger:
        for label, settings, meta in run:
            command = ["/usr/bin/time", "-l", str(exe), *settings]
            before = utc_now()
            print(f"{before} {label}", flush=True)
            with (args.output / f"{label}.jsonl").open("x") as out:
                with (args.output / f"{label}.time.log").open("x") as err:
                    result = subprocess.run(command, stdout=out, stderr=err, check=False)
            after = utc_now()
            if digest(exe) != binary_sha:
                raise RuntimeError("benchmark executable changed while the suite was running")
            print(json.dumps({
                "case": label,
                "command": command,
                "started_utc": before,
                "ended_utc": after,
                "process_exit": result.returncode,
                "executable_sha256": binary_sha,
                "fixtures": meta,
                "platform": platform.platform(),
            }), file=ledger)
            failed |= result.returncode != 0
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
