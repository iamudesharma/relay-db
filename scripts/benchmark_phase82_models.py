#!/usr/bin/env python3
"""Build the embedded graph/vector fixture from a fingerprinted source snapshot."""
import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tempfile


def digest(content):
    return hashlib.sha256(content).hexdigest()


def metadata(source_root):
    files = {path: digest((source_root / path).read_bytes())
             for path in [Path("Cargo.toml"), Path("Cargo.lock"), Path("rust-toolchain.toml"),
                          *sorted(p.relative_to(source_root) for p in (source_root / "crates").rglob("*") if p.is_file())]}
    encoded = "".join(f"{value}  {key.as_posix()}\n" for key, value in files.items())
    return {"build_input_sha256": digest(encoded.encode()),
            "source_files": {key.as_posix(): value for key, value in files.items()}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--repetitions", type=int, default=3)
    args = parser.parse_args()
    if args.repetitions < 1:
        parser.error("repetitions must be positive")
    repo = Path(__file__).resolve().parents[1]
    args.output.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as temp:
        snapshot = Path(temp)
        for name in ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml"):
            shutil.copy2(repo / name, snapshot / name)
        shutil.copytree(repo / "crates", snapshot / "crates")
        info = metadata(snapshot)
        command = ["cargo", "build", "--locked", "--release", "-p", "relay-core",
                   "--features", "native-multimodel", "--example", "phase82_models"]
        subprocess.run(command, cwd=snapshot, check=True, env={**os.environ, "CARGO_TARGET_DIR": str(snapshot / "target")})
        binary = snapshot / "target/release/examples/phase82_models"
        info.update(build_command=command, binary_sha256=digest(binary.read_bytes()),
                    host=platform.platform(), cpu=platform.machine(), logical_cpus=os.cpu_count(),
                    rustc=subprocess.check_output(["rustc", "-vV"], text=True),
                    base_commit=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo, text=True).strip())
        (args.output / "build.json").write_text(json.dumps(info, indent=2) + "\n")
        for repetition in range(1, args.repetitions + 1):
            host = dict(start_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),
                        load_average_before=os.getloadavg())
            path = args.output / f"trial-{repetition}.jsonl"
            with path.open("w") as output:
                proc = subprocess.Popen(binary, stdout=output)
                _, status, usage = os.wait4(proc.pid, 0)
                proc.returncode = os.waitstatus_to_exitcode(status)
            host.update(exit_code=proc.returncode, load_average_after=os.getloadavg(),
                        process_peak_rss_bytes=usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
                        user_cpu_seconds=usage.ru_utime, system_cpu_seconds=usage.ru_stime)
            with path.open("a") as output:
                print(json.dumps({"case": "host", **host}), file=output)
            if proc.returncode:
                raise SystemExit(proc.returncode)


if __name__ == "__main__":
    main()
