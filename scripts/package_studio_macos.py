#!/usr/bin/env python3
"""Build and ad-hoc sign a local RelayDB Studio macOS application bundle."""

import argparse
import os
from pathlib import Path
import platform
import plistlib
import shutil
import subprocess
import tempfile
import tomllib

REPO = Path(__file__).resolve().parents[1]
APP = "RelayDB Studio.app"
BINARY = "relaydb-studio"
MIN_OS = "14.0"


def package(output: Path) -> Path:
    if platform.system() != "Darwin":
        raise SystemExit("Studio app bundles are built on macOS.")
    bundle = output / APP
    if bundle.exists():
        raise SystemExit(f"Bundle already exists at {bundle}")
    output.mkdir(parents=True, exist_ok=True)
    version = tomllib.loads((REPO / "Cargo.toml").read_text())["workspace"]["package"]["version"]
    env = {**os.environ, "MACOSX_DEPLOYMENT_TARGET": MIN_OS}
    with tempfile.TemporaryDirectory(prefix=".relaydb-studio-", dir=output) as directory:
        staged = Path(directory) / APP
        target = Path(directory) / "target"
        subprocess.run(
            [
                "cargo", "build", "--locked", "--release", "-p", "relay-studio",
                "--target-dir", target,
            ],
            cwd=REPO,
            env=env,
            check=True,
        )
        contents = staged / "Contents"
        executable = contents / "MacOS" / BINARY
        executable.parent.mkdir(parents=True)
        shutil.copy2(target / "release" / BINARY, executable)
        with (contents / "Info.plist").open("wb") as info:
            plistlib.dump(
                {
                    "CFBundleDisplayName": "RelayDB Studio",
                    "CFBundleExecutable": BINARY,
                    "CFBundleIdentifier": "io.github.iamudesharma.relaydb.studio",
                    "CFBundleInfoDictionaryVersion": "6.0",
                    "CFBundleName": "RelayDB Studio",
                    "CFBundlePackageType": "APPL",
                    "CFBundleShortVersionString": version,
                    "CFBundleVersion": version,
                    "LSApplicationCategoryType": "public.app-category.developer-tools",
                    "LSMinimumSystemVersion": MIN_OS,
                    "NSHighResolutionCapable": True,
                },
                info,
            )
        subprocess.run(["/usr/bin/codesign", "--force", "--sign", "-", staged], check=True)
        subprocess.run(["/usr/bin/codesign", "--verify", "--strict", staged], check=True)
        staged.rename(bundle)
    return bundle


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=REPO / "dist" / "studio-macos")
    args = parser.parse_args()
    print(package(args.output_dir.resolve()))
