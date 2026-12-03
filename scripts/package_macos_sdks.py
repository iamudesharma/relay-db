#!/usr/bin/env python3
"""Stage local SDK packages for macOS arm64 without publishing them."""

import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import tarfile
import tempfile
import tomllib

ROOT = Path(__file__).resolve().parents[1]
TARGET = "aarch64-apple-darwin"
RUST_SDK_CRATES = (
    "relay-client", "relay-client-native", "relay-core", "relay-protocol", "relay-storage-native",
)


def run(*command, cwd=ROOT, env=None, **kwargs):
    return subprocess.run(command, cwd=cwd, env=env, check=True, text=True, **kwargs)


def sdk_archive(source, archive):
    with archive.open("wb") as raw, gzip.GzipFile(fileobj=raw, filename="", mode="wb", mtime=0) as zipped:
        with tarfile.open(fileobj=zipped, mode="w") as tar:
            for file in sorted(path for path in source.rglob("*") if path.is_file()):
                label = Path(source.name) / file.relative_to(source)
                info = tar.gettarinfo(str(file), label.as_posix())
                info.mtime = 0
                info.uid = info.gid = 0
                info.uname = info.gname = ""
                info.mode = 0o644
                with file.open("rb") as data:
                    tar.addfile(info, data)


def derive_rust_workspace(workspace, env):
    for crate in RUST_SDK_CRATES:
        shutil.copytree(ROOT / "crates" / crate, workspace / "crates" / crate)
    manifest = (ROOT / "Cargo.toml").read_text(encoding="utf-8")
    members = ", ".join(json.dumps("crates/" + crate) for crate in RUST_SDK_CRATES)
    manifest = re.sub(r"(?m)^members = \[[^\]]*\]", f"members = [{members}]", manifest, count=1)
    (workspace / "Cargo.toml").write_text(manifest, encoding="utf-8")
    for name in ("Cargo.lock", "LICENSE", "rust-toolchain.toml"):
        shutil.copy2(ROOT / name, workspace)
    # Subset the repository lockfile without refreshing any retained requirements.
    run("cargo", "metadata", "--format-version", "1", "--offline", cwd=workspace, env=env,
        stdout=subprocess.DEVNULL)


def verify_macos_library(library):
    architectures = run("lipo", "-archs", library, capture_output=True).stdout.strip()
    if architectures != "arm64":
        raise RuntimeError(f"Expected an arm64 library, got {architectures}")
    build = run("xcrun", "vtool", "-show-build", library, capture_output=True).stdout
    if not re.search(r"(?m)^\s*platform MACOS\s*$", build) or not re.search(
        r"(?m)^\s*minos 11\.0(?:\.0)?\s*$", build,
    ):
        raise RuntimeError("Expected a macOS 11.0 deployment target")
    run("codesign", "--verify", "--strict", library)


def package(output, library=None):
    if platform.system() != "Darwin" or platform.machine() != "arm64":
        raise RuntimeError("The local SDK staging target is macOS arm64")
    if output.exists() and any(output.iterdir()):
        raise ValueError(f"Choose an empty package output directory: {output}")
    output.parent.mkdir(parents=True, exist_ok=True)
    manifest = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))
    version = manifest["workspace"]["package"]["version"]
    env = {**os.environ, "MACOSX_DEPLOYMENT_TARGET": "11.0", "SOURCE_DATE_EPOCH": "315532800"}
    with tempfile.TemporaryDirectory(prefix="relaydb-sdk-", dir=output.parent) as temporary:
        stage = Path(temporary)
        artifacts = stage / "artifacts"
        artifacts.mkdir()
        if library is None:
            run("cargo", "build", "--offline", "--locked", "--release", "--target", TARGET,
                "-p", "relay-client-native", env=env)
            metadata = json.loads(run("cargo", "metadata", "--format-version", "1", "--no-deps",
                                      "--offline", "--locked", env=env, capture_output=True).stdout)
            library = Path(metadata["target_directory"]) / TARGET / "release" / "librelaydb_native.dylib"
        bundled = stage / "librelaydb_native.dylib"
        shutil.copy2(library, bundled)
        verify_macos_library(bundled)
        run("install_name_tool", "-id", "@rpath/librelaydb_native.dylib", bundled)
        run("codesign", "--force", "--sign", "-", "--timestamp=none", bundled)
        run("codesign", "--verify", "--strict", bundled)

        constraints = stage / "python-build-constraints.txt"
        constraints.write_text("hatchling==1.33.0\n", encoding="utf-8")
        for wheel_env in (
            {key: value for key, value in env.items() if key != "RELAYDB_PYTHON_NATIVE_LIBRARY"},
            {**env, "RELAYDB_PYTHON_NATIVE_LIBRARY": str(bundled)},
        ):
            run("uv", "build", "--offline", "--wheel", "--build-constraints", constraints,
                "--out-dir", artifacts, ROOT / "sdks/python", env=wheel_env)
        (artifacts / ".gitignore").unlink(missing_ok=True)

        npm_env = {**env, "NPM_CONFIG_CACHE": str(stage / "npm-cache")}
        run("npm", "pack", "--offline", "--ignore-scripts", "--pack-destination", artifacts,
            cwd=ROOT / "sdks/javascript", env=npm_env)

        for directory, name, paths in (
            ("dart", "relaydb_client", ("lib", "pubspec.yaml")),
            ("dart_native", "relaydb_native", ("hook", "lib", "pubspec.yaml")),
        ):
            source = stage / name
            source.mkdir()
            for path in paths:
                original = ROOT / "sdks" / directory / path
                if original.is_dir():
                    shutil.copytree(original, source / path)
                else:
                    shutil.copy2(original, source / path)
            shutil.copy2(ROOT / "LICENSE", source)
            suffix = ""
            if directory == "dart_native":
                (source / "native").mkdir()
                shutil.copy2(bundled, source / "native")
                suffix = "-macos-arm64"
            sdk_archive(source, artifacts / f"{name}-{version}{suffix}.tar.gz")

        rust = stage / "relaydb_rust"
        derive_rust_workspace(rust, env)
        sdk_archive(rust, artifacts / f"relaydb_rust-{version}.tar.gz")

        checksums = []
        for path in sorted(artifacts.iterdir()):
            with path.open("rb") as file:
                checksums.append(f"{hashlib.file_digest(file, 'sha256').hexdigest()}  {path.name}")
        (artifacts / "SHA256SUMS").write_text("\n".join(checksums) + "\n", encoding="utf-8")
        artifacts.rename(output)
    print(f"SDK packages staged in {output}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=ROOT / "dist/macos-sdks")
    parser.add_argument("--native-library", type=Path, help="stage an existing macOS arm64 bridge build")
    args = parser.parse_args()
    package(args.output.resolve(), args.native_library.resolve() if args.native_library else None)
