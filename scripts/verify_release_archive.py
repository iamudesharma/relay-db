#!/usr/bin/env python3
"""Verify release archive checksums, manifest contents and executable targets."""

import argparse
import json
import re
import stat
import struct
from hashlib import file_digest, sha256
from pathlib import Path, PurePosixPath
from zipfile import ZipFile

MANIFEST = "relaydb-release.json"
RELEASE_TARGETS = (
    "x86_64-unknown-linux-gnu",
    "aarch64-apple-darwin",
    "x86_64-pc-windows-msvc",
)
RUNNER_PLATFORM = {
    "x86_64-unknown-linux-gnu": ("Linux", "x86_64"),
    "aarch64-apple-darwin": ("Darwin", "arm64"),
    "x86_64-pc-windows-msvc": ("Windows", "x86_64"),
}
MINIMUM_FILES = {
    "LICENSE",
    "README.md",
    "AGENTS.md",
    "docs/AGENT_SKILLS.md",
    "docs/DISTRIBUTION.md",
    "docs/MCP.md",
}
SKILL_NAMES = {
    "relaydb",
    "relaydb-admin",
    "relaydb-graph",
    "relaydb-graphrag",
    "relaydb-memory",
    "relaydb-migration",
    "relaydb-performance",
    "relaydb-query",
    "relaydb-setup",
    "relaydb-vector",
    "relaydb-voice",
}
SKILL_FILES = {
    f"crates/relay-agent-install/skills/{name}/SKILL.md" for name in SKILL_NAMES
}
MAX_EXECUTABLE = 128 * 1024 * 1024
WINDOWS_DEVICE = re.compile(r"(?:aux|con|nul|prn|com[1-9¹²³]|lpt[1-9¹²³])", re.I)


def portable_component(part):
    return (
        not part.endswith((".", " "))
        and not any(ord(char) < 32 or char in '<>:"\\|?*' for char in part)
        and WINDOWS_DEVICE.fullmatch(part.split(".", 1)[0].rstrip(" ")) is None
    )


def executable_name(target):
    if target not in RELEASE_TARGETS:
        raise ValueError(f"unsupported release target: {target}")
    return "relaydb.exe" if target.endswith("windows-msvc") else "relaydb"


def executable_matches(target, binary):
    if len(binary) < 64:
        return False
    if target == "aarch64-apple-darwin":
        signature, cpu_type = struct.unpack_from("<II", binary)
        return signature == 0xFEEDFACF and cpu_type == 0x0100000C
    if target == "x86_64-unknown-linux-gnu":
        machine = struct.unpack_from("<H", binary, 18)[0]
        return binary[:6] == b"\x7fELF\x02\x01" and machine == 0x003E
    if target == "x86_64-pc-windows-msvc":
        header = struct.unpack_from("<I", binary, 0x3C)[0]
        if binary[:2] != b"MZ" or not 0x40 <= header <= len(binary) - 26:
            return False
        signature, machine = struct.unpack_from("<IH", binary, header)
        optional_magic = struct.unpack_from("<H", binary, header + 24)[0]
        return (
            signature == 0x00004550 and machine == 0x8664 and optional_magic == 0x020B
        )
    return False


def release_name(version, target):
    if re.fullmatch(r"[0-9][0-9a-z.+-]{0,63}", version) is None:
        raise ValueError("invalid release version")
    executable_name(target)
    return f"relaydb-{version}-{target}.zip"


def archive_manifest(version, target, binary):
    if not executable_matches(target, binary):
        raise ValueError(
            f"the binary file does not match the executable format for {target}"
        )
    return {
        "schema_version": 1,
        "release_version": version,
        "target": target,
        "executable": executable_name(target),
        "executable_sha256": sha256(binary).hexdigest(),
    }


def read_smoke_report(directory, name):
    path = directory / name
    try:
        data = path.read_bytes()
        report = json.loads(data)
    except (OSError, UnicodeError, ValueError) as exc:
        raise ValueError(f"missing or invalid smoke report {path}") from exc
    if not isinstance(report, dict):
        raise ValueError(f"invalid smoke report {path}")
    return report, sha256(data).hexdigest()


def verify_smoke_reports(archive, manifest):
    binary_digest = manifest["executable_sha256"]
    stdio, stdio_digest = read_smoke_report(archive.parent, "mcp-stdio-smoke.json")
    mcp = stdio.get("mcp")
    if (
        stdio.get("binary_sha256") != binary_digest
        or stdio.get("skills") != sorted(SKILL_NAMES)
        or stdio.get("idempotent_install") is not True
        or stdio.get("ownership_preserving_uninstall") is not True
        or not isinstance(mcp, dict)
        or mcp.get("protocol") != "2025-11-25"
        or mcp.get("tools") != ["relaydb_v1_health", "relaydb_v1_info"]
        or mcp.get("authenticated_sqlite_read") is not True
        or mcp.get("prohibited_write") != "FORBIDDEN"
    ):
        raise ValueError(f"stdio smoke report does not verify {archive.name}")

    https, https_digest = read_smoke_report(archive.parent, "mcp-https-smoke.json")
    run = https.get("run")
    reference = https.get("reference")
    system, machine = RUNNER_PLATFORM[manifest["target"]]
    machine_aliases = {"amd64": "x86_64", "aarch64": "arm64"}
    reported_machine = (
        str(run.get("machine", "")).lower() if isinstance(run, dict) else ""
    )
    if (
        not isinstance(run, dict)
        or run.get("binary_sha256") != binary_digest
        or run.get("system") != system
        or machine_aliases.get(reported_machine, reported_machine) != machine
        or run.get("scope") != "operations:read"
        or not isinstance(reference, dict)
        or reference.get("status") != "pass"
        or reference.get("protocol") != mcp["protocol"]
        or reference.get("authorized_tool_count") != 2
        or reference.get("one_use_code") is not True
        or reference.get("incorrect_pkce_verifier_rejected") is not True
        or reference.get("active_tls_validation") is not True
    ):
        raise ValueError(f"HTTPS smoke report does not verify {archive.name}")
    return {"stdio_sha256": stdio_digest, "https_sha256": https_digest}


def verify_archive(archive, expected_target=None, *, require_smoke_reports=False):
    with archive.open("rb") as payload:
        digest = file_digest(payload, "sha256").hexdigest()
    sidecar = archive.with_suffix(".zip.sha256")
    if sidecar.read_text(encoding="ascii") != f"{digest}  {archive.name}\n":
        raise ValueError(f"invalid SHA-256 sidecar for {archive.name}")
    with ZipFile(archive) as package:
        names = set()
        folded = set()
        parents = set()
        for member in package.infolist():
            path = PurePosixPath(member.filename)
            if (
                member.orig_filename != member.filename
                or not path.parts
                or path.is_absolute()
                or ".." in path.parts
                or path.as_posix() != member.filename
                or not all(portable_component(part) for part in path.parts)
                or member.filename.casefold() in folded
                or not stat.S_ISREG(member.external_attr >> 16)
            ):
                raise ValueError("archive contains an unsafe or duplicate file entry")
            names.add(member.filename)
            folded.add(member.filename.casefold())
            parents.update(parent.as_posix().casefold() for parent in path.parents)
        if parents & folded:
            raise ValueError("archive contains an unsafe or duplicate file entry")
        if not ({MANIFEST} | MINIMUM_FILES | SKILL_FILES) <= names:
            raise ValueError(
                "archive is missing the manifest, documentation or bundled skills"
            )
        if package.getinfo(MANIFEST).file_size > 4096:
            raise ValueError("release manifest exceeds the size limit")
        manifest = json.loads(package.read(MANIFEST))
        if (
            not isinstance(manifest, dict)
            or not isinstance(manifest.get("target"), str)
            or not isinstance(manifest.get("release_version"), str)
        ):
            raise TypeError("release manifest requires a target and version string")
        target = manifest["target"]
        version = manifest["release_version"]
        if archive.name != release_name(version, target) or (
            expected_target is not None and target != expected_target
        ):
            raise ValueError("archive name, manifest or expected target mismatch")
        executable = executable_name(target)
        if (
            executable not in names
            or package.getinfo(executable).file_size > MAX_EXECUTABLE
        ):
            raise ValueError("release executable missing or exceeds the size limit")
        binary = package.read(executable)
        if manifest != archive_manifest(version, target, binary):
            raise ValueError("release manifest differs from the packaged executable")
        if package.testzip() is not None:
            raise ValueError("release archive failed CRC validation")
    record = {**manifest, "archive": archive.name, "archive_sha256": digest}
    if require_smoke_reports:
        record["smoke_reports"] = verify_smoke_reports(archive, manifest)
    return record


def verify_release_set(directory, *, require_smoke_reports=False):
    records = [
        verify_archive(item, require_smoke_reports=require_smoke_reports)
        for item in sorted(directory.rglob("relaydb-*.zip"))
    ]
    if sorted(item["target"] for item in records) != sorted(RELEASE_TARGETS):
        raise ValueError(
            "the staging set must contain exactly one archive per supported target"
        )
    if len({item["release_version"] for item in records}) != 1:
        raise ValueError("the staged archives have different release versions")
    return records


def write_subject_checksums(path, records):
    path.write_text(
        "".join(f"{item['archive_sha256']}  {item['archive']}\n" for item in records),
        encoding="ascii",
        newline="\n",
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "path", type=Path, help="release ZIP or directory containing a staged matrix"
    )
    parser.add_argument(
        "--target", choices=RELEASE_TARGETS, help="expected platform for one ZIP"
    )
    parser.add_argument(
        "--checksums-output", type=Path, help="write validated matrix subjects for signing"
    )
    parser.add_argument(
        "--require-smoke-reports",
        action="store_true",
        help="verify the MCP smoke reports next to each archive",
    )
    args = parser.parse_args()
    if args.path.is_dir():
        if args.target:
            parser.error("--target accepts only one ZIP")
        records = verify_release_set(
            args.path, require_smoke_reports=args.require_smoke_reports
        )
        if args.checksums_output is not None:
            write_subject_checksums(args.checksums_output, records)
    else:
        if args.checksums_output is not None:
            parser.error("--checksums-output requires a staged matrix directory")
        records = [
            verify_archive(
                args.path, args.target, require_smoke_reports=args.require_smoke_reports
            )
        ]
    print(json.dumps(records, indent=2))


if __name__ == "__main__":
    main()
