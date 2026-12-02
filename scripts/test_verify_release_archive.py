"""Small fixtures for the portable release archive validator."""

import hashlib
import json
import stat
import struct
import tempfile
import unittest
from pathlib import Path
from zipfile import ZipFile, ZipInfo

from verify_release_archive import (
    MANIFEST,
    MINIMUM_FILES,
    RELEASE_TARGETS,
    SKILL_FILES,
    SKILL_NAMES,
    archive_manifest,
    executable_matches,
    executable_name,
    release_name,
    verify_archive,
    verify_release_set,
    write_subject_checksums,
)


def executable_fixture(target):
    data = bytearray(128)
    if target == "aarch64-apple-darwin":
        struct.pack_into("<II", data, 0, 0xFEEDFACF, 0x0100000C)
    elif target == "x86_64-unknown-linux-gnu":
        data[:6] = b"\x7fELF\x02\x01"
        struct.pack_into("<H", data, 18, 0x003E)
    else:
        data[:2] = b"MZ"
        struct.pack_into("<I", data, 0x3C, 64)
        struct.pack_into("<IH", data, 64, 0x4550, 0x8664)
        struct.pack_into("<H", data, 88, 0x020B)
    return bytes(data)


def archive_fixture(directory, target, extras=None, alter=None, *, version="0.1.0"):
    binary = executable_fixture(target)
    manifest = archive_manifest(version, target, binary)
    if alter:
        manifest.update(alter)
    path = directory / release_name(version, target)
    entries = {name: b"fixture\n" for name in MINIMUM_FILES | SKILL_FILES}
    entries[executable_name(target)] = binary
    entries[MANIFEST] = json.dumps(manifest).encode()
    entries.update(extras or {})
    with ZipFile(path, "w") as archive:
        for name, content in entries.items():
            item = ZipInfo(name)
            item.external_attr = (stat.S_IFREG | 0o644) << 16
            archive.writestr(item, content)
    fingerprint = hashlib.sha256(path.read_bytes()).hexdigest()
    path.with_suffix(".zip.sha256").write_text(
        f"{fingerprint}  {path.name}\n", encoding="ascii", newline="\n"
    )
    return path


class ArchiveVerification(unittest.TestCase):
    def test_enforces_exact_platform_headers(self):
        for target in RELEASE_TARGETS:
            with self.subTest(target=target):
                header = executable_fixture(target)
                self.assertTrue(executable_matches(target, header))
                for other in RELEASE_TARGETS:
                    if target != other:
                        self.assertFalse(executable_matches(other, header))
                self.assertFalse(executable_matches(target, header[:48]))

    def test_each_supported_archive(self):
        with tempfile.TemporaryDirectory() as root:
            for target in RELEASE_TARGETS:
                with self.subTest(target=target):
                    archive = archive_fixture(Path(root), target)
                    record = verify_archive(archive, target)
                    self.assertEqual(record["target"], target)
                    self.assertEqual(record["executable"], executable_name(target))

    def test_requires_smoke_reports_for_the_packaged_binary_and_runner(self):
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root)
            target = "x86_64-pc-windows-msvc"
            archive = archive_fixture(directory, target)
            binary_digest = verify_archive(archive)["executable_sha256"]
            stdio_path = directory / "mcp-stdio-smoke.json"
            https_path = directory / "mcp-https-smoke.json"
            stdio = {
                "binary_sha256": binary_digest,
                "skills": sorted(SKILL_NAMES),
                "idempotent_install": True,
                "ownership_preserving_uninstall": True,
                "mcp": {
                    "protocol": "2025-11-25",
                    "tools": ["relaydb_v1_health", "relaydb_v1_info"],
                    "authenticated_sqlite_read": True,
                    "prohibited_write": "FORBIDDEN",
                },
            }
            https = {
                "run": {
                    "binary_sha256": binary_digest,
                    "system": "Windows",
                    "machine": "AMD64",
                    "scope": "operations:read",
                },
                "reference": {
                    "status": "pass",
                    "protocol": "2025-11-25",
                    "authorized_tool_count": 2,
                    "one_use_code": True,
                    "incorrect_pkce_verifier_rejected": True,
                    "active_tls_validation": True,
                },
            }
            with self.assertRaisesRegex(ValueError, "missing or invalid smoke report"):
                verify_archive(archive, require_smoke_reports=True)
            stdio_path.write_text(json.dumps(stdio), encoding="utf-8")
            https_path.write_text(json.dumps(https), encoding="utf-8")
            record = verify_archive(archive, require_smoke_reports=True)
            self.assertEqual(record["smoke_reports"], {
                "stdio_sha256": hashlib.sha256(stdio_path.read_bytes()).hexdigest(),
                "https_sha256": hashlib.sha256(https_path.read_bytes()).hexdigest(),
            })

            for info, key, replacement in (
                (https["run"], "system", "Darwin"),
                (https["run"], "machine", "arm64"),
                (https["run"], "binary_sha256", "0" * 64),
                (https["reference"], "active_tls_validation", False),
            ):
                with self.subTest(key=key):
                    saved = info[key]
                    info[key] = replacement
                    https_path.write_text(json.dumps(https), encoding="utf-8")
                    with self.assertRaisesRegex(ValueError, "HTTPS smoke report does not verify"):
                        verify_archive(archive, require_smoke_reports=True)
                    info[key] = saved

            stdio["binary_sha256"] = "0" * 64
            stdio_path.write_text(json.dumps(stdio), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "stdio smoke report does not verify"):
                verify_archive(archive, require_smoke_reports=True)

    def test_rejects_unsafe_or_case_colliding_archive_entries(self):
        for name in (
            ".",
            "../escape",
            "README.MD",
            "drive:/escape",
            "README.md.",
            "docs /override.md",
            "docs/CON.md",
            "docs/com¹.txt",
            "docs/unsafe|name",
            "docs/MCP.md/child",
        ):
            with self.subTest(name=name), tempfile.TemporaryDirectory() as root:
                archive = archive_fixture(
                    Path(root), RELEASE_TARGETS[0], extras={name: b"unsafe"}
                )
                with self.assertRaisesRegex(ValueError, "unsafe or duplicate"):
                    verify_archive(archive)

    def test_exports_only_validated_matrix_subjects(self):
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root)
            archives = [archive_fixture(directory, target) for target in RELEASE_TARGETS]
            subjects = directory / "SHA256SUMS"
            write_subject_checksums(subjects, verify_release_set(directory))
            self.assertEqual(
                subjects.read_bytes(),
                b"".join(
                    archive.with_suffix(".zip.sha256").read_bytes()
                    for archive in sorted(archives)
                ),
            )
            with self.assertRaisesRegex(ValueError, "missing or invalid smoke report"):
                verify_release_set(directory, require_smoke_reports=True)
            archive_fixture(directory, RELEASE_TARGETS[0], version="0.2.0")
            with self.assertRaisesRegex(ValueError, "exactly one archive"):
                verify_release_set(directory)
            archives[0].unlink()
            with self.assertRaisesRegex(ValueError, "different release versions"):
                verify_release_set(directory)
            archives[1].unlink()
            with self.assertRaisesRegex(ValueError, "exactly one archive"):
                verify_release_set(directory)

    def test_fails_if_manifest_differs_from_binary(self):
        with tempfile.TemporaryDirectory() as root:
            archive = archive_fixture(
                Path(root),
                RELEASE_TARGETS[0],
                alter={"executable_sha256": "f" * 64},
            )
            with self.assertRaisesRegex(ValueError, "manifest differs"):
                verify_archive(archive)

    def test_rejects_changed_archive_before_reading_its_entries(self):
        with tempfile.TemporaryDirectory() as root:
            archive = archive_fixture(Path(root), RELEASE_TARGETS[0])
            with archive.open("ab") as file:
                file.write(b"tampered")
            with self.assertRaisesRegex(ValueError, "invalid SHA-256 sidecar"):
                verify_archive(archive)


if __name__ == "__main__":
    unittest.main()
