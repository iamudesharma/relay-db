"""Verify isolated RelayDB Native and default SQLite release builds on the build host."""

import argparse
import asyncio
import json
import os
from pathlib import Path
import platform
import re
import subprocess
import sys
from tempfile import TemporaryDirectory
import traceback
from zipfile import ZipFile


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts" / "phase15_1"))
from probe_native_runtime import check_document, check_document_queries, database, mixed, sha, Tenant
from relaydb import ProtocolError
from verify_lost_ack import verify as verify_lost_ack
from verify_release_archive import verify_archive


NATIVE_FEATURES = "graph,native-shared-wal,studio"
SQLITE = re.compile(r"sqlite|sqlcipher", re.I)
SQLITE_LINK_SYMBOL = re.compile(r"(?:\b_?sqlite3?_|(?:rusqlite|libsqlite3_sys|sqlcipher))", re.I)
SQLITE_SIGNATURES = {
    b"SQLite format 3\0": "database",
    bytes.fromhex("377f0682"): "WAL",
    bytes.fromhex("377f0683"): "WAL",
    bytes.fromhex("d9d505f920a163d7"): "rollback-journal",
}
SQLITE_SUFFIXES = (".db-journal", ".db-shm", ".db-wal", ".sqlite-journal", ".sqlite-shm", ".sqlite-wal",
                   ".sqlite3-journal", ".sqlite3-shm", ".sqlite3-wal")
SQLITE_DATABASE_NAMES = {"catalog.db", "data.db"}


def require(condition, message):
    if not condition:
        raise AssertionError(message)


class Evidence:
    def __init__(self, directory):
        self.directory = directory
        self.directory.mkdir(parents=True)

    def write(self, name, value):
        (self.directory / f"{name}.json").write_text(json.dumps(value, sort_keys=True, indent=2) + "\n")

    def command(self, name, *args, rejection=None):
        result = subprocess.run(args, cwd=ROOT, text=True, capture_output=True, timeout=60)
        (self.directory / f"{name}.stdout.txt").write_text(result.stdout)
        (self.directory / f"{name}.stderr.txt").write_text(result.stderr)
        self.write(f"{name}.command", {"argv": [str(arg) for arg in args], "exit_code": result.returncode})
        if rejection is None:
            require(result.returncode == 0, f"{name} exited {result.returncode}")
        else:
            require(result.returncode != 0 and rejection in result.stderr, f"{name} missed its unsupported error")
        return result.stdout


def checkout_fingerprint(evidence, source_archive):
    evidence.command("revision", "git", "rev-parse", "HEAD")
    evidence.command("worktree", "git", "status", "--short")
    evidence.command("compiler", "rustc", "-vV")
    evidence.command("cargo-version", "cargo", "--version")
    paths = [ROOT / "Cargo.lock", Path(__file__)]
    if source_archive:
        paths.append(source_archive)
    return {str(path): sha(path) for path in paths}


def linked_libraries(evidence, profile, binary):
    if sys.platform == "darwin":
        return evidence.command(f"{profile}-libraries", "otool", "-L", binary).splitlines()[1:]
    if sys.platform.startswith("linux"):
        entries = evidence.command(f"{profile}-libraries", "readelf", "-d", binary)
        return [line for line in entries.splitlines() if "(NEEDED)" in line]
    raise RuntimeError("Link inspection currently supports macOS and Linux build hosts")


def inspect_build(evidence, profile, target, features, use_defaults):
    native = profile == "native"
    release = target / "release"
    binary = release / "relaydb"
    digest = sha(binary)

    # Connect the observed executable to Cargo's release feature fingerprint. A
    # copied or replaced executable must match the artifact inside release/deps.
    fingerprints = []
    for path in sorted((release / ".fingerprint").glob("relay-cli-*/bin-relaydb.json")):
        dependency_binary = release / "deps" / path.parent.name.replace("relay-cli-", "relaydb-", 1)
        if dependency_binary.is_file() and (binary.samefile(dependency_binary) or sha(dependency_binary) == digest):
            fingerprints.append((path, json.loads(json.loads(path.read_text())["features"])))
    require(len(fingerprints) == 1, f"{profile} needs one matching Cargo release fingerprint")
    fingerprint, effective_features = fingerprints[0]
    requested_features = set(features.split(",")) if features else set()
    require(requested_features <= set(effective_features), f"{profile} fingerprint misses requested features")
    require(("default" in effective_features) == use_defaults, f"{profile} default-feature fingerprint mismatch")

    args = ["cargo", "tree", "--locked", "--offline", "--package", "relay-cli", "--edges", "normal,build",
            "--prefix", "none", "--format", "{p}"]
    if not use_defaults:
        args.append("--no-default-features")
    explicit = sorted(set(effective_features) - {"default"})
    if explicit:
        args.extend(("--features", ",".join(explicit)))
    tree = evidence.command(f"{profile}-dependencies", *args)
    graph_hits = sorted({line for line in tree.splitlines() if line and SQLITE.search(line.split()[0])})
    library_hits = [line.strip() for line in linked_libraries(evidence, profile, binary) if SQLITE.search(line)]
    symbols = evidence.command(f"{profile}-symbols", "nm", "-a", binary)
    require(re.search(r"(?m)^\s*[0-9a-fA-F]+\s+[A-Za-z]\s+\S+", symbols), f"{profile} needs an unstripped binary")
    symbol_hits = [line for line in symbols.splitlines() if SQLITE_LINK_SYMBOL.search(line)]
    paths = [entry for name in ("build", ".fingerprint", "deps") for entry in (release / name).iterdir()]
    artifact_hits = sorted(str(path.relative_to(target)) for path in paths if SQLITE.search(path.name))
    evidence.write(f"{profile}-link-audit", {
        "binary_sha256": digest, "target_directory": str(target), "features": effective_features,
        "requested_features": sorted(requested_features),
        "cargo_fingerprint": str(fingerprint.relative_to(target)), "dependency_matches": graph_hits,
        "dynamic_library_matches": library_hits, "symbol_matches": symbol_hits, "release_artifact_matches": artifact_hits,
    })
    if native:
        require(not (graph_hits or library_hits or symbol_hits or artifact_hits),
                "native release has SQLite link, symbol or build artifacts")
    else:
        require(graph_hits and symbol_hits and artifact_hits,
                "SQLite control failed to demonstrate dependency, symbol and artifact detection")
        require(any("sqlite3_open" in line for line in symbol_hits), "SQLite control misses a SQLite C entry point")
    return binary, digest


def inventory(root):
    files = []
    for path in sorted(path for path in root.rglob("*") if path.is_file()):
        with path.open("rb") as handle:
            header = handle.read(16)
        sqlite_format = next((kind for magic, kind in SQLITE_SIGNATURES.items() if header.startswith(magic)), None)
        files.append({"path": path.relative_to(root).as_posix(), "bytes": path.stat().st_size,
                      "sqlite_format": sqlite_format, "sqlite_database_name": path.name in SQLITE_DATABASE_NAMES,
                      "sqlite_sidecar_name": path.name.endswith(SQLITE_SUFFIXES)})
    return files


def inspect_root(evidence, name, root, catalog, shard, native):
    files = inventory(root)
    evidence.write(name, files)
    require(any(entry["path"] == catalog for entry in files), f"{name} lacks {catalog}")
    detected = [entry["path"] for entry in files
                if entry["sqlite_format"] or entry["sqlite_database_name"] or entry["sqlite_sidecar_name"]]
    if native:
        require(not detected, f"{name} contains SQLite files {detected}")
    else:
        require(any(entry["path"] == catalog and entry["sqlite_format"] == "database" for entry in files),
                f"{name} SQLite catalog header was not detected")
    if shard:
        shards = [entry for entry in files if entry["path"].endswith(f"/{shard}")]
        require(len(shards) == 4, f"{name} expected four {shard} shard files")
        if not native:
            require(all(entry["sqlite_format"] == "database" for entry in shards), f"{name} lacks SQLite shard headers")
    return files


async def native_operations(evidence, binary):
    # The fixture selects a backend only for the explicit Native case. The first
    # probe leaves the default unselected, then inspects the files that init made.
    with database(binary, "sqlite", ("default",)) as default:
        inspect_root(evidence, "native-default-files", default.root, "catalog.native", "data.native", native=True)
        require(default.local("status")["sqlite_durability"] is None, "native default advertised SQLite durability")

    mixed.SOURCES = 4
    operations = ("write", "turn", "ann", "lexical", "graph", "context", "memory_read", "memory_write", "replay")
    with database(binary, "native", ("probe", "neighbor")) as fixture:
        backup, restored = (fixture.root.parent / name for name in ("archive", "restored"))
        for operation in ("doctor", "checkpoint", "migrate"):
            evidence.command(f"native-denied-{operation}", *fixture.cli, operation,
                             rejection="this maintenance operation requires SQLite shards")
        with fixture.running():
            client = fixture.clients["probe"]
            tenant = Tenant("probe", client)
            await tenant.seed()
            for lane in operations:
                await tenant.pace.call(tenant.op, lane, 31)
            await check_document(client)
            await check_document_queries(client, True)
            lookup = {"op": "get", "collection": "audit", "id": "audit-31"}
            require(await fixture.clients["neighbor"].command(lookup) is None, "cross-tenant document was visible")
            inspect_root(evidence, "native-running-files", fixture.root, "catalog.native", "data.native", native=True)
        with fixture.running():
            reopen = await tenant.verify(fixture.clients["probe"])
        inspect_root(evidence, "native-reopened-files", fixture.root, "catalog.native", "data.native", native=True)
        fixture.local("backup", str(backup))
        inspect_root(evidence, "native-archive-files", backup, "catalog.archive", "shard.archive", native=True)
        manifest = json.loads((backup / "backup-manifest.json").read_text())
        require(manifest["format"] == 4 and manifest["native_catalog"], "native archive format or metadata mismatch")
        evidence.write("native-backup-manifest", manifest)

        fixture.cli[fixture.cli.index("--data-dir") + 1] = str(restored)
        fixture.local("restore", str(backup))
        with fixture.running():
            client = fixture.clients["probe"]
            await check_document(client)
            await check_document_queries(client, True)
            try:
                await client.command({"op": "replay", "after": tenant.start, "limit": 8})
            except ProtocolError as error:
                require(error.code == "RESYNC_REQUIRED", "restored archive returned an unexpected cursor error")
            else:
                raise AssertionError("restored archive accepted a cursor from the original root")
            head = await client.command({"op": "event_head"})
            require(head["generation"] != tenant.start["generation"], "restore preserved the old shard generation")
            tenant.start = {**head, "sequence": tenant.start["sequence"]}
            recovered = await tenant.verify(client)
            require(recovered == reopen, "restored replay differs from the live database")
        inspect_root(evidence, "native-restored-files", restored, "catalog.native", "data.native", native=True)
    evidence.write("native-runtime", {"workflows": operations, "isolated_tenants": True, "structured_queries": True,
                                      "reopen": reopen, "restored": recovered, "restore_rejected_original_cursor": True})


async def sqlite_operations(evidence, binary):
    with database(binary, "sqlite", ("probe",)) as fixture:
        status = fixture.local("status")
        require(status["sqlite_durability"] == "strict", "default SQLite release did not select strict durability")
        with fixture.running():
            client = fixture.clients["probe"]
            start = await client.command({"op": "event_head"})
            mutation = {"op": "transact", "idempotency_key": "audit-31", "mutations": [
                {"op": "insert", "collection": "audit", "document": {"id": "audit-31", "body": {"tenant": "probe"}}},
            ]}
            require(await client.command(mutation) == {"committed": True}, "SQLite control write failed")
            await check_document(client)
            replay = await client.command({"op": "replay", "after": start, "limit": 8})
            require([event["record_id"] for event in replay["events"]] == ["audit-31"], "SQLite replay mismatch")
            running = inspect_root(evidence, "sqlite-running-files", fixture.root, "catalog.db", "data.db", native=False)
            require(any(entry["sqlite_format"] == "WAL" for entry in running), "SQLite control lacks an active WAL")
        inspect_root(evidence, "sqlite-live-files", fixture.root, "catalog.db", "data.db", native=False)
    evidence.write("sqlite-runtime", {"sqlite_durability": status["sqlite_durability"], "authenticated_document": True,
                                      "replayed": len(replay["events"])})


def packaged_binary(evidence, profile, archive, expected_digest, extraction):
    record = verify_archive(archive)
    evidence.write(f"{profile}-package", record)
    require(record["executable_sha256"] == expected_digest, f"{profile} archive contains an unaudited executable")
    directory = extraction / profile
    directory.mkdir()
    binary = directory / record["executable"]
    with ZipFile(archive) as package:
        binary.write_bytes(package.read(record["executable"]))
    require(sha(binary) == expected_digest, f"{profile} archive changed during extraction")
    binary.chmod(0o700)
    return binary


async def run(options, evidence):
    targets = {"native": options.native_target_dir.resolve(), "sqlite": options.sqlite_target_dir.resolve()}
    require(targets["native"] != targets["sqlite"], "use separate Cargo target directories")
    for name in tuple(os.environ):
        if name.startswith("RELAYDB_"):
            del os.environ[name]
    metadata = checkout_fingerprint(evidence, options.source_archive)
    evidence.write("configuration", {"platform": platform.platform(), "fingerprints": metadata})
    builds = {
        "sqlite": inspect_build(evidence, "sqlite", targets["sqlite"], options.sqlite_features, use_defaults=True),
        "native": inspect_build(evidence, "native", targets["native"], options.native_features, use_defaults=False),
    }
    archives = {"native": options.native_archive, "sqlite": options.sqlite_archive}
    operations = {"native": native_operations, "sqlite": sqlite_operations}
    with TemporaryDirectory(prefix="relaydb-phase15-2-archives-") as extraction:
        for backend, (binary, digest) in builds.items():
            archive = archives[backend]
            tested_binary = packaged_binary(evidence, backend, archive, digest, Path(extraction)) if archive else binary
            await operations[backend](evidence, tested_binary)
            evidence.write(f"{backend}-lost-ack", await verify_lost_ack(tested_binary, backend))
            require(sha(binary) == sha(tested_binary) == digest, f"{backend} executable changed during verification")
    evidence.write("summary", {"status": "passed", "binaries": {key: digest for key, (_, digest) in builds.items()}})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="new evidence directory")
    parser.add_argument("--native-target-dir", type=Path, required=True)
    parser.add_argument("--sqlite-target-dir", type=Path, required=True)
    parser.add_argument("--native-features", default=NATIVE_FEATURES)
    parser.add_argument("--sqlite-features", default="")
    parser.add_argument("--native-archive", type=Path, help="optional Native release archive to verify and execute")
    parser.add_argument("--sqlite-archive", type=Path, help="optional SQLite release archive to verify and execute")
    parser.add_argument("--source-archive", type=Path, help="optional frozen source archive to fingerprint")
    options = parser.parse_args()
    if not __debug__:
        parser.error("verification imports require Python assertions")
    evidence = Evidence(options.output)
    try:
        asyncio.run(run(options, evidence))
    except Exception:
        evidence.write("summary", {"status": "failed", "traceback": traceback.format_exc()})
        raise


if __name__ == "__main__":
    main()
