"""Exercise native shard operations and identify catalog files on disposable roots."""

import argparse
import asyncio
import json
from pathlib import Path
import sys


SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS / "phase11"))
sys.path.insert(0, str(SCRIPTS / "phase12"))
import mixed
from mixed_memory import MEMORY, MEMORY_ID, Tenant
from runtime import database, sha


def file_inventory(root):
    files = []
    for path in sorted(p for p in root.rglob("*") if p.is_file()):
        with path.open("rb") as handle:
            sqlite = handle.read(16) == b"SQLite format 3\0"
        files.append({"path": path.relative_to(root).as_posix(), "bytes": path.stat().st_size,
                      "sqlite_header": sqlite})
    return files


async def check_document(client):
    document = await client.command({"op": "get", "collection": "audit", "id": "audit-31"})
    assert document["id"] == "audit-31" and document["body"] == {"tenant": "probe"}, document
    assert document["version"] > 0


async def check_document_queries(client, supported):
    command = {"op": "query_documents", "collection": "audit", "query": {
        "scan_limit": 8, "filters": [{"field": "tenant", "value": "probe"}],
        "select": {"kind": "aggregate"},
    }}
    from relaydb import ProtocolError
    try:
        count = await client.command(command)
        assert supported and count["count"] == 1 and count["complete"], count
    except ProtocolError as error:
        assert not supported and error.code == "INVALID_INPUT", vars(error)


async def verify(binary, query_supported):
    mixed.SOURCES = 4
    with database(binary, "native", ("probe", "neighbor")) as fixture:
        backup = fixture.root.parent / "archive"
        restored = fixture.root.parent / "restored"
        with fixture.running():
            client = fixture.clients["probe"]
            tenant = Tenant("probe", client)
            await tenant.seed()
            workflows = ("write", "turn", "ann", "lexical", "graph", "context", "memory_read", "memory_write", "replay")
            for lane in workflows:
                await tenant.pace.call(tenant.op, lane, 31)
            await check_document(client)
            await check_document_queries(client, query_supported)
            outsider = await fixture.clients["neighbor"].command({"op": "get", "collection": "audit", "id": "audit-31"})
            assert outsider is None
        with fixture.running():
            reopen = await tenant.verify(fixture.clients["probe"])
        fixture.local("backup", str(backup))

        live = file_inventory(fixture.root)
        archive = file_inventory(backup)
        for files in (live, archive):
            assert [path["path"] for path in files if path["sqlite_header"]] == ["catalog.db"], files
        assert any(path["path"].endswith("/data.native") for path in live), live
        assert any(path["path"].endswith("/shard.archive") for path in archive), archive

        fixture.cli[fixture.cli.index("--data-dir") + 1] = str(restored)
        fixture.local("restore", str(backup))
        with fixture.running():
            client = fixture.clients["probe"]
            await check_document(client)
            turn = await client.command({"op": "voice_turn", "fence": tenant.last_turn[0]})
            assert turn["transcript"] == tenant.last_turn[1]
            version = await client.persistent_memory(MEMORY, {"op": "inspect", "id": MEMORY_ID})
            assert version["record"]["version"] == reopen["last_memory_version"]
        print(json.dumps({"backend": "native-shared-wal", "binary_sha256": sha(binary),
                          "workflows_checked": list(workflows), "structured_queries": query_supported,
                          "reopen": reopen, "restored_document_turn_and_memory": True,
                          "tenant_isolation": True, "live_files": live, "archive_files": archive,
                          "restored_files": file_inventory(restored)}, sort_keys=True, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--expect-structured", action="store_true")
    args = parser.parse_args()
    asyncio.run(verify(args.binary.resolve(), args.expect_structured))
