"""Verify authenticated embedding artifact preparation through the HTTP SDKs."""
import argparse
import asyncio
import json
import os
from pathlib import Path
import subprocess
import sys

from relaydb import ProtocolError, RelayClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "phase11"))
from runtime import ROOT, database, sha


COLLECTION = "embedding-reindex"
BUILD = {
    "op": "reindex_embedding",
    "embedding": {"model": "fixture", "version": "1", "dimensions": 3},
}

JS_PROBE = """
import assert from "node:assert/strict";
import { RelayClient } from "./sdks/javascript/index.js";
const client = new RelayClient(process.env.RELAYDB_ENDPOINT, process.env.RELAYDB_API_KEY);
const result = await client.persistentMemory("embedding-reindex", {
  op: "reindex_embedding", embedding: {model: "fixture", version: "1", dimensions: 3},
});
assert.deepEqual(result, {kind: "reindexed", indexed: 0, next_after: null, complete: true});
"""


async def verify(binary: Path, backend: str, dart: Path) -> None:
    with database(binary, backend, tenants=("bench",)) as db:
        reader = db.local("credential-issue", "bench", "default", "--role", "reader",
                          "--collection", COLLECTION)["api_key"]
        with db.running():
            owner = db.clients["bench"]
            assert (await owner.persistent_memory(COLLECTION, {
                "op": "remember",
                "id": "fact",
                "mutation_id": "remember-fact",
                "input": {
                    "category": "notes",
                    "key": "readiness",
                    "text": "Verify isolated artifact preparation.",
                    "embedding": {"model": "fixture", "version": "1", "values": [1, 0, 0]},
                    "source": {"kind": "application", "reference": "transport-fixture"},
                },
            }))["version"] == 1
            result = await owner.persistent_memory(COLLECTION, BUILD)
            assert result == {"kind": "reindexed", "indexed": 1, "next_after": None, "complete": True}
            try:
                await RelayClient(db.endpoint, reader).persistent_memory(COLLECTION, BUILD)
            except ProtocolError as error:
                assert error.code == "FORBIDDEN"
            else:
                raise AssertionError("read-only credential prepared a memory artifact")
            environment = {
                **{key: value for key, value in os.environ.items() if not key.startswith("RELAYDB_")},
                "RELAYDB_ENDPOINT": db.endpoint,
                "RELAYDB_API_KEY": db.keys["bench"],
            }
            for command in (
                ["node", "--input-type=module", "-e", JS_PROBE],
                [str(dart), "run", "sdks/dart/test/memory_embedding_reindex.dart"],
            ):
                subprocess.run(command, cwd=ROOT, env=environment, check=True, timeout=65)
    print(json.dumps({"backend": backend, "binary_sha256": sha(binary), "build_rows": 1,
                      "verified_reuse": ["javascript", "dart"], "read_only": "FORBIDDEN"}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--relaydb", type=lambda value: Path(value).resolve(), required=True)
    parser.add_argument("--backend", choices=("sqlite", "native"), required=True)
    parser.add_argument("--dart", type=lambda value: Path(value).resolve(), required=True)
    args = parser.parse_args()
    asyncio.run(verify(args.relaydb, args.backend, args.dart))
