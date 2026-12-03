"""Exercise authenticated legacy upgrade, indexed backfill and rollback protection."""

import argparse
import asyncio
import json
import os
from pathlib import Path
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "phase11"))
from runtime import ROOT, Paced, database, sha
from relaydb import ProtocolError, RelayClient

COLLECTION = "release"
REINDEX = "relaydb_v1_persistent_memory_write"


def local(binary, root, backend, *args):
    options = ["--native-storage", "--global-wal"] if backend == "native" else []
    return subprocess.run([str(binary), "--data-dir", str(root), *options, *args],
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=25)


async def verify(legacy, candidate, dart, backend):
    with database(legacy, backend, ("team", "other")) as fixture:
        with fixture.running():
            client = fixture.clients["team"]
            writes = Paced(client)
            for number in range(72):
                record = f"observation-{number:02}"
                await writes.call(client.persistent_memory, COLLECTION, {
                    "op":"remember", "id":record, "mutation_id":record,
                    "input":{"subject":record,"category":"procedural","key":"rules","text":record,
                             "source":{"kind":"application","reference":record}},
                })
            ids, cursor = set(), None
            for _ in range(2):
                reply = await client.persistent_memory(COLLECTION, {"op":"list","after":cursor,"limit":32})
                ids.update(row["id"] for row in reply["records"])
                cursor = reply["next_after"]
            hidden = next(f"observation-{i:02}" for i in range(72) if f"observation-{i:02}" not in ids)
            recall = {"op":"recall","query":{"subject":hidden}}
            assert not (await client.persistent_memory(COLLECTION, recall))["records"]

        archived = fixture.root.parent / "prior-backup"
        fixture.local("backup", str(archived))
        fixture.cli[0] = str(candidate)
        reader = fixture.local("credential-issue", "team", "default", "--role", "reader", "--collection", COLLECTION)
        fixture.keys["reader"] = reader["api_key"]
        with fixture.running():
            client = fixture.clients["team"]
            restricted = fixture.clients["reader"]
            assert (await client.capabilities())["persistent_memory"]["reindex"]
            args = {"collection":COLLECTION,"scope":"private","request":{"op":"reindex"}}
            try:
                await restricted.call_tool(REINDEX, args)
            except ProtocolError as error:
                assert error.code == "FORBIDDEN"
            else:
                raise AssertionError("reader could reindex protected memory")

            total, pages = 0, 0
            while pages < 100:
                status = (await client.call_tool(REINDEX, args))["result"]
                assert status["kind"] == "reindexed"
                total += status["indexed"]
                pages += 1
                if status["complete"]:
                    break
                args["request"]["after"] = status["next_after"]
            assert pages < 100 and total == 72, (pages, total)
            current = await client.persistent_memory(COLLECTION, recall)
            assert current["records"][0]["id"] == hidden
            assert not (await fixture.clients["other"].persistent_memory(COLLECTION, recall))["records"]

            if backend == "sqlite":
                await client.command({"op":"transact","mutations":[
                    {"op":"insert","collection":COLLECTION,"document":{"id":"a","body":{"tag":"stable","n":4}}},
                    {"op":"insert","collection":COLLECTION,"document":{"id":"b","body":{"tag":"stable","n":6}}},
                ]})
                query = {"scan_limit":10,"filters":[{"field":"tag","value":"stable"}],
                         "select":{"kind":"aggregate","sum_field":"n"}}
                result = await restricted.query_documents(COLLECTION, query)
                assert (result["count"], result["sum"], result["complete"]) == (2, 10, True)
                assert not (await RelayClient(fixture.endpoint, fixture.keys["other"]).query_documents(COLLECTION, query))["count"]
                env = {**os.environ,"RELAYDB_ENDPOINT":fixture.endpoint,"RELAYDB_API_KEY":fixture.keys["reader"]}
                subprocess.run(["node", "--input-type=module", "--eval", """
import {RelayClient} from './sdks/javascript/index.js';
const {RELAYDB_ENDPOINT, RELAYDB_API_KEY}=process.env;
const result=await new RelayClient(RELAYDB_ENDPOINT,RELAYDB_API_KEY).queryDocuments('release',{
  scan_limit:10, filters:[{field:'tag',value:'stable'}], select:{kind:'aggregate',sum_field:'n'}
});
if (result.sum !== 10 || result.count !== 2 || !result.complete) throw Error('Wrong aggregate');
"""], check=True, cwd=ROOT, env=env, timeout=20)
                subprocess.run([str(dart), "run", "sdks/dart/test/phase15_structured.dart"],
                               check=True, cwd=ROOT, env=env, timeout=20)

        downgrade = local(legacy, fixture.root, backend, "status")
        assert downgrade.returncode and "schema version 7" in downgrade.stderr, downgrade.stderr
        restored = fixture.root.parent / "old-root"
        rollback = local(legacy, restored, backend, "restore", str(archived))
        assert rollback.returncode == 0, rollback.stderr
        assert local(legacy, restored, backend, "status").returncode == 0
        fixture.cli[0] = str(legacy)
        fixture.cli[fixture.cli.index("--data-dir")+1] = str(restored)
        with fixture.running():
            record = await fixture.clients["team"].persistent_memory(COLLECTION, {"op":"inspect","id":hidden})
            assert record["record"]["version"] == 1
        print(json.dumps({"backend":backend,"legacy":sha(legacy),"candidate":sha(candidate),"legacy_records":total,
                         "backfill_pages":pages,"late_recall":True,"tenant_boundary":True,
                         "read_only_reindex_denied":True,"downgrade_blocked":True,"rollback_verified":True,
                         "structured_sdk":["Python","JavaScript","Dart"] if backend=="sqlite" else []}), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("legacy", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("dart", type=Path)
    parser.add_argument("--backend", choices=("sqlite", "native"), default="sqlite")
    inputs = parser.parse_args()
    asyncio.run(verify(inputs.legacy.resolve(), inputs.candidate.resolve(), inputs.dart.resolve(), inputs.backend))
