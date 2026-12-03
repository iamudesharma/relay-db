"""Verify opt-in scheduled expiry in a disposable server on each storage backend."""

import argparse
import asyncio
import json
from pathlib import Path
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "phase11"))
from mixed import operator_metrics
from runtime import database, sha


async def verify(binary, backend):
    with database(binary, backend, ("scheduled", "outside")) as fixture:
        config = fixture.root.parent / "config.json"
        schedule = {"collection":"lifecycle", "scope":"private"}
        with fixture.running():
            schedule["credential_id"] = (await fixture.clients["scheduled"].capabilities())["credential_id"]
            expires = time.time_ns() // 1_000_000 + 2000
            for client in fixture.clients.values():
                saved = await client.persistent_memory("lifecycle", {"op":"remember", "id":"draft",
                    "mutation_id":"save", "input":{"category":"working","key":"draft","text":"temporary",
                    "retention_until_ms":expires,"source":{"kind":"user","reference":"policy"}}})
                assert saved["version"] == 1
        settings = json.loads(config.read_text())
        config.write_text(json.dumps({**settings, "persistent_memory_expiry":[schedule]}))
        with fixture.running(operator=True):
            until = time.monotonic() + 45
            while True:
                report = operator_metrics(fixture)["persistent_memory_expiry"]
                if report["removed_revisions"]:
                    break
                if time.monotonic() >= until:
                    raise RuntimeError(f"expiry scheduler did not remove record: {report}")
                await asyncio.sleep(0.5)
            assert report["configured_scopes"] == 1 and report["removed_revisions"] == 1
            scheduled = await fixture.clients["scheduled"].persistent_memory("lifecycle", {"op":"purge_expired"})
            outside = await fixture.clients["outside"].persistent_memory("lifecycle", {"op":"purge_expired"})
            assert scheduled["count"] == 0 and outside["count"] == 1
        print(json.dumps({"backend":backend,"binary_sha256":sha(binary),"metrics":report,
                          "untargeted_record_left_for_manual_cleanup":True,"server_stopped":True}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("backend", choices=("sqlite", "native"))
    inputs = parser.parse_args()
    asyncio.run(verify(inputs.candidate.resolve(), inputs.backend))
