"""Verify an unread HTTP commit response followed by process exit and keyed retry."""

import argparse
import asyncio
from copy import deepcopy
from http.client import HTTPConnection
import json
from pathlib import Path
import signal
import sys
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "phase11"))
from runtime import database, sha
from relaydb import ProtocolError


async def verify(binary, backend):
    batch = {
        "op": "transact",
        "idempotency_key": "lost-http-ack",
        "mutations": [
            {
                "op": "insert",
                "collection": "notes",
                "document": {"id": record_id, "body": {"id": record_id}},
            }
            for record_id in ("first", "second")
        ],
    }
    lookup = {"op": "list", "collection": "notes", "limit": 8}
    request = json.dumps({"version": 1, "request_id": "discard-response", "command": batch})
    with database(binary, backend, ("target",)) as fixture:
        try:
            with fixture.running():
                actor = fixture.clients["target"]
                before = await actor.command({"op": "event_head"})
                endpoint = urlsplit(fixture.endpoint)
                connection = HTTPConnection(endpoint.hostname, endpoint.port, timeout=5)
                try:
                    connection.request(
                        "POST", "/v1/command", request,
                        {"Authorization": f"Bearer {fixture.keys['target']}", "Content-Type": "application/json"},
                    )
                    # Only the independent reader checks commit visibility. The writing client
                    # deliberately never reads status, headers or body from its connection.
                    async with asyncio.timeout(5):
                        while not (documents := await actor.command(lookup)):
                            await asyncio.sleep(0.02)
                finally:
                    connection.close()
                assert [document["id"] for document in documents] == ["first", "second"]
                read_events = {"op": "replay", "after": before, "limit": 8}
                committed = await actor.command(read_events)
                assert [event["record_id"] for event in committed["events"]] == ["first", "second"]
                fixture.process.kill()
        except RuntimeError as exit_error:
            if str(exit_error) != f"isolated server exited with {-signal.SIGKILL}":
                raise
        else:
            raise AssertionError("fixture must exit through SIGKILL")

        with fixture.running():
            actor = fixture.clients["target"]
            assert await actor.command(lookup) == documents
            assert await actor.command(batch) == {"committed": True}
            changed = deepcopy(batch)
            changed["mutations"][0]["document"]["body"]["id"] = "changed"
            try:
                await actor.command(changed)
            except ProtocolError as error:
                assert error.code == "IDEMPOTENCY_CONFLICT"
            else:
                raise AssertionError("a different batch reused the commit identity")
            assert await actor.command(read_events) == committed
            assert await actor.command(lookup) == documents
    return {
        "backend": backend,
        "executable_sha256": sha(binary),
        "commit_visible_without_reading_response": True,
        "process_exit": "SIGKILL",
        "original_mutation_retry": "committed",
        "different_mutation_retry": "IDEMPOTENCY_CONFLICT",
        "recovered_documents": len(documents),
        "recovered_events_after_retry": len(committed["events"]),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--backend", required=True, choices=("sqlite", "native"))
    args = parser.parse_args()
    print(json.dumps(asyncio.run(verify(args.binary.resolve(), args.backend))))
