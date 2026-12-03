#!/usr/bin/env python3
"""Disposable PostgreSQL-backed implementation of the fixed-arrival HTTP fixture."""
import asyncio
import hashlib
import json
import os
import secrets
import sys

import asyncpg


SCHEMA = """
CREATE TABLE fixture_documents(tenant integer NOT NULL, id text NOT NULL,
    body jsonb NOT NULL, PRIMARY KEY(tenant,id));
CREATE TABLE fixture_receipts(tenant integer NOT NULL, key text NOT NULL,
    fingerprint bytea NOT NULL, PRIMARY KEY(tenant,key));
CREATE TABLE fixture_events(sequence bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant integer NOT NULL, key text NOT NULL, id text NOT NULL, revision jsonb NOT NULL);
INSERT INTO fixture_documents
SELECT tenant, 'record-' || lpad(i::text,4,'0'),
    jsonb_build_object('index',i,'label',i%4,'text',repeat('p',384))
FROM generate_series(0,31) tenant CROSS JOIN generate_series(0,1023) i;
"""

WRITE = """
WITH updated AS (
    INSERT INTO fixture_documents(tenant,id,body)
    SELECT $1::integer,id,body FROM jsonb_to_recordset($3::jsonb) rows(id text, body jsonb)
    ON CONFLICT(tenant,id) DO UPDATE SET body=excluded.body
    RETURNING tenant,id,body
)
INSERT INTO fixture_events(tenant,key,id,revision)
SELECT tenant,$2::text,id,body FROM updated ORDER BY id;
"""


async def execute(pool, tenant, command):
    op = command.get("op")
    if op == "get" and command.get("collection") == "notes":
        body = await pool.fetchval(
            "SELECT body::text FROM fixture_documents WHERE tenant=$1 AND id=$2", tenant, command["id"])
        return 200, {"id": command["id"], "body": json.loads(body)} if body else None
    if op != "transact":
        return 400, {"code": "INVALID_INPUT"}
    changes = command["mutations"]
    if len(changes) != 32 or any(item["op"] != "upsert" or item["collection"] != "notes" for item in changes):
        return 400, {"code": "INVALID_INPUT"}
    key = command["idempotency_key"]
    packed = json.dumps([item["document"] for item in changes], sort_keys=True, separators=(",", ":"))
    fingerprint = hashlib.sha256(packed.encode()).digest()
    async with pool.acquire() as connection, connection.transaction():
        inserted = await connection.fetchval(
            "INSERT INTO fixture_receipts VALUES ($1,$2,$3) ON CONFLICT DO NOTHING RETURNING fingerprint",
            tenant, key, fingerprint)
        if inserted is not None:
            await connection.execute(WRITE, tenant, key, packed)
        else:
            previous = await connection.fetchval(
                "SELECT fingerprint FROM fixture_receipts WHERE tenant=$1 AND key=$2", tenant, key)
            if previous != fingerprint:
                return 409, {"code": "IDEMPOTENCY_CONFLICT"}
    return 200, {"committed": True}


async def main():
    if len(sys.argv) != 3 or sys.argv[1] != "postgres" or int(sys.argv[2]) != 500:
        raise SystemExit("expected postgres 500")
    socket = os.environ["RELAYDB_PG_FIXTURE_SOCKET"]
    if socket != "/socket":
        raise SystemExit("fixture requires the dedicated Unix socket mount")
    pool = await asyncpg.create_pool(host=socket, user="postgres", database="postgres", min_size=32,
                                    max_size=32, command_timeout=5)
    await pool.execute(SCHEMA)
    durability = {k: await pool.fetchval("SELECT current_setting($1)", k)
                  for k in ("fsync", "synchronous_commit", "full_page_writes")}
    assert set(durability.values()) == {"on"}, durability
    keys = [secrets.token_urlsafe(32) for _ in range(32)]
    grants = {f"Bearer {key}".encode(): i for i, key in enumerate(keys)}
    buckets = [(0, 0)] * 32
    active = set()

    async def client(reader, writer):
        active.add(writer)
        try:
            while True:
                header = await reader.readuntil(b"\r\n\r\n")
                line, *headers = header[:-4].split(b"\r\n")
                fields = dict((name.lower(), value) for name, value in (s.split(b": ", 1) for s in headers))
                length = int(fields[b"content-length"])
                if line != b"POST /v1/command HTTP/1.1" or not 0 < length <= 128 * 1024:
                    break
                message = json.loads(await reader.readexactly(length))
                tenant = grants.get(fields.get(b"authorization"))
                if tenant is None:
                    status, result = 401, {"code": "UNAUTHORIZED"}
                else:
                    now = int(asyncio.get_running_loop().time())
                    second, count = buckets[tenant]
                    count = count if second == now else 0
                    buckets[tenant] = (now, count + 1)
                    if count >= 500:
                        status, result = 429, {"code": "RATE_LIMITED"}
                    else:
                        try:
                            status, result = await execute(pool, tenant, message["command"])
                        except TimeoutError:
                            status, result = 504, {"code": "REQUEST_TIMEOUT"}
                key = "result" if status == 200 else "error"
                body = json.dumps({"version": 1, "request_id": message["request_id"], key: result},
                                  separators=(",", ":")).encode()
                writer.write(f"HTTP/1.1 {status} Fixture\r\ncontent-length: {len(body)}\r\n\r\n".encode() + body)
                await writer.drain()
        except (asyncio.IncompleteReadError, asyncio.LimitOverrunError, ConnectionError, ValueError, KeyError, TypeError):
            pass
        finally:
            active.discard(writer)
            writer.close()

    server = await asyncio.start_server(client, "127.0.0.1", 0)
    print(json.dumps({"port": server.sockets[0].getsockname()[1],
                      "grants": [keys[i:i+8] for i in range(0, 32, 8)]}), flush=True)
    async with server:
        await asyncio.to_thread(sys.stdin.readline)
    for writer in tuple(active):
        writer.close()
    counts = dict(await pool.fetchrow("""SELECT (SELECT count(*) FROM fixture_documents) AS documents,
        (SELECT count(*) FROM fixture_receipts) AS receipts, (SELECT count(*) FROM fixture_events) AS events"""))
    assert counts["documents"] == 32768 and counts["events"] == counts["receipts"] * 32
    relation_bytes = {name: await pool.fetchval("SELECT pg_total_relation_size($1::text::regclass)", name)
                      for name in ("fixture_documents", "fixture_receipts", "fixture_events")}
    await pool.close()
    print(json.dumps({"postgres_durability": durability, "postgres_counts": counts,
                      "postgres_relation_bytes": relation_bytes}), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
