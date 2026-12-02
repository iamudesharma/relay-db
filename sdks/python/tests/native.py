"""Run against a disposable SQLite server with a scoped read credential."""

import asyncio
import os

from relaydb import RelayClient
from relaydb.native import NativeAgentClient, NativeError


async def expect_error(operation, code, status):
    try:
        await operation
    except NativeError as error:
        assert (error.code, error.status) == (code, status), (error.code, error.status)
    else:
        raise AssertionError(f"Expected {status} {code}")


async def main():
    endpoint = os.environ["RELAYDB_URL"]
    credential = os.environ["RELAYDB_API_KEY"]
    portable = RelayClient(endpoint, credential)
    name = "relaydb_v1_record_get"
    args = {"collection": "knowledge", "id": "txn-1"}
    with NativeAgentClient(endpoint, credential) as client:
        capabilities = await client.capabilities()
        assert capabilities == await portable.capabilities()
        assert capabilities["backend"] == "sqlite"
        actual, concurrent = await asyncio.gather(client.call_tool(name, args), client.call_tool(name, args))
        assert actual == concurrent == await portable.call_tool(name, args)
        assert actual["evidence"][0]["id"] == "txn-1"
        await expect_error(client.call_tool("relaydb_v1_record_mutate", {}), "FORBIDDEN", 403)
        await expect_error(client.call_tool(name, {**args, "project": "another"}), "INVALID_INPUT", 400)
    client.close()
    await expect_error(client.capabilities(), "CLIENT_CLOSED", 0)
    with NativeAgentClient(endpoint, "invalid") as invalid:
        await expect_error(invalid.capabilities(), "UNAUTHORIZED", 401)
    try:
        NativeAgentClient("http://example.invalid", credential)
    except NativeError as error:
        assert (error.code, error.status) == ("INVALID_ENDPOINT", 0)
    else:
        raise AssertionError("Expected INVALID_ENDPOINT")
    print("Python Rust SDK passed scoped SQLite smoke test")


if __name__ == "__main__":
    asyncio.run(main())
