"""Exercise agent authorization and response envelopes against a disposable server."""
import asyncio
import os

from relaydb import ProtocolError, RelayClient


async def main():
    client = RelayClient(os.environ["RELAYDB_URL"], os.environ["RELAYDB_API_KEY"])
    capabilities = await client.capabilities()
    assert capabilities["backend"] == "sqlite"
    names = {tool["name"] for tool in capabilities["tools"]}
    assert "relaydb_v1_record_get" in names
    assert "relaydb_v1_record_mutate" not in names
    result = await client.call_tool("relaydb_v1_record_get", {"collection": "knowledge", "id": "txn-1"})
    assert result["result"]["body"]["epoch"] == 1
    assert result["evidence"][0]["id"] == "txn-1"
    try:
        await client.call_tool("relaydb_v1_record_mutate", {})
    except ProtocolError as error:
        assert error.code == "FORBIDDEN"
    else:
        raise AssertionError("read-only write accepted")


if __name__ == "__main__":
    asyncio.run(main())
