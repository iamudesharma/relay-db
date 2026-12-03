"""First writer in the cross-SDK graph round trip."""
import asyncio
import os
from relaydb import ProtocolError, RelayClient


async def main():
    client = RelayClient(os.environ["RELAYDB_ENDPOINT"], os.environ["RELAYDB_API_KEY"])
    node = {"id":"customer","properties":{"locale":"en"},"fact":{
        "valid_from":0,"valid_until":None,"evidence":"sdk-test","inferred":False}}
    receipt = await client.graph_transact("demo", [{"op":"put_node","value":{"node":node,"labels":["Customer"]}}],
                                          idempotency_key="create-customer")
    assert receipt["committed"]
    result = await client.graph_query("demo", {"valid_at":0,"operation":{"op":"get_node","id":"customer"}})
    assert result["data"]["node"]["labels"] == ["Customer"]
    try:
        await client.graph_query("demo", {"valid_at":0,"limits":{"max_result_bytes":256},
                                          "operation":{"op":"get_node","id":"customer"}})
    except ProtocolError as error:
        assert (error.code, error.reason) == ("OVERLOADED", "result_bytes")
    else:
        raise AssertionError("Expected bounded graph result to be refused")
    print("Python verified a durable graph node")


asyncio.run(main())
