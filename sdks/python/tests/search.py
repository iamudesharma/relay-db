"""Create the records consumed by all four SDKs on the same authenticated server."""
import asyncio
import os
from relaydb import RelayClient


async def main():
    client = RelayClient(os.environ["RELAYDB_ENDPOINT"], os.environ["RELAYDB_API_KEY"])
    needle = [1.0] + [0.0] * 383
    definition = {"source": "nodes", "model": "sdk", "model_version": "1", "dimensions": 384,
                  "max_records": 32, "max_index_bytes": 1048576}
    mutations = [
        {"op": "define_search_index", "value": definition},
        {"op": "put_vector", "value": {
            "embedding": {"id": "vector", "values": needle, "metadata": {"model": "sdk", "model_version": "1"}},
            "properties": {"available": True, "price": 49},
        }},
        {"op": "put_node", "value": {"labels": ["Product"], "node": {"id": "adapter",
         "properties": {"text": "compact folding dock", "identifiers": ["SKU-A.1"], "embedding_id": "vector"},
         "fact": {"valid_from": 0, "valid_until": 99, "evidence": "sdk-catalog", "inferred": False}}}},
    ]
    assert (await client.graph_transact("retrieval", mutations, idempotency_key="catalog-1"))["committed"]
    query = {"valid_at": 1, "vector": {"model": "sdk", "model_version": "1", "distance": "cosine", "embedding": needle}}
    result = await client.search("retrieval", {"op": "query", "query": query})
    assert result["plan"] == "stream_exact" and result["hits"][0]["embedding_id"] == "vector"
    print("Python committed the definition, evidence and embedding and verified exact streaming recall.")


asyncio.run(main())
