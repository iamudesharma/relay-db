import assert from "node:assert/strict";
import {RelayClient} from "../index.js";
const client = new RelayClient(process.env.RELAYDB_ENDPOINT, process.env.RELAYDB_API_KEY);
assert.equal((await client.search("retrieval", {op:"rebuild", timeout_ms: 10000})).state.ready, true);
const vector = await client.search("retrieval", {op:"get_vector", id:"vector"});
assert.deepEqual(vector.record.properties, {available: true, price: 49});
const query = {valid_at:1, text:{text:"folding dock",mode:"phrase"}, vector:{
  model:"sdk", model_version:"1", distance:"cosine", embedding:[1,...Array(383).fill(0)]}};
const result = await client.search("retrieval", {op:"query",query});
assert.equal(result.hits[0].id, "adapter");
assert.equal(result.hits[0].text_rank, 1);
assert.equal(result.hits[0].vector_rank, 1);
assert.equal(result.hits[0].evidence, "sdk-catalog");
console.log("JavaScript rebuilt the shared index and verified both ranking contributions and evidence.");
