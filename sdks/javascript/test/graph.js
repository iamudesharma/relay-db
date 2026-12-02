import assert from "node:assert/strict";
import {ProtocolError, RelayClient} from "../index.js";

const client = new RelayClient(process.env.RELAYDB_ENDPOINT, process.env.RELAYDB_API_KEY);
const customer = await client.graphQuery("demo", {valid_at: 0, operation: {op: "get_node", id: "customer"}});
assert.equal(customer.data.node.node.properties.locale, "en");
await assert.rejects(client.graphQuery("demo", {valid_at: 0, limits: {max_result_bytes: 256},
  operation: {op: "get_node", id: "customer"}}),
  error => error instanceof ProtocolError && error.code === "OVERLOADED" && error.reason === "result_bytes");
const fact = {valid_from: 5, valid_until: null, evidence: "sdk-test", inferred: false};
const receipt = await client.graphTransact("demo", [
  {op: "put_node", value: {node: {id: "brand", properties: {}, fact}, labels: ["Brand"]}},
  {op: "create_edge", value: {id: "pref", from: "customer", to: "brand", relationship: "PREFERS", fact}},
], {idempotencyKey: "add-preference"});
assert.equal(receipt.committed, true);
console.log("JavaScript verified the Python record and committed a preference");
