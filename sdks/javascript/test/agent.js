import assert from "node:assert/strict";
import { RelayClient } from "../index.js";

const client = new RelayClient(process.env.RELAYDB_URL, process.env.RELAYDB_API_KEY);
const capabilities = await client.capabilities();
assert.equal(capabilities.backend, "sqlite");
assert.ok(capabilities.tools.some(({name}) => name === "relaydb_v1_record_get"));
assert.ok(!capabilities.tools.some(({name}) => name === "relaydb_v1_record_mutate"));
const result = await client.callTool("relaydb_v1_record_get", {collection: "knowledge", id: "txn-1"});
assert.equal(result.result.body.epoch, 1);
assert.equal(result.evidence[0].id, "txn-1");
await assert.rejects(client.callTool("relaydb_v1_record_mutate", {}), {code: "FORBIDDEN"});
