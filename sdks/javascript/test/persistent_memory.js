import assert from "node:assert/strict";
import { RelayClient } from "../index.js";

const client = new RelayClient(process.env.RELAYDB_ENDPOINT, process.env.RELAYDB_API_KEY);
const result = await client.persistentMemory("decisions", {op: "inspect", id: "release-policy"}, {scope: "shared"});
assert.equal(result.kind, "record");
assert.equal(result.record.version, 2);
assert.equal(result.record.source.reference, "ADR-12-corrected");
console.log("JavaScript verified the active correction and its source.");
