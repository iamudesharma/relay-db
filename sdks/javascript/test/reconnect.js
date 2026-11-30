import {RelayClient} from "../index.js";

const client = new RelayClient(process.env.RELAYDB_ENDPOINT, process.env.RELAYDB_API_KEY);
const after = await client.command({op: "event_head"});
const stop = new AbortController();
console.log("READY");
await client.subscribe({after, filter: {collection: "interop"}, signal: stop.signal, retries: 8}, (page) => {
  for (const event of page.events) {
    console.log(event.record_id);
    if (event.record_id === "after-restart") stop.abort();
  }
});
