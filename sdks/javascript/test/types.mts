import {RelayClient, type EventPage, type Cursor} from "../index.js";

const client = new RelayClient("http://127.0.0.1:7400", "example");
const head: Promise<Cursor> = client.command({op: "event_head"});
const resume: Promise<Cursor> = client.subscribe({filter: {collection: "notes"}}, (page: EventPage) => {
  const eventIds: string[] = page.events.map((event) => event.event_id);
  void eventIds;
});
void [head, resume];
