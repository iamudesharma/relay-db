import asyncio
import os

from relaydb import RelayClient


async def main():
    client = RelayClient(os.environ["RELAYDB_ENDPOINT"], os.environ["RELAYDB_API_KEY"])
    cursor = await client.command({"op": "event_head"})
    complete = asyncio.Event()

    async def on_page(page):
        for event in page["events"]:
            print(event["record_id"], flush=True)
            if event["record_id"] == "after-restart":
                complete.set()

    print("READY", flush=True)
    task = asyncio.create_task(
        client.subscribe(on_page, after=cursor, filter={"collection": "interop"}, retries=8)
    )
    done = asyncio.create_task(complete.wait())
    try:
        finished, _ = await asyncio.wait((task, done), return_when=asyncio.FIRST_COMPLETED)
        if task in finished:
            task.result()
    finally:
        task.cancel()
        done.cancel()
        await asyncio.gather(task, done, return_exceptions=True)


asyncio.run(main())
