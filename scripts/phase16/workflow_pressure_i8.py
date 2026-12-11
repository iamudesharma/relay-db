"""Run the frozen workflow scheduler fixture with document pressure and owner-only counters."""

import hashlib
from pathlib import Path
import sys


ROOT = Path(__file__).resolve().parents[2]
BASELINE = ROOT / "docs/benchmarks/phase16-parallel-iteration7/workflow/timing-driver.py"
EXPECTED = "11719e3a0e21854878d47f135d9cb8afc5e553aecf801ced6b39bde23d3dd3b1"


def runner():
    raw = BASELINE.read_bytes()
    if hashlib.sha256(raw).hexdigest() != EXPECTED:
        raise ValueError("archived workflow runner differs from the captured revision")
    source = raw.decode()

    def change(anchor, replacement):
        nonlocal source
        if source.count(anchor) != 1:
            raise ValueError(f"workflow runner anchor mismatched: {anchor}")
        source = source.replace(anchor, replacement)

    change("import time\n", "import time\nfrom urllib.request import Request, urlopen\n")
    change('COLLECTION = "observed-workflows"', '''COLLECTION = "observed-workflows"


def metrics(db):
    request = Request(db.operator_endpoint + "/v1/operator/metrics",
                      headers={"Authorization": "Bearer " + db.operator_key})
    with urlopen(request, timeout=5) as response:
        current = json.load(response)
    return {name: current[name] for name in ("write_queues", "write_budget", "native_durability")}


async def write_foreground(client, ordinal):
    began = time.perf_counter()
    outcome = "ok"
    try:
        await client.command({"op":"transact", "mutations":[{
            "op":"upsert", "collection":"control",
            "document":{"id":"foreground-write", "body":{"ordinal":ordinal}},
        }]})
    except Exception as error:
        outcome = getattr(error, "code", type(error).__name__)
    return {"write_ms": 1_000 * (time.perf_counter() - began), "write_outcome": outcome}
''')
    begin = source.index("    while not complete.is_set():")
    end = source.index("    return results", begin)
    source = source[:begin] + '''    while not complete.is_set():
        start = time.perf_counter()
        writer = asyncio.create_task(write_foreground(client, len(results)))
        document = await client.command({"op": "get", "collection": "control", "id": "foreground"})
        assert document["id"] == "foreground"
        get_ms = 1_000 * (time.perf_counter() - start)
        result = {"get_ms": get_ms, "process": sampler(db.process.pid), **await writer}
        results.append(result)
        emit(out, event="foreground", **result)
        try:
            delay = max(0, 0.030 - (time.perf_counter() - start))
            await asyncio.wait_for(complete.wait(), delay)
        except TimeoutError:
            pass
''' + source[end:]
    change('                "continue_after_commit": os.environ.get("RELAYDB_I7_CONTINUE") == "1",',
           '''                "continue_after_commit": True,
                "foreground_aware_continuation": os.environ.get("RELAYDB_I8_PRESSURE") == "1",''')
    change('         continue_after_commit=os.environ.get("RELAYDB_I7_CONTINUE") == "1")',
           '''         continue_after_commit=True,
         foreground_aware_continuation=os.environ.get("RELAYDB_I8_PRESSURE") == "1")''')
    change('        with db.running():\n            client =',
           '        with db.running(operator=True):\n            client =')
    change("            before = live_bytes(db.root)", "            before = live_bytes(db.root)\n            metrics_before = metrics(db)")
    change("            after = live_bytes(db.root)", "            after = live_bytes(db.root)\n            metrics_after = metrics(db)")
    change('        "live_bytes_before": before, "live_bytes_after": after,',
           '''        "live_bytes_before": before, "live_bytes_after": after,
        "metrics_before": metrics_before, "metrics_after": metrics_after,
        "foreground_write_ms": timings([sample["write_ms"] for sample in samples]),
        "foreground_writes": len(samples),
        "foreground_refused": sum(sample["write_outcome"] != "ok" for sample in samples),''')
    return source


if __name__ == "__main__":
    code = runner()
    if sys.argv[1:] == ["--print-runner"]:
        print(code, end="")
    else:
        exec(compile(code, __file__, "exec"), globals())
