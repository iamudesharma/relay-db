"""Measure authenticated HTTP vector search over 10,000 committed ESCI product embeddings."""
import argparse
import asyncio
from collections import defaultdict
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import platform
import signal
import struct
import subprocess
import sys
import tempfile
from time import perf_counter_ns

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from verify_phase4_sdks import ROOT, line

sys.path.insert(0, str(ROOT / "sdks/python"))
from relaydb import ProtocolError, RelayClient

N, D, BATCH, QUERIES = 10000, 384, 16, 32
BUDGET = 92 << 20
COLLECTION = "esci_products"
MODEL, VERSION = "multilingual-e5-small", "esci-5bbbfa8b"
ROW = struct.Struct(f"<{D}f")
VECTORS = ROOT / "docs/benchmarks/phase10-vector-fulltext/vector"
MATRIX = VECTORS / "matrix/esci-10000-384.jsonl"
CORPUS = VECTORS / "esci-manifest.json"
PRIOR_CLI_SHA256 = "f993b563243d2c8c06af37bfe0b543dba58816505a3b4b8244b2fabee0466834"
CANDIDATES = [f"p{i:07}" for i in range(7, N, 100)]


def sha(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def save(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n")


def record(log, stage, **data):
    print(json.dumps({"stage": stage, **data}, separators=(",", ":")), file=log, flush=True)


def now():
    return datetime.now(timezone.utc).isoformat()


def files_bytes(root):
    size = 0
    for p in root.rglob("*"):
        try:
            if p.is_file():
                size += p.stat().st_size
        except FileNotFoundError:
            # Background segment rotation can unlink a file between list and stat.
            continue
    return size


def rss_kib(process):
    try:
        result = subprocess.check_output(["ps", "-o", "rss=", "-p", str(process.pid)], text=True)
        return int(result.strip())
    except (ValueError, OSError, subprocess.CalledProcessError):
        return None


def ref_ids():
    truth = {}
    with MATRIX.open() as f:
        for row in map(json.loads, f):
            if row["event"] == "exact":
                truth[row["query"], row["filter"]] = row["ids"][:10]
    assert len(truth) == QUERIES * 2
    assert all(len(ids) == 10 for ids in truth.values())
    return truth


def cli(binary, cfg, backend):
    flags = ["--native-storage", "--global-wal"] if backend == "native" else []
    return [str(binary.resolve()), "--config", str(cfg), *flags]


@contextmanager
def serve(cmd, key, label, log):
    # Capture the listener address only. The generated tenant credential stays in memory.
    p = subprocess.Popen([*cmd, "serve", "--listen", "127.0.0.1:0"], stdout=subprocess.DEVNULL,
                         stderr=subprocess.PIPE, text=True)
    try:
        addr = line(p, "stderr").split()[-1]
        client = RelayClient("http://" + addr, key)
        record(log, "server_open", label=label, pid=p.pid, utc=now())
        yield client, p
    finally:
        if p.poll() is None:
            p.send_signal(signal.SIGINT)
            try:
                p.wait(timeout=30)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
                raise
        assert p.stderr is not None
        p.stderr.close()
        record(log, "server_close", label=label, returncode=p.returncode, utc=now())


def ops(source, first):
    return [dict(op="upsert_vector", value=dict(id=f"p{i:07}", values=ROW.unpack(source.read(ROW.size)),
                 metadata=dict(model=MODEL, model_version=VERSION, bucket=str(i % 100),
                               evidence=f"esci/{i}"))) for i in range(first, first+BATCH)]


async def ingest(client, data, log):
    definition = dict(source="vectors", model=MODEL, model_version=VERSION, dimensions=D,
                      metric="cosine", max_records=N+16, max_index_bytes=BUDGET,
                      hnsw=dict(m=12, ef_construction=64))
    r = await client.graph_transact(COLLECTION, [dict(op="define_search_index", value=definition)],
                                    idempotency_key="define", priority="bulk")
    assert r["committed"]
    head = await client.command({"op": "event_head"})
    start = perf_counter_ns()
    with (data / "esci-products.f32").open("rb") as f:
        for first in range(0, N, BATCH):
            batch = ops(f, first)
            stamp = perf_counter_ns()
            key = f"ingest-{first}"
            r = await client.graph_transact(COLLECTION, batch, idempotency_key=key, priority="bulk")
            ns = perf_counter_ns() - stamp
            record(log, "commit", first=first, count=BATCH, ns=ns, committed=r["committed"])
            assert r["committed"]
            # Keep below the tenant's 100 request/s ceiling. Only the end-to-end ingest span includes pacing.
            await asyncio.sleep(.012)
    end = await client.command({"op": "event_head"})
    delta = end["sequence"] - head["sequence"]
    record(log, "ingest", rows=N, batches=N//BATCH, ns=perf_counter_ns()-start, event_delta=delta,
           vector_input_bytes=N * ROW.size)
    assert delta == N
    return batch, key, end


def make_query(values, mode, ef, filtered, cold):
    filters = {"equal": {"bucket": "7"}} if filtered else {}
    if filtered and cold:
        filters["ids"] = CANDIDATES
    return dict(op="query", query=dict(valid_at=0, mode=mode, ef=ef, rank_window=10, limit=10,
                timeout_ms=2000, max_scan=N, max_result_bytes=65536, filter=filters,
                vector=dict(model=MODEL, model_version=VERSION, distance="cosine", embedding=values)))


async def query(client, vectors, truth, qi, method, filtered, log):
    cold = method == "cold"
    mode = "hnsw" if method.startswith("ann") else "exact"
    ef = 32 if method == "ann32" else 96
    request = make_query(vectors[qi], mode, ef, filtered, cold)
    info = dict(method=method, query=qi, filtered=filtered, ef=ef, reference=truth[qi, filtered])
    start = perf_counter_ns()
    try:
        reply = await client.search(COLLECTION, request)
    except ProtocolError as e:
        record(log, "query", **info, ns=perf_counter_ns()-start, error=e.code, reason=e.reason)
        return
    ns = perf_counter_ns()-start
    hits = reply["hits"]
    slots = [int(hit["id"].removeprefix("p")) for hit in hits]
    valid = all(hit["id"] == f"p{slot:07}" and 0 <= slot < N and (not filtered or slot % 100 == 7)
                and hit["evidence"] == f"esci/{slot}" and hit["vector_version"] is not None
                and hit["created_at_ms"] is not None and hit["modified_at_ms"] is not None
                for slot, hit in zip(slots, hits))
    record(log, "query", **info, ns=ns, ids=slots, scores=[h["vector_score"] for h in hits],
           plan=reply["plan"], eligible=reply["eligible"], incomplete=reply["incomplete"],
           approximate=reply["approximate"], watermark=reply["watermark"],
           valid=valid and len(set(slots)) == len(slots) <= 10,
           recall10=len(set(slots).intersection(truth[qi, filtered])) / 10,
           same_order=slots == truth[qi, filtered])


async def index_op(client, op, label, log, prior=False):
    request = {"op": op}
    if op == "rebuild":
        request["timeout_ms"] = 300000
    start = perf_counter_ns()
    try:
        result = await client.search(COLLECTION, request)
    except ProtocolError as e:
        record(log, "index", label=label, op=op, error=e.code, reason=e.reason, ns=perf_counter_ns()-start)
        if prior and e.code == "DEADLINE_EXCEEDED":
            return None
        raise
    state = result["state"]
    record(log, "index", label=label, op=op, state=state, ns=perf_counter_ns()-start)
    return state


async def run_backend(args, tmp, cfg, log):
    cmd = cli(args.relaydb, cfg, args.backend)
    subprocess.run([*cmd, "init"], check=True, capture_output=True)
    key = json.loads(subprocess.check_output([*cmd, "tenant-create", "vector-fixture"]))["api_key"]
    with serve(cmd, key, "ingest", log) as (client, process):
        batch, key_id, head = await ingest(client, args.data, log)
        record(log, "sample", phase="after_ingest", rss_kib=rss_kib(process), file_bytes=files_bytes(tmp / "db"))
    if args.prior:
        with serve(cli(args.prior, cfg, args.backend), key, "prior", log) as (client, _):
            await index_op(client, "rebuild", "prior_transport", log, prior=True)
    truth = ref_ids()
    with (args.data / "esci-heldout.f32").open("rb") as f:
        vectors = [ROW.unpack(f.read(ROW.size)) for _ in range(QUERIES)]
    with serve(cmd, key, "reopened", log) as (client, process):
        r = await client.graph_transact(COLLECTION, batch, idempotency_key=key_id, priority="bulk")
        recovered = await client.command({"op": "event_head"})
        record(log, "reconnected", receipt=r["committed"], unchanged_event_head=recovered == head)
        assert r["committed"] and recovered == head
        state = await index_op(client, "status", "cold", log)
        assert not state["ready"] and state["indexed_watermark"] is None
        for qi in range(QUERIES):
            for filtered in (bool(qi % 2), not bool(qi % 2)):
                await query(client, vectors, truth, qi, "cold", filtered, log)
                await asyncio.sleep(.012)
        rebuilt = await index_op(client, "rebuild", "current_transport", log)
        verified = await index_op(client, "verify", "current_transport", log)
        assert rebuilt["ready"] and verified["ready"]
        assert rebuilt["records"] == rebuilt["vectors"] == N and rebuilt["retained_bytes"] <= BUDGET
        assert verified["indexed_watermark"] == rebuilt["source_watermark"] == state["source_watermark"]
        record(log, "sample", phase="after_verify", rss_kib=rss_kib(process), file_bytes=files_bytes(tmp / "db"))
        methods = ["exact", "ann32", "ann96"]
        for qi in range(QUERIES):
            rotation = qi % len(methods)
            for method in methods[rotation:] + methods[:rotation]:
                for filtered in (bool(qi % 2), not bool(qi % 2)):
                    await query(client, vectors, truth, qi, method, filtered, log)
                    await asyncio.sleep(.012)
        record(log, "sample", phase="after_warm", rss_kib=rss_kib(process), file_bytes=files_bytes(tmp / "db"))
    record(log, "finished", utc=now())


def summarize(output):
    rows = list(map(json.loads, (output / "requests.jsonl").read_text().splitlines()))
    groups = defaultdict(list)
    for r in rows:
        if r["stage"] == "query":
            groups[r["method"], r["filtered"]].append(r)
    summaries = []
    passed = True
    for (method, filtered), group in groups.items():
        ok = [r for r in group if "error" not in r]
        failures = [r for r in group if "error" in r]
        latencies = sorted(r["ns"]/1e6 for r in ok)
        allowed_cold_errors = all(r["error"] in ("OVERLOADED", "DEADLINE_EXCEEDED") for r in failures)
        expectation = (len(group) == QUERIES and
                       (not failures or method == "cold" and not filtered and allowed_cold_errors) and
                       all(r["valid"] and r["eligible"] == (100 if filtered else N)
                           and (r["approximate"] or r["same_order"]) for r in ok))
        if method == "cold":
            expectation &= all(r["plan"] == "stream_exact" for r in ok)
        passed &= expectation
        p95 = latencies[math.ceil(.95*len(ok))-1] if ok else None
        recall = sum(r["recall10"] for r in ok)/len(ok) if ok else None
        summaries.append(dict(method=method, filter="bucket7" if filtered else "all",
            queries=len(group), successes=len(ok), errors={code: sum(r["error"] == code for r in failures)
                for code in sorted({r["error"] for r in failures})},
            p50_ms=latencies[(len(ok)-1)//2] if ok else None,
            p95_ms=p95, mean_recall10=recall,
            meets_ann_fixture_objectives=(expectation and not failures and p95 < 10 and recall >= .95)
                if method.startswith("ann") and ok else None,
            exact_order_matches=sum(r["same_order"] for r in ok),
            incomplete=sum(r["incomplete"] for r in ok),
            plans=sorted({r["plan"] for r in ok}), contract_passed=expectation))
    result = dict(completed=bool(rows and rows[-1]["stage"] == "finished"),
        contracts_passed=passed and len(summaries)==8,
        groups=summaries, indexes=[r for r in rows if r["stage"] == "index"],
        ingest=next((r for r in rows if r["stage"]=="ingest"),None),
        samples=[r for r in rows if r["stage"]=="sample"])
    save(output / "summary.json", result)
    header = ["# Authenticated HTTP results", "",
        f"Execution completion was {result['completed']}. The result contracts evaluated to {result['contracts_passed']}. "
        "Cold broad scans can reach their explicit deadline. Their failed requests appear in the error column.",
        "", "| State and mode | Filter | Attempts | Completed | Errors | p95 ms | Recall@10 | Incomplete |",
        "| --- | --- | ---: | ---: | --- | ---: | ---: | ---: |"]
    for group in summaries:
        errors = ", ".join(f"{k} × {v}" for k, v in group["errors"].items()) or "0"
        latency = f"{group['p95_ms']:.2f}" if group["successes"] else "—"
        recall = f"{group['mean_recall10']:.4f}" if group["successes"] else "—"
        header.append(f"| {group['method']} | {group['filter']} | {group['queries']} | {group['successes']} | "
                      f"{errors} | {latency} | {recall} | {group['incomplete']} |")
    header += ["", "| Server | Operation | Outcome | Wall seconds | Retained index bytes |",
               "| --- | --- | --- | ---: | ---: |"]
    for index in result["indexes"]:
        state = index.get("state", {})
        header.append(f"| {index['label']} | {index['op']} | {index.get('error', 'completed')} | "
                      f"{index['ns']/1e9:.3f} | {state.get('retained_bytes', '—')} |")
    header += ["", "Each successful query includes request serialization, loopback HTTP, authentication, retrieval "
               "and response decoding. Recall uses the first ten exact IDs from the frozen matrix. "
               "[Configuration](configuration.json) · [Full request trace](requests.jsonl) · "
               "[Structured report](summary.json)", ""]
    (output / "report.md").write_text("\n".join(header))
    return result["completed"] and result["contracts_passed"]


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--backend", required=True, choices=["sqlite", "native"])
    p.add_argument("--relaydb", type=Path, required=True)
    p.add_argument("--cli-sha256", required=True)
    p.add_argument("--source-manifest", required=True, type=Path)
    p.add_argument("--prior", type=Path, help="Optional pre-fix release for one same-root rebuild")
    p.add_argument("data", type=Path)
    p.add_argument("output", type=Path)
    args=p.parse_args()
    assert sha(args.relaydb) == args.cli_sha256
    manifest=json.loads(args.source_manifest.read_text())
    assert sha(args.source_manifest.with_name("source.tar.gz")) == manifest["archive_sha256"]
    if args.prior:
        assert sha(args.prior) == PRIOR_CLI_SHA256 and args.cli_sha256 != PRIOR_CLI_SHA256
    dataset=json.loads(CORPUS.read_text())
    for name, digest in dataset["files"].items():
        assert sha(args.data/name) == digest, name
    args.output.mkdir(parents=True, exist_ok=False)
    save(args.output/"configuration.json", dict(backend=args.backend, argv=sys.argv, utc=now(),
        network="Python SDK over authenticated loopback HTTP, single-client closed loop",
        requests="32 disjoint queries, 10000 vectors, 1% selective, ef32/96, ranks=10, 2000ms query",
        runtime_cli_flags=["--native-storage","--global-wal"] if args.backend=="native" else [],
        config=dict(initial_shards=4, readers_per_shard=1), index_budget_bytes=BUDGET,
        executable_sha256=args.cli_sha256, source_archive_sha256=manifest["archive_sha256"], head=manifest["head"],
        source_manifest_sha256=sha(args.source_manifest), prior_sha256=sha(args.prior) if args.prior else None,
        corpus_manifest_sha256=sha(CORPUS), matrix_sha256=sha(MATRIX), script_sha256=sha(Path(__file__)),
        sdk_sha256=sha(ROOT/"sdks/python/relaydb/__init__.py"), host=platform.platform(),
        python=sys.version, product_inputs=dataset["files"]))
    try:
        with tempfile.TemporaryDirectory(prefix="relaydb-http-esci-") as temp, (args.output/"requests.jsonl").open("x") as log:
            tmp=Path(temp)
            cfg=tmp/"server.json"
            save(cfg, dict(data_dir=str(tmp/"db"), initial_shards=4, readers_per_shard=1))
            asyncio.run(run_backend(args, tmp, cfg, log))
    finally:
        passed=summarize(args.output)
    assert sha(args.relaydb) == args.cli_sha256
    print(f"{args.backend}: completed={passed}", flush=True)
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
