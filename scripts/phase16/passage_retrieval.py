"""Measure HotpotQA passage retrieval separately from exact-neighbor agreement."""
import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from hashlib import file_digest
from http.client import HTTPConnection, HTTPException
import json
import math
import os
from pathlib import Path
import platform
import re
import resource
import signal
import statistics
import struct
import subprocess
import sys
import tempfile
from threading import Barrier
import time


PASSAGE_ARMS = {
    "exact": ("resident", "exact", 96, None, "exact"),
    "hnsw": ("resident", "hnsw", 96, None, "hnsw"),
    "linear_int8": ("disk_int8", "auto", 128, None, "disk_int8_rerank"),
    "ivf4": ("disk_ivf_int8", "auto", 128, 4, "disk_ivf_int8_rerank"),
    "ivf64": ("disk_ivf_int8", "auto", 128, 64, "disk_ivf_int8_rerank"),
}
TEXT_ARMS = {
    "lexical": ("resident", "auto", 96, None, "bm25"),
    "hybrid_rrf": ("resident", "exact", 96, None, "exact_bm25"),
    "hybrid_hnsw": ("resident", "hnsw", 96, None, "hnsw_bm25"),
    "hybrid_auto": ("resident", "auto", 96, None, "adaptive_bm25"),
    "hybrid_normalized": ("resident", "exact", 96, None, "exact_bm25"),
}


def sha(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def percentile(values, fraction):
    return sorted(values)[math.ceil(len(values) * fraction) - 1] if values else None


def vector_query(values, model, version, mode, effort, probes, rows):
    query = dict(valid_at=0, mode=mode, ef=effort, rank_window=10, limit=10,
                 timeout_ms=2000, max_scan=rows, require_complete=mode == "exact",
                 vector=dict(model=model, model_version=version, distance="cosine", embedding=values))
    if probes is not None:
        query["disk_probes"] = probes
    return query


def fixture(encoded, destination, query_limit=None):
    destination.mkdir(parents=True, exist_ok=True)
    with encoded.open() as stream:
        questions = [json.loads(line) for line in stream]
    documents = {}
    for question in questions:
        for article in question["articles"]:
            vector = struct.pack("<384f", *article["embedding"])
            key = article["source_id"]
            if documents.setdefault(key, vector) != vector:
                raise ValueError(f"inconsistent embedding for source {key}")
    ids = sorted(documents)
    questions = questions[:query_limit]
    truth = [{source for source, _ in q["gold"]} for q in questions]
    if any(not gold or not gold <= documents.keys() for gold in truth):
        raise ValueError("evaluation requires eligible gold source IDs")
    corpus, holdout = destination / "corpus.f32", destination / "holdout.f32"
    corpus.write_bytes(b"".join(documents[key] for key in ids))
    holdout.write_bytes(b"".join(struct.pack("<384f", *q["embedding"]) for q in questions))
    return corpus, holdout, ids, truth


def metrics(capture, ids, truth):
    with capture.open() as stream:
        events = [json.loads(line) for line in stream]
    ref = next(event for event in events if event["event"] == "reference")
    groups = defaultdict(list)
    for record in events:
        if record["event"] == "query":
            groups[record["disk_probes"]].append(record)

    def gold_recall(ranked, query):
        relevant = {ids[int(id_[1:])] for id_ in ranked}
        return len(relevant & truth[query]) / len(truth[query])

    summary = {}
    for probes, records in sorted(groups.items()):
        accepted = [r for r in records if r.get("plan") == "disk_ivf_int8_rerank"]
        summary[probes] = {
            "offered": len(records), "assigned_route": len(accepted),
            "errors": sum("error" in r for r in records),
            "fallbacks": len(records) - len(accepted) - sum("error" in r for r in records),
            "exact_neighbor_recall_at_10": sum(r["recall_at_10"] for r in accepted) / len(records),
            "gold_source_recall_at_10": sum(gold_recall(r["ids"], r["query"]) for r in accepted) / len(records),
            "p95_ms": percentile([r["ms"] for r in accepted], .95),
        }
    return {
        "exact_gold_source_recall_at_10": statistics.mean(gold_recall(ranked, i) for i, ranked in enumerate(ref["ids"])),
        "probes": summary,
    }


def http_fixture(corpus, holdout, ids, gold, archive, manifest, input_hashes):
    """Check vector bytes against the archived exact reference and label manifest."""
    original = json.loads((archive / "sqlite.json").read_text())
    if original["exit"] or any(original[key] != value for key, value in input_hashes.items()):
        raise ValueError("Float32 fixture differs from the archived passage input")
    if input_hashes["input_sha256"] != manifest["sha256"]["hotpot-encoded.jsonl"]:
        raise ValueError("encoded passage fixture has a different source digest")
    with (archive / "sqlite.jsonl").open() as stream:
        reference = json.loads(next(stream))
    if (reference["event"], reference["rows"], reference["queries"], reference["dimensions"]) != (
        "reference", len(ids), len(gold), 384
    ):
        raise ValueError("unexpected archived reference shape")
    vector = struct.Struct("<384f")
    documents = list(vector.iter_unpack(corpus.read_bytes()))
    queries = list(vector.iter_unpack(holdout.read_bytes()))
    gold_rows = [{f"v{i:07}" for i, id_ in enumerate(ids) if id_ in source_ids} for source_ids in gold]
    return documents, queries, reference["ids"], gold_rows


def fresh_http_fixture(corpus, holdout, ids, gold, manifest, input_hashes, reference_path=None):
    if input_hashes["input_sha256"] != manifest["sha256"]["hotpot-encoded.jsonl"]:
        raise ValueError("fresh encoded passage fixture has a different source digest")
    vector = struct.Struct("<384f")
    documents = list(vector.iter_unpack(corpus.read_bytes()))
    queries = list(vector.iter_unpack(holdout.read_bytes()))
    names = [f"v{i:07}" for i in range(len(ids))]
    index = dict(zip(ids, names, strict=True))
    judgments = [{index[source] for source in sources} for sources in gold]
    if reference_path:
        reference = json.loads(reference_path.read_text())
        if (reference["source_ids"] != ids or any(reference[key] != value for key, value in input_hashes.items())
                or reference["oracle_sha256"] != sha(Path(__file__))):
            raise ValueError("exact reference differs from the fixture or ranking implementation")
        rows = reference["queries"]
        if [row["id"] for row in rows] != manifest["selected_ids"][:len(queries)]:
            raise ValueError("exact reference differs from the query manifest")
        ranked_ids = set(names)
        for row, judgment in zip(rows, judgments, strict=True):
            if (set(row["gold_rows"]) != judgment or len(row["top_10"]) != 10
                    or len(set(row["top_10"])) != 10 or not set(row["top_10"]) <= ranked_ids):
                raise ValueError("exact reference contains an invalid ranking or judgment")
        return documents, queries, [row["top_10"] for row in rows], judgments
    norms = [math.sqrt(math.fsum(value * value for value in row)) for row in documents]
    exact = []
    for query in queries:
        norm = math.sqrt(math.fsum(value * value for value in query))
        scores = [math.fsum(k * v for k, v in zip(query, passage, strict=True)) / (norm * length)
                  for passage, length in zip(documents, norms, strict=True)]
        exact.append([names[i] for i in sorted(range(len(ids)), key=lambda i: (-scores[i], names[i]))[:10]])
    return documents, queries, exact, judgments


def http_commands(connection, credential, log, documents, queries, exact, gold, model, version,
                  arm_names=None, text_fixture=None, mutation_check=False, filter_screen=False):
    def emit(event, **row):
        print(json.dumps(dict(event=event, **row), separators=(",", ":")), file=log, flush=True)

    sequence = 0
    last_sent = 0.0

    def command(request, **fields):
        nonlocal sequence, last_sent
        sequence += 1
        # Preserve the default 100-command/s tenant limit across every arm.
        time.sleep(max(0, last_sent + .015 - time.monotonic()))
        last_sent = time.monotonic()
        start = time.perf_counter_ns()
        payload = json.dumps(dict(version=1, request_id=f"passage-{sequence}", command=request))
        reused = connection.sock is not None
        try:
            connection.request("POST", "/v1/command", payload, {
                "Authorization": f"Bearer {credential}", "Content-Type": "application/json",
                "X-RelayDB-Timing": "1",
            })
            response = connection.getresponse()
            raw = response.read(512 * 1024 + 1)
        except (OSError, HTTPException):
            connection.close()
            detail = dict(ms=(time.perf_counter_ns() - start) / 1e6, request=sequence,
                          connection_reused=reused, error="TRANSPORT_ERROR", **fields)
            emit("request_error", **detail)
            return None, detail
        elapsed = (time.perf_counter_ns() - start) / 1e6
        detail = dict(ms=elapsed, http_status=response.status, request=sequence, connection_reused=reused,
                      server_timing=response.getheader("server-timing"), response_bytes=len(raw), **fields)
        try:
            if len(raw) > 512 * 1024:
                raise ValueError("oversize passage response")
            value = json.loads(raw)
            if not isinstance(value, dict):
                raise ValueError("invalid passage response envelope")
        except ValueError:
            connection.close()
            detail["error"] = "INVALID_RESPONSE"
            emit("request_error", **detail)
            return None, detail
        if response.status != 200 or "result" not in value:
            error = value.get("error") or {}
            detail.update(error=error.get("code") or "HTTP_ERROR", reason=error.get("reason"))
            emit("request_error", **detail)
            return None, detail
        return value["result"], detail

    def search(storage, operation, **labels):
        return command(dict(op="search", collection=storage, request=operation), **labels)

    profiles = {**PASSAGE_ARMS, **TEXT_ARMS}
    arms = PASSAGE_ARMS if arm_names is None else {name: profiles[name] for name in arm_names}
    lexical_only = set(arms) == {"lexical"}
    watermarks, statuses = {}, {}
    for storage in dict.fromkeys(arm[0] for arm in arms.values()):
        with_text = text_fixture is not None and storage == "resident"
        definition = dict(source="documents" if with_text else "vectors",
                          model=model, model_version=version, dimensions=384,
                          metric="cosine", max_records=len(documents), max_index_bytes=(96 if with_text else 64) << 20,
                          hnsw=dict(m=12, ef_construction=64), vector_storage=storage)
        def insertions():
            yield [dict(op="define_search_index", value=definition)]
            for start in range(0, len(documents), 16):
                batch = []
                for i in range(start, min(start + 16, len(documents))):
                    name = f"v{i:07}"
                    if not lexical_only:
                        batch.append(dict(op="upsert_vector", value=dict(id=name, values=documents[i],
                                          metadata=dict(model=model, model_version=version))))
                    if with_text:
                        body = dict(text=text_fixture[0][i], evidence=name)
                        if not lexical_only:
                            body["embedding_id"] = name
                        batch.append(dict(op="document", value=dict(op="insert", collection=storage,
                                          document=dict(id=name, body=body))))
                yield batch

        batches = insertions()
        for number, batch in enumerate(batches):
            receipt, elapsed = command(dict(op="graph_transact", collection=storage, mutations=batch,
                                       idempotency_key=f"ingest-{storage}-{number}", priority="bulk"), stage="ingest")
            if not receipt or not receipt["committed"]:
                raise ValueError(f"uncommitted corpus batch {number} for {storage}")
            emit("ingest", codec=storage, batch=number, **elapsed)
        for op in ("rebuild", "verify"):
            operation = {"op": op, "timeout_ms": 60_000} if op == "rebuild" else {"op": op}
            result, elapsed = search(storage, operation, stage=op)
            if result is None:
                raise ValueError(f"{op} failed for {storage}")
            state = result["state"]
            emit("index", codec=storage, operation=op, state=state, **elapsed)
            if not state["ready"] or state["source_watermark"] != state["indexed_watermark"]:
                raise ValueError(f"{storage} did not have a current, verified generation")
            statuses[storage] = state
        watermarks[storage] = statuses[storage]["source_watermark"]

    results = defaultdict(list)
    labels = list(arms)
    expected_rows = {f"v{i:07}" for i in range(len(documents))}
    for index, values in enumerate(queries):
        rotate = index % len(labels)
        for method in labels[rotate:] + labels[:rotate]:
            storage, mode, effort, probes, expected = arms[method]
            search_query = vector_query(values, model, version, mode, effort, probes, len(documents))
            cohort = text_fixture[1][index].get("cohort", "development") if text_fixture else "baseline"
            if method in TEXT_ARMS:
                search_query["text"] = dict(text=text_fixture[1][index]["text"])
                search_query["require_complete"] = False
                search_query["rank_window"] = 32
                if method == "lexical":
                    del search_query["vector"]
                elif method == "hybrid_normalized":
                    search_query["fusion"] = "normalized"
            result, elapsed = search(storage, dict(op="query", query=search_query),
                                     stage="query", query=index, arm=method)
            row = dict(expected_plan=expected, ef=effort, disk_probes=probes, cohort=cohort, **elapsed)
            if result is not None:
                ranked = [hit["id"] for hit in result["hits"]]
                count_ok = len(ranked) <= 10 if method == "lexical" else len(ranked) == 10
                valid_plan = (result["plan"] in {"hnsw_bm25", "exact_bm25"} if method == "hybrid_auto"
                              else result["plan"] == expected)
                approximate = (result["plan"] == "hnsw_bm25" if method == "hybrid_auto"
                               else mode != "exact" and method != "lexical")
                incomplete = approximate or method in TEXT_ARMS and method != "lexical"
                valid = (len(set(ranked)) == len(ranked) and count_ok and set(ranked) <= expected_rows
                         and result["watermark"] == watermarks[storage]
                         and valid_plan
                         and result["incomplete"] == incomplete and result["approximate"] == approximate
                         and (method != "exact" or ranked == exact[index]))
                row.update(ids=ranked, plan=result["plan"], watermark=result["watermark"],
                           incomplete=result["incomplete"], approximate=result["approximate"],
                           exact_neighbor_hits=len(set(ranked) & set(exact[index])),
                           gold_source_hits=len(set(ranked) & gold[index]), gold_source_total=len(gold[index]),
                           gold_dcg_at_10=sum(1 / math.log2(rank + 2) for rank, item in enumerate(ranked)
                                              if item in gold[index]),
                           eligible=result["eligible"], valid=valid, plan_details=result["plan_details"])
            emit("query", **row)
            results[method].append(row)
    summary = {}
    for method, rows in results.items():
        accepted = [row for row in rows if row.get("valid")]
        disk_plans = [row["plan_details"]["disk"] for row in accepted if "disk" in row["plan_details"]]
        summary[method] = dict(
            offered=len(rows), completed=sum("plan" in row for row in rows), contract_passed=len(accepted),
            reused_connections=sum(row["connection_reused"] for row in rows),
            errors={error: sum(row.get("error") == error for row in rows)
                    for error in sorted({row["error"] for row in rows if "error" in row})},
            p50_ms=percentile([row["ms"] for row in accepted], .5),
            p95_ms=percentile([row["ms"] for row in accepted], .95),
            p99_ms=percentile([row["ms"] for row in accepted], .99),
            exact_neighbor_recall_at_10=sum(row["exact_neighbor_hits"] for row in accepted) / (10 * len(rows)),
            gold_source_recall_at_10=sum(row["gold_source_hits"] for row in accepted) / sum(map(len, gold)),
            gold_source_precision_at_10=sum(row["gold_source_hits"] for row in accepted) / (10 * len(rows)),
            gold_source_mean_ndcg_at_10=sum(
                row["gold_dcg_at_10"] / sum(1 / math.log2(rank + 2)
                                            for rank in range(min(10, row["gold_source_total"])))
                for row in accepted if row["gold_source_total"]
            ) / sum(bool(judgment) for judgment in gold),
            incomplete=sum(row["incomplete"] for row in accepted),
            p95_disk_rows=percentile([plan["rows_scanned"] for plan in disk_plans], .95),
            p95_logical_disk_bytes=percentile([plan["bytes_read"] for plan in disk_plans], .95),
            cohorts={
                cohort: dict(
                    gold_hits=sum(row["gold_source_hits"] for row in accepted if row["cohort"] == cohort),
                    judged=sum(len(gold[index]) for index, row in enumerate(rows) if row["cohort"] == cohort),
                    p95_ms=percentile([row["ms"] for row in accepted if row["cohort"] == cohort], .95),
                )
                for cohort in sorted({row["cohort"] for row in rows})
            },
        )
    mutation = None
    if mutation_check:
        mutation = verify_disk_mutation(connection.port, credential, search, documents, queries[0],
                                        exact[0], model, version, results["ivf64"][0])
        emit("concurrent_mutation", **mutation)
    filters = []
    if filter_screen:
        for index, values in enumerate(queries[:2]):
            for size in (64, 4096):
                allowed = [f"v{i:07}" for i in range(size)]
                reference = sorted(zip(allowed, documents[:size], strict=True),
                                   key=lambda pair: (-cosine_exact(values, pair[1]), pair[0]))
                expected = [id_ for id_, _ in reference[:10]]
                query = vector_query(values, model, version, "auto", 96, None, len(documents))
                query["filter"] = {"ids": allowed}
                reply, detail = search("resident", dict(op="query", query=query), stage="id_filter")
                reply = reply or {}
                returned = [hit["id"] for hit in reply.get("hits", ())]
                check = dict(query=index, candidates=size, selectivity=size / len(documents),
                             eligible=reply.get("eligible"), plan=reply.get("plan"),
                             details=reply.get("plan_details"), ms=detail["ms"],
                             valid=reply.get("eligible") == size and returned == expected
                             and reply.get("watermark") == watermarks["resident"],
                             error=detail.get("error"))
                emit("id_filter", **check)
                filters.append(check)
    return summary, statuses, mutation, filters


def cosine_exact(query, row):
    dot = math.fsum(a * b for a, b in zip(query, row, strict=True))
    return dot / math.sqrt(math.fsum(a * a for a in query) * math.fsum(b * b for b in row))


def verify_disk_mutation(port, credential, search, documents, vector, exact, model, version, baseline):
    storage, mode, effort, probes, expected_plan = PASSAGE_ARMS["ivf64"]
    prior = baseline["watermark"]
    occupied = set(baseline["ids"]) | set(exact)
    replacement = next(f"v{i:07}" for i in range(len(documents)) if f"v{i:07}" not in occupied)
    query = vector_query(vector, model, version, mode, effort, probes, len(documents))
    pinned = dict(op="query", query={**query, "expected_watermark": prior})
    mutation = dict(
        op="graph_transact", collection=storage, idempotency_key="mutation-check",
        mutations=[dict(op="upsert_vector", value=dict(id=replacement, values=vector,
                        metadata=dict(model=model, model_version=version)))],
    )
    gate = Barrier(2, timeout=5)

    def write():
        with closing(HTTPConnection("127.0.0.1", port, timeout=15)) as writer:
            writer.connect()
            gate.wait()
            begin = time.monotonic_ns()
            writer.request("POST", "/v1/command", json.dumps(dict(version=1, request_id="mutation", command=mutation)),
                           {"Authorization": f"Bearer {credential}", "Content-Type": "application/json"})
            response = writer.getresponse()
            result = json.loads(response.read())
            end = time.monotonic_ns()
        return (response.status == 200 and (result.get("result") or {}).get("committed"), begin, end)

    time.sleep(.015)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(write)
        gate.wait()
        read_begin = time.monotonic_ns()
        concurrent, detail = search(storage, pinned, stage="concurrent_old_watermark")
        read_end = time.monotonic_ns()
        committed, write_begin, write_end = future.result()
    preserved = (concurrent is not None and concurrent["watermark"] == prior
                 and [hit["id"] for hit in concurrent["hits"]] == baseline["ids"])
    prevented = concurrent is None and detail.get("error") == "RESYNC_REQUIRED"
    _, old = search(storage, pinned, stage="post_commit_old_watermark")
    fresh, fresh_timing = search(storage, dict(op="query", query=query), stage="post_commit_new_watermark")
    updated = bool(fresh and fresh["hits"] and fresh["hits"][0]["id"] == replacement
                   and fresh["plan"] == expected_plan and fresh["watermark"] != prior)
    rebuilt, rebuild_timing = search(storage, dict(op="rebuild", timeout_ms=60_000), stage="mutation_rebuild")
    verified, _ = search(storage, dict(op="verify"), stage="mutation_verify")
    published = bool(updated and rebuilt and verified and verified["state"]["ready"]
                     and verified["state"]["indexed_watermark"] == fresh["watermark"]
                     and verified["state"]["source_watermark"] == fresh["watermark"])
    overlap = max(read_begin, write_begin) < min(read_end, write_end)
    return dict(
        replacement=replacement, committed=bool(committed), overlap=overlap,
        reader_ms=(read_end - read_begin) / 1e6, writer_ms=(write_end - write_begin) / 1e6,
        concurrent_old_result_preserved=preserved, concurrent_old_result_refused=prevented,
        rejected_old_watermark=old.get("error"), updated=updated, published=published,
        fresh_query_ms=fresh_timing["ms"], rebuild_ms=rebuild_timing["ms"],
        passed=bool(overlap and committed and (preserved or prevented)
                    and old.get("error") == "RESYNC_REQUIRED" and updated and published),
    )


@contextmanager
def server_connection(cli, logfile, status, serve_args=()):
    with logfile.open("x") as log:
        server = subprocess.Popen([*cli, "serve", "--listen", "127.0.0.1:0", *serve_args], stdout=log, stderr=log,
                                  env={**os.environ, "RELAYDB_VECTOR_PROFILE": "1"})
    try:
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline and server.poll() is None:
            ready = re.search(r"^RelayDB listening on 127\.0\.0\.1:(\d+)$", logfile.read_text(), re.M)
            if ready:
                break
            time.sleep(.025)
        else:
            raise RuntimeError("passage server did not announce readiness")
        with closing(HTTPConnection("127.0.0.1", int(ready[1]), timeout=70)) as connection:
            yield server, connection
    finally:
        if server.poll() is None:
            server.send_signal(signal.SIGINT)
            try:
                server.wait(timeout=10)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()
        with status.open("x") as stream:
            print(server.returncode, file=stream)


def replay_disk_reads(connection, capture, credential, vectors, manifest, rows):
    with capture.open() as log:
        samples = [row for line in log if (row := json.loads(line)).get("valid")
                   and row["query"] < 2 and row["arm"] in {"linear_int8", "ivf4", "ivf64"}]
    observations = []
    for sample in samples:
        method = sample["arm"]
        storage, mode, effort, probes, expected = PASSAGE_ARMS[method]
        query = vector_query(vectors[sample["query"]], manifest["model"], manifest["revision"],
                             mode, effort, probes, rows)
        query["expected_watermark"] = sample["watermark"]
        for pass_number in range(2):
            began = time.perf_counter_ns()
            command = dict(op="search", collection=storage, request=dict(op="query", query=query))
            connection.request("POST", "/v1/command",
                               json.dumps(dict(version=1, request_id=f"reopen-{len(observations)}", command=command)),
                               {"Authorization": f"Bearer {credential}", "Content-Type": "application/json"})
            response = connection.getresponse()
            envelope = json.loads(response.read())
            ms = (time.perf_counter_ns() - began) / 1e6
            result = envelope.get("result") or {}
            ids = [item["id"] for item in result.get("hits", [])]
            observations.append(dict(
                method=method, query=sample["query"], pass_number=pass_number, ms=ms,
                status=response.status, plan=result.get("plan"), error=(envelope.get("error") or {}).get("code"),
                ids=ids, valid=response.status == 200 and ids == sample["ids"]
                and result["watermark"] == sample["watermark"] and result["plan"] == expected,
            ))
    return observations


def run_http(args, binary, corpus, holdout, ids, gold, case):
    benchmarks = Path(__file__).resolve().parents[2] / "docs/benchmarks"
    archive = benchmarks / "phase16-parallel-iteration4/vector"
    provenance = args.fresh_manifest or (benchmarks / "phase11-graphrag/hotpot-corpus.json")
    manifest = json.loads(provenance.read_text())
    hashes = dict(input_sha256=sha(args.encoded), corpus_sha256=sha(corpus), holdout_sha256=sha(holdout))
    fixtures = (fresh_http_fixture(corpus, holdout, ids, gold, manifest, hashes, args.reuse_reference)
                if args.fresh_manifest else http_fixture(corpus, holdout, ids, gold, archive, manifest, hashes))
    text_fixture = None
    if args.fresh_manifest:
        _, _, exact, judgments = fixtures
        query_ids = manifest["selected_ids"][:len(gold)]
        if len(query_ids) != len(gold) or len(set(query_ids)) != len(gold):
            raise ValueError("fresh passage manifest lacks distinct holdout IDs")
        reference = {
            "scoring": "cosine over Float32 inputs, accumulated with math.fsum",
            "oracle_sha256": sha(Path(__file__)),
            "source_ids": ids,
            "queries": [
                {"id": id_, "top_10": ranking, "gold_rows": sorted(relevant)}
                for id_, ranking, relevant in zip(query_ids, exact, judgments, strict=True)
            ],
            **hashes,
        }
        with case.with_suffix(".reference.json").open("x") as stream:
            json.dump(reference, stream, indent=2)
            stream.write("\n")
        if args.text_plan:
            plan = json.loads(args.text_plan.read_text())
            if manifest["sha256"]["plan"] != sha(args.text_plan):
                raise ValueError("text source differs from the embedding plan")
            texts, questions = dict(plan["documents"]), {q["id"]: q for q in plan["queries"]}
            text_fixture = ([texts[source] for source in ids], [questions[key] for key in query_ids])
    fingerprint = sha(binary)
    started = datetime.now(timezone.utc).isoformat()
    host = dict(system=platform.platform(), architecture=platform.machine(), load_before=os.getloadavg())
    backend_flags = ["--native-storage", "--global-wal"] if args.backend == "native" else []
    recovery = None
    recovery_exit = None
    with tempfile.TemporaryDirectory(prefix="relaydb-passage-") as root:
        cli = [str(binary), "--data-dir", root, *backend_flags]
        subprocess.run([*cli, "init", "--shards", "1"], check=True, capture_output=True)
        credential = json.loads(subprocess.check_output([*cli, "tenant-create", "passages"]))["api_key"]
        capture = case.with_suffix(".jsonl")
        with server_connection(cli, case.with_suffix(".server.log"),
                               case.with_suffix(".server-status")) as (server, connection):
            with capture.open("x") as log:
                arms, indexes, mutation, filters = http_commands(
                    connection, credential, log, *fixtures,
                    manifest["model"], manifest["revision"], args.arms, text_fixture,
                    args.mutation_check, args.id_filter_screen)
            rss = subprocess.run(["ps", "-o", "rss=", "-p", str(server.pid)], text=True, capture_output=True)
            server_rss_kib = int(rss.stdout.strip()) if rss.returncode == 0 and rss.stdout.strip() else None
        if args.reopen_disk:
            with server_connection(cli, case.with_suffix(".reopen-server.log"),
                                   case.with_suffix(".reopen-server-status")) as (reopened, connection):
                recovery = replay_disk_reads(connection, capture, credential, fixtures[1], manifest, len(ids))
            recovery_exit = reopened.returncode
    if sha(binary) != fingerprint:
        raise ValueError("server executable changed during passage evaluation")
    host.update(load_after=os.getloadavg())
    result = dict(backend=args.backend, binary=str(binary), binary_sha256=fingerprint, **hashes,
                  started=started, finished=datetime.now(timezone.utc).isoformat(), host=host,
                  workload_sha256=sha(Path(__file__)), model=manifest["model"], model_revision=manifest["revision"],
                  manifest_sha256=sha(provenance), transport="authenticated_loopback_persistent_http",
                  durability="sqlite_wal_full" if args.backend == "sqlite" else "native_global_wal",
                  shards=1, server_exit=server.returncode, server_rss_kib_after_queries=server_rss_kib,
                  rows=len(ids), queries=len(gold), arms=arms, indexes=indexes,
                  clean_reopen_disk_reads=recovery, clean_reopen_server_exit=recovery_exit,
                  concurrent_disk_mutation=mutation, explicit_id_filters=filters)
    with case.with_suffix(".json").open("x") as stream:
        json.dump(result, stream, indent=2)
    return int(server.returncode != 0 or (recovery is not None and (
                   recovery_exit != 0 or not recovery or not all(row["valid"] for row in recovery)))
               or (mutation is not None and not mutation["passed"])
               or any(not row["valid"] for row in filters)
               or any(summary["contract_passed"] != len(gold) for summary in arms.values()))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("fixture", type=Path)
    parser.add_argument("encoded", type=Path)
    parser.add_argument("binary", type=Path)
    parser.add_argument("backend", choices=("sqlite", "native"))
    parser.add_argument("--http", action="store_true", help="run the matched matrix with a RelayDB server executable")
    parser.add_argument("--fresh-manifest", type=Path, help="verify and generate exact ground truth for a new HTTP fixture")
    parser.add_argument("--reuse-reference", type=Path, help="reuse an exact oracle capture with identical fixtures")
    parser.add_argument("--query-limit", type=int, help="evaluate this many first queries against the complete corpus")
    parser.add_argument("--arms", nargs="+", choices={**PASSAGE_ARMS, **TEXT_ARMS},
                        help="selected HTTP search profiles, defaulting to all")
    parser.add_argument("--text-plan", type=Path, help="matching pinned document text and labeled queries")
    parser.add_argument("--reopen-disk", action="store_true", help="replay six disk profile/query pairs after clean reopen")
    parser.add_argument("--mutation-check", action="store_true",
                        help="overlap an IVF64 query with one authoritative vector update")
    parser.add_argument("--id-filter-screen", action="store_true", help="compare two explicit-ID filter sizes")
    args = parser.parse_args()
    if ((args.fresh_manifest or args.arms or args.reopen_disk) and not args.http) or (args.query_limit is not None and (
            not args.fresh_manifest or args.query_limit < 1)):
        parser.error("query limit and fresh source manifests apply to newly prepared HTTP fixtures")
    if (args.text_plan and not args.fresh_manifest) or (set(args.arms or []) & TEXT_ARMS.keys() and not args.text_plan):
        parser.error("hybrid profiles require a matching fresh manifest and text plan")
    if args.reuse_reference and not args.fresh_manifest:
        parser.error("exact reference reuse requires a matching fresh manifest")
    if args.mutation_check and (not args.http or args.reopen_disk or "ivf64" not in (args.arms or PASSAGE_ARMS)):
        parser.error("the mutation check needs an HTTP IVF64 profile and a fresh root")
    if args.id_filter_screen and (not args.http or "exact" not in (args.arms or PASSAGE_ARMS)):
        parser.error("the ID filter screen needs the authenticated resident exact control")
    args.output.mkdir(parents=True, exist_ok=True)
    corpus, holdout, ids, truth = fixture(args.encoded, args.fixture, args.query_limit)
    binary = args.binary.resolve()
    case = args.output / args.backend
    if args.http:
        return run_http(args, binary, corpus, holdout, ids, truth, case)
    command = [str(binary), args.backend, str(len(ids)), str(corpus.resolve()), str(holdout.resolve()),
               str(len(truth)), "384", "hotpotqa-multilingual-e5-small", "ivf-only"]
    raw = case.with_suffix(".jsonl")
    started = datetime.now(timezone.utc).isoformat()
    with raw.open("x") as capture, case.with_suffix(".stderr.log").open("x") as error:
        proc = subprocess.run(command, stdout=capture, stderr=error, env={**os.environ, "RELAYDB_VECTOR_PROFILE": "1"})
    resources = resource.getrusage(resource.RUSAGE_CHILDREN)
    result = {"command": command, "started": started, "finished": datetime.now(timezone.utc).isoformat(),
              "binary_sha256": sha(binary), "input_sha256": sha(args.encoded),
              "corpus_sha256": sha(corpus), "holdout_sha256": sha(holdout), "exit": proc.returncode,
              "peak_rss_bytes": resources.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
              "rows": len(ids), "queries": len(truth)}
    if proc.returncode == 0:
        result.update(metrics(raw, ids, truth))
    with case.with_suffix(".json").open("x") as stream:
        json.dump(result, stream, indent=2)
    return proc.returncode


if __name__ == "__main__":
    raise SystemExit(main())
