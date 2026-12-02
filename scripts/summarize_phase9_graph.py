"""Reconcile each graph experiment and report latency coverage and storage traffic."""
import argparse
import json
from pathlib import Path

P95_TARGET_MS = {
    "node_uniform": 1, "node_skewed": 1, "one_hop": 1, "high_degree_bounded": 1,
    "two_hop": 5, "current_preferences": 5, "fenced_history_and_product_context": 50,
}


def load(path):
    groups = {}
    env = None
    for line in path.read_text().splitlines():
        row = json.loads(line)
        if row["type"] == "environment":
            if env is not None:
                raise ValueError(f"duplicate header in {path}")
            env = row
            continue
        case = row.get("workload") or row["case"]
        groups.setdefault(case, []).append(row)
    if env is None or set(env["workloads"]) != groups.keys():
        raise ValueError(f"incomplete fixture list in {path}")
    for case, rows in groups.items():
        sections = {}
        for row in rows:
            sections.setdefault(row["type"], []).append(row)
        yield env, case, sections


def summarize(env, case, sections):
    finish, = sections["exit"]
    result = {"case": case, "status": finish["status"], "binary_sha256": env["binary_sha256"],
              "elapsed_s": finish["duration_s"], "process_peak_rss_bytes": finish["process_peak_rss_bytes"],
              "process_cpu_seconds": finish["process_user_s"] + finish["process_system_s"]}
    if finish["status"]:
        result["error"] = finish["stderr"].strip()
        return result
    complete, = sections["complete"]
    fixture, = sections["fixture"]
    result["file_sizes_bytes"] = complete["file_sizes_bytes"]
    result["mode"] = fixture["mode"]
    timings = {r["operation"]: r for r in sections["timing"]}
    outcomes = {r["plan"]: r for r in sections.get("read_outcomes", [])}
    plans = {}
    for name in timings.keys() | outcomes.keys():
        row = timings.get(name)
        samples = row["samples"] if row else 0
        plan = {"successes": samples}
        target = P95_TARGET_MS.get(name, 30 if name.endswith("/hybrid") else None)
        if row:
            if samples != len(row["samples_ns"]) or row["elapsed_ns"] != sum(row["samples_ns"]):
                raise ValueError(f"timing sample count or duration mismatch in {case}/{name}")
            plan.update({f"p{p}_ms": row[f"p{p}_us"]/1000 for p in (50,95,99)})
            if name.endswith("_ingest") or name == "hot_edge_update":
                plan.update(mutations=row["units"],
                            durable_mutations_per_service_second=row["units"]*1e9/row["elapsed_ns"])
        if name in outcomes:
            obs = outcomes[name]
            rejected = obs["budget_or_admission_rejections"]
            if obs["successful"] != samples or obs["offered"] != samples + rejected:
                raise ValueError(f"read accounting mismatch in {case}/{name}")
            if len(obs["samples_visited_nodes_examined_edges_returned"]) != samples:
                raise ValueError(f"missing plan work observations in {case}/{name}")
            plan.update(offered=obs["offered"], refused=rejected)
        if target:
            plan.update(p95_target_ms=target, passed=bool(
                samples and plan["p95_ms"] < target and plan.get("refused", 0) == 0))
        plans[name] = plan
    result["plans"] = plans
    if "native_counters" in sections:
        observed = {r["phase"]: r for r in sections["native_counters"]}
        start, end = observed["start"], observed["complete"]
        fields = ["data_write_bytes","appended_wal_bytes","logical_wal_bytes","commit_sync_ns",
                  "coordinator_busy_ns","barriers","checkpoint_count"]
        io = {key: end[key]-start[key] for key in fields}
        elapsed = end["elapsed_ns"] - start["elapsed_ns"]
        io["coordinator_busy_pct"] = 100*io["coordinator_busy_ns"]/elapsed
        io["barrier_sync_pct"] = 100*io["commit_sync_ns"]/elapsed
        io["bytes"] = io["appended_wal_bytes"] + io["data_write_bytes"]
        result["native"] = io
    else:
        sqlite, = sections["sqlite_counters"]
        io = sqlite["io"]
        result["sqlite"] = {"xsync": dict(zip(io["columns"], io["total"], strict=True)),
                            "xwrite_bytes": dict(zip(io["classes"],io["successful_xwrite_bytes_by_class"],strict=True))}
    if "scale" in sections:
        scale, = sections["scale"]
        result.update({key: scale[key] for key in ("nodes","edges","hub_out_degree","input_mutation_bytes")})
        if "native_counters" in sections:
            ingest = observed["after_ingest"]
            written = sum(ingest[k]-start[k] for k in ("data_write_bytes", "appended_wal_bytes"))
        else:
            ingest, = sections["sqlite_ingest_counters"]
            written = sum(ingest["io"]["successful_xwrite_bytes_by_class"])
        result["ingest_backend_bytes"] = written
        result["ingest_backend_bytes_per_input_mutation_byte"] = written / scale["input_mutation_bytes"]
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("captures", nargs="+", type=Path)
    for path in parser.parse_args().captures:
        for env, case, data in load(path):
            print(json.dumps(summarize(env, case, data), sort_keys=True))


if __name__ == "__main__":
    main()
