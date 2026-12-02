"""Reconcile paired workload requests and identify recorded permit holders at refusals."""

import argparse
from collections import Counter, defaultdict, deque
from dataclasses import dataclass
import json
from pathlib import Path
import sys


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "phase15_1"))
from summarize import digest, rows, stats


POOLS = {1: "foreground", 2: "maintenance", 3: "context"}
WORK = {
    1: "legacy_memory", 2: "memory_recall", 3: "memory_inspect", 4: "memory_list", 5: "memory_history",
    6: "document_records", 7: "document_aggregate", 8: "native_index_verify", 9: "native_index_scan",
    10: "graph_get_node", 11: "graph_get_edge", 12: "graph_node_history", 13: "graph_edge_history",
    14: "graph_resolve", 15: "graph_resolve_evidence", 16: "graph_identity_audit", 17: "graph_find_nodes",
    18: "graph_detect_duplicates", 19: "graph_neighbors", 20: "graph_traverse", 21: "graph_match_pattern",
    22: "graph_shortest_path", 23: "graph_current_preferences", 24: "graph_rank_entities",
    25: "graph_rank_edges", 26: "graph_vector_expand", 27: "graph_product_context",
    30: "search_status", 31: "search_vector", 32: "search_lexical", 33: "search_hybrid",
    34: "search_get_vector", 35: "search_query", 36: "search_hnsw",
    40: "context_identifier", 41: "context_structured", 42: "context_lexical",
    43: "context_vector", 44: "context_hybrid", 45: "context_graph",
    50: "search_rebuild", 51: "search_verify", 52: "search_release", 53: "memory_purge_expired",
    54: "memory_reindex", 55: "native_model_node", 56: "native_model_edge", 57: "native_model_traverse",
    58: "native_model_embedding", 59: "native_model_nearest", 60: "memory_consolidation",
    61: "memory_projection",
}
STAGES = ("spawn_submit", "spawn_start", "worker_submit", "worker_start", "worker_end", "worker_refused")
GROUP = ("case", "repeat", "arm", "slot")


@dataclass(frozen=True)
class Event:
    time_ns: int
    pool: int
    order: int
    action: int
    work: int
    available: int
    capacity: int
    permit_id: int
    request: tuple

    @property
    def lease(self):
        return self.pool, self.permit_id


def write(path, value):
    with path.open("x") as stream:
        json.dump(value, stream, indent=2, sort_keys=True)
        stream.write("\n")


def identity(row):
    return tuple(row[field] for field in GROUP)


def request_info(row):
    return {field: row.get(field) for field in (*GROUP, "tenant", "lane", "serial", "operation", "suboperation",
                                                "status", "reason")}


def integers(value, size):
    return isinstance(value, list) and len(value) == size and all(type(item) is int and item >= 0 for item in value)


def snapshot(row):
    trace = row.get("trace")
    header = (trace.get("origin_unix_ns"), trace.get("in_flight")) if isinstance(trace, dict) else ()
    if (not integers(list(header), 2) or not isinstance(trace.get("lost"), bool)
            or not isinstance(trace.get("events"), list) or not isinstance(trace.get("stages"), list)):
        raise ValueError("missing or malformed permit header")
    origin, in_flight = header
    events, stages = [], []
    for event in trace["events"]:
        if not integers(event, 8):
            raise ValueError("malformed permit event")
        offset, pool, order, action, work, available, capacity, permit_id = event
        if (pool not in POOLS or action not in (1, 2, 3) or available > capacity or order == 0
                or (action == 1 and permit_id != order) or (action == 2 and permit_id != 0)
                or (action == 3 and not 0 < permit_id < order)):
            raise ValueError("invalid permit event values")
        events.append(Event(origin + offset, pool, order, action, work, available, capacity, permit_id, identity(row)))
    for stage in trace["stages"]:
        if not integers(stage, 4):
            raise ValueError("malformed worker stage")
        offset, pool, permit_id, kind = stage
        if pool not in POOLS or not permit_id or kind >= len(STAGES):
            raise ValueError("invalid worker stage values")
        stages.append(((pool, permit_id), origin + offset, kind))
    return events, stages, trace["lost"], in_flight


def paired_requests(config, by_id, problems):
    expected = {(case, repeat, arm, slot) for case in config["cases"] for repeat in range(1, config["repeats"] + 1)
                for slot in range(config["width"]) for arm in ("paced", "burst")}
    missing, unexpected = expected - by_id.keys(), by_id.keys() - expected
    if missing or unexpected:
        problems.append({"missing_requests": sorted(missing), "unexpected_requests": sorted(unexpected)})
    for case, repeat, arm, slot in sorted(expected & by_id.keys()):
        if arm != "paced":
            continue
        peer = by_id.get((case, repeat, "burst", slot))
        control = by_id[(case, repeat, arm, slot)]
        if peer and any(control[field] != peer[field] for field in ("request_sha256", "tenant", "lane", "serial")):
            problems.append({"unmatched_request": [case, repeat, slot]})


def wave_summary(requests, key, rate, problems):
    case, repeat, arm = key
    by_slot = sorted(requests, key=lambda row: row["slot"])
    sent = [row["send_started_ns"] for row in by_slot if "send_started_ns" in row]
    arrived = [row["arrival_unix_ns"] for row in by_slot if "arrival_unix_ns" in row]
    origins = {row["scheduled_ns"] - row["slot"] * 1_000_000_000 // rate for row in by_slot}
    releases = {row.get("gate_released_ns") for row in by_slot}
    if arm == "paced" and (len(origins) != 1 or releases != {None}):
        problems.append({"invalid_paced_schedule": key})
    if arm == "burst" and (len(releases) != 1 or None in releases or len(sent) != len(by_slot)
                           or any(row.get("gate_ready_ns", row["gate_released_ns"] + 1) > row["gate_released_ns"]
                                  or row["send_started_ns"] < row["gate_released_ns"] for row in by_slot)):
        problems.append({"invalid_burst_gate": key})
    return {"case": case, "repeat": repeat, "arm": arm, "requests": len(by_slot),
            "client_send_spread_ms": (max(sent) - min(sent)) / 1e6 if sent else None,
            "server_arrivals": len(arrived),
            "server_arrival_spread_ms": (max(arrived) - min(arrived)) / 1e6 if arrived else None,
            "dispatch_lateness_ms": stats([row["dispatched_ns"] - row["scheduled_ns"] for row in by_slot], 1e6),
            "statuses": dict(Counter(row["status"] for row in by_slot))}


def stage_durations(stages):
    waits = defaultdict(deque)
    lengths = defaultdict(list)
    for at, stage in sorted(stages):
        if stage in (0, 2, 3):
            waits[stage].append(at)
        if stage == 5 and waits[2]:
            waits[2].popleft()
        predecessor = {1: (0, "spawn_queue"), 3: (2, "worker_queue"), 4: (3, "worker_service")}.get(stage)
        if predecessor and waits[predecessor[0]]:
            lengths[predecessor[1]].append(at - waits[predecessor[0]].popleft())
    return lengths


def load_capture(raw, mixed_operations):
    captured = list(rows(raw))
    if mixed_operations is None:
        config, = (row for row in captured if row["kind"] == "configuration")
        return config, [row for row in captured if row["kind"] == "request"]
    metadata = [row for row in rows(mixed_operations) if row["kind"] in ("configuration", "window_start")]
    config, = (row for row in metadata if row["kind"] == "configuration")
    windows = [row for row in metadata if row["kind"] == "window_start"]
    requests = []
    for slot, row in enumerate(captured):
        if row["kind"] != "http":
            continue
        lane, serial = row["workflow"]
        if lane == "maintenance":
            submitted = row["client_submitted_ns"]
            arm = next((window["window"] for window in windows
                        if window["start_ns"] <= submitted < window["end_ns"]), "outside_window")
        else:
            arm = next((window["window"] for window in windows
                        if window["first_sequence"] <= serial < window["first_sequence"] + window["offered"]),
                       "outside_window")
        requests.append({**row, "case": "mixed_service", "repeat": 1, "arm": arm, "slot": slot,
                         "serial": serial, "lane": lane, "trace": row.get("permit_trace")})
    return {**config, "operations_sha256": digest(mixed_operations)}, requests


def analyze(raw, mixed_operations=None):
    config, requests = load_capture(raw, mixed_operations)
    problems, trace_limits, header_counts = [], [], defaultdict(Counter)
    by_id, grouped, events, stages = {}, defaultdict(list), defaultdict(list), defaultdict(list)
    worker_refused = defaultdict(list)
    for row in requests:
        key = identity(row)
        if key in by_id:
            problems.append({"duplicate_request": key})
        by_id[key] = row
        grouped[key[:3]].append(row)
        header_counts[row["arm"]]["requests"] += 1
        if mixed_operations is None and row["status"] not in ("ok", "OVERLOADED"):
            problems.append({"unexpected_status": row["status"], "request": key})
        if row.get("trace_header_error"):
            problems.append({"header_error": row["trace_header_error"], "request": key})
        if mixed_operations is not None and row["trace"] is None:
            header_counts[row["arm"]]["missing_trace"] += 1
            if row["status"] == "ok":
                header_counts[row["arm"]]["successful_requests_missing_trace"] += 1
            trace_limits.append({"request": key, "missing_trace_status": row["status"]})
            continue
        try:
            transitions, milestones, lost, in_flight = snapshot(row)
        except ValueError as error:
            problems.append({"invalid_trace": str(error), "request": key})
            continue
        header_counts[row["arm"]]["traced"] += 1
        if lost or in_flight:
            trace_limits.append({"request": key, "lost": lost, "in_flight_at_response": in_flight})
        for event in transitions:
            events[event.pool].append(event)
        for lease, at, stage in milestones:
            stages[lease].append((at, stage))
            if stage == 5:
                worker_refused[key].append({"pool": POOLS[lease[0]], "permit_id": lease[1], "time_unix_ns": at})
    for arm, counts in header_counts.items():
        if counts["successful_requests_missing_trace"]:
            problems.append({"successful_requests_missing_trace": counts["successful_requests_missing_trace"], "arm": arm})
    if not any(counts["traced"] for counts in header_counts.values()):
        problems.append({"no_permit_trace_headers": True})
    waves = []
    if mixed_operations is None:
        paired_requests(config, by_id, problems)
        waves = [wave_summary(group, key, config["pace_requests_per_second"], problems)
                 for key, group in sorted(grouped.items())]

    durations = defaultdict(lambda: defaultdict(list))
    transitions_by_arm, rejected, active_high_water = defaultdict(Counter), [], defaultdict(int)
    for pool, timeline in sorted(events.items()):
        holds = {event.lease: event for event in timeline if event.action == 1}
        releases = {event.lease: event for event in timeline if event.action == 3}
        positions, active = set(), {}
        for event in sorted(timeline, key=lambda entry: entry.order):
            if event.order in positions:
                problems.append({"duplicate_pool_order": event.order, "pool": POOLS[pool]})
            positions.add(event.order)
            arm, pool_name = event.request[2], POOLS[pool]
            work_name = WORK.get(event.work, f"work_{event.work}")
            transitions_by_arm[arm][f"{pool_name}.{('acquire', 'reject', 'release')[event.action - 1]}"] += 1
            category = f"{arm}.{pool_name}.{work_name}"
            if event.action == 1 and event.lease in releases:
                release = releases[event.lease]
                if release.request != event.request or release.work != event.work or release.time_ns < event.time_ns:
                    problems.append({"inconsistent_lease": event.lease})
                    continue
                durations[category]["permit_held"].append(release.time_ns - event.time_ns)
                for segment, samples in stage_durations(stages[event.lease]).items():
                    durations[category][segment].extend(samples)
                active[event.lease] = event
                active_high_water[f"{arm}.{pool_name}"] = max(active_high_water[f"{arm}.{pool_name}"], len(active))
            if event.action == 3:
                active.pop(event.lease, None)
                if event.lease not in holds:
                    trace_limits.append({"request": event.request, "release_without_acquire": event.lease})
            if event.action != 2:
                continue
            known = []
            for holder in active.values():
                last_stage = max(((at, stage) for at, stage in stages[holder.lease] if at <= event.time_ns), default=None)
                known.append({"request": request_info(by_id[holder.request]), "permit_id": holder.permit_id,
                              "work": WORK.get(holder.work, f"work_{holder.work}"),
                              "age_ms_approx": (event.time_ns - holder.time_ns) / 1e6,
                              "last_stage_approx": STAGES[last_stage[1]] if last_stage else None})
            rejected.append({"request": request_info(by_id[event.request]), "pool": pool_name, "work": work_name,
                             "order": event.order, "time_unix_ns": event.time_ns, "available": event.available,
                             "capacity": event.capacity, "known_holders": known,
                             "available_plus_known": event.available + len(known),
                             "unidentified_at_availability_observation_lower_bound":
                                 max(0, event.capacity - event.available - len(known))})

    rejected_ids = {identity(entry["request"]) for entry in rejected}
    return {"configuration": config, "raw_sha256": digest(raw), "valid_capture": not problems,
            "problems": problems, "trace_limits": trace_limits, "header_counts_by_arm": header_counts, "waves": waves,
            "transitions_by_arm": transitions_by_arm, "closed_hold_peak_by_arm_pool": active_high_water,
            "rejected_events": rejected,
            "overloaded_requests_without_recorded_permit_reject": [
                 {**request_info(row), "recorded_worker_refusals": worker_refused.get(identity(row), [])} for row in requests
                 if row["status"] == "OVERLOADED" and identity(row) not in rejected_ids],
            "durations_ms": {key: {segment: {"samples": len(samples), "quantiles": stats(samples, 1e6)}
                                   for segment, samples in values.items()} for key, values in durations.items()},
            "ordering": "Holders require a recorded acquisition and later release in the same pool's transition order. "
                        "Cross-request ages and stage positions use shared wall anchors and are approximate. "
                        "Untraced work and incomplete responses can leave occupants unidentified. "
                        "Availability is sampled immediately after the transition and can reflect concurrent untraced work."}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw", type=Path, help="private benchmark requests.jsonl or mixed HTTP JSONL")
    parser.add_argument("--mixed-operations", type=Path, help="operations.jsonl for the matching 60-workflow/s capture")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    report = analyze(args.raw, args.mixed_operations)
    write(args.output, report)
    sys.exit(int(not report["valid_capture"]))


if __name__ == "__main__":
    main()
