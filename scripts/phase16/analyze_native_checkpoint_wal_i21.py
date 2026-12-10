#!/usr/bin/env python3
"""Correlate Native checkpoint phases, WAL barriers and HTTP writer waits."""

import argparse
from collections import Counter, defaultdict
import json
import math
from pathlib import Path

from analyze_native_writeback_i17 import stats, summarize_fields
from analyze_native_writes_i16 import ByStart, Intervals, load_rows, parse_timing


NANOSECONDS = 1_000_000_000
TARGET_NS = 50_000_000
# The HTTP Server-Timing duration is rounded to a microsecond.
TIMING_TOLERANCE_NS = 1_000
EMPTY_INTERVALS = Intervals([])
EMPTY_INDEX = ByStart([])


def valid_span(start, end):
    return (start, end) if start is not None and end is not None and start < end else None


def timed_span(start, duration):
    return valid_span(start, start + duration) if start is not None else None


def as_intervals(spans):
    return Intervals({"started_ns": span[0], "finished_ns": span[1]} for span in spans if span is not None)


def checkpoint_phases(event):
    detail = event.get("checkpoint_detail") or {}
    dirty = detail.get("dirty_flush") or {}
    return {
        "preparation": valid_span(detail.get("preparation_started_ns"), detail.get("preparation_finished_ns")),
        "dirty_flush": timed_span(dirty.get("started_ns"), dirty.get("elapsed_ns", 0)),
        "worker": valid_span(detail.get("worker_started_ns"), detail.get("worker_finished_ns")),
        "data_sync": timed_span(detail.get("data_sync_started_ns"), event["data_sync_ns"]),
        "metadata_write": timed_span(detail.get("metadata_write_started_ns"), detail.get("metadata_write_ns", 0)),
        "metadata_sync": timed_span(detail.get("metadata_sync_started_ns"), event["metadata_sync_ns"]),
        "completion": valid_span(detail.get("completion_started_ns"), event["finished_ns"]),
        "publication": valid_span(detail.get("publication_started_ns"), detail.get("publication_finished_ns")),
    }


def checkpoint_indices(checkpoints):
    by_shard = defaultdict(list)
    barriers = []
    for event in checkpoints:
        phases = checkpoint_phases(event)
        shard = event["shard"]
        for phase, span in phases.items():
            if span is not None:
                by_shard[shard, phase].append(span)
        barriers.extend((phases["data_sync"], phases["metadata_sync"]))
        if event["operation"] == "foreground_checkpoint":
            by_shard[shard, "foreground_work"].append((event["started_ns"], event["finished_ns"]))
        else:
            for stage in ("preparation", "completion"):
                if phases[stage] is not None:
                    by_shard[shard, "foreground_work"].append(phases[stage])
    have_phases = not checkpoints or any(event.get("checkpoint_detail") for event in checkpoints)
    return by_shard, as_intervals(barriers) if have_phases else None


def checkpoint_metrics(event):
    phases = checkpoint_phases(event)
    detail = event.get("checkpoint_detail") or {}
    dirty = detail.get("dirty_flush") or {}
    result = {
        "elapsed_ns": event["finished_ns"] - event["started_ns"],
        "data_sync_ns": event["data_sync_ns"],
        "metadata_sync_ns": event["metadata_sync_ns"],
        "wal_reset_ns": event["wal_reset_ns"],
    }
    for phase, span in phases.items():
        if span is not None:
            result[f"{phase}_ns"] = span[1] - span[0]
    for field in ("release_ns", "allocator_ns", "freelist_ns", "metadata_write_ns"):
        if field in detail:
            result[field] = detail[field]
    for field in ("pages", "positioned_writes", "positioned_write_ns", "max_positioned_write_ns",
                  "cache_lock_wait_ns", "cache_lock_held_ns"):
        if field in dirty:
            result[f"dirty_flush_{field}"] = dirty[field]
    return result


def wal_metrics(record):
    return {
        "members": len(record["members"]),
        "bytes": record["bytes"],
        "formation_ns": record["formed_ns"] - record["received_ns"],
        "before_framing_ns": record["framing_started_ns"] - record["formed_ns"],
        "framing_ns": record["append_started_ns"] - record["framing_started_ns"],
        "append_ns": record["sync_started_ns"] - record["append_started_ns"],
        "physical_sync_ns": record["sync_finished_ns"] - record["sync_started_ns"],
        "after_sync_ns": record["finished_ns"] - record["sync_finished_ns"],
        "rotation_ns": record["rotation_ns"],
        "reclaim_ns": record["reclaim_ns"],
    }


def wal_sync_by_start_state(groups, checkpoint_indices, checkpoints):
    names = ("preparation", "data_sync", "metadata_sync")
    phases = {name: as_intervals(span for (_, phase), spans in checkpoint_indices.items()
                                if phase == name for span in spans) for name in names}
    unknown = Intervals(event for event in checkpoints if not event.get("checkpoint_detail"))
    by_state = defaultdict(list)
    for group in groups:
        start, end = group["sync_started_ns"], group["sync_finished_ns"]
        active = [name for name, index in phases.items() if index.overlap(start, start + 1)]
        if unknown.overlap(start, start + 1):
            active.append("checkpoint_timestamps_unavailable")
        by_state["+".join(active) or "neither_preparation_nor_sync"].append(end - start)
    return {state: stats(values) for state, values in sorted(by_state.items())}


def wal_window_time(groups, started, start, stop):
    # The coordinator serializes these intervals. Rotation calls lie within
    # before_framing and are also reported as a separate inclusive measure.
    phase_bounds = {
        "group_formation": ("received_ns", "formed_ns"),
        "before_framing": ("formed_ns", "framing_started_ns"),
        "framing": ("framing_started_ns", "append_started_ns"),
        "append": ("append_started_ns", "sync_started_ns"),
        "physical_sync": ("sync_started_ns", "sync_finished_ns"),
        "after_sync": ("sync_finished_ns", "finished_ns"),
    }
    window_ns = stop - start
    elapsed = {phase: Intervals(groups, left, right).overlap(start, stop)
               for phase, (left, right) in phase_bounds.items()}
    rotation_ns = sum(event["rotation_ns"] for event in started)
    return {
        "window_ns": window_ns,
        "phase_wall_ns": elapsed,
        "phase_fraction_of_window": {phase: total / window_ns for phase, total in elapsed.items()},
        "rotation_ns_in_started_groups": rotation_ns,
        "rotation_fraction_of_window_in_started_groups": rotation_ns / window_ns,
        "reclaim_ns_in_started_groups": sum(event["reclaim_ns"] for event in started),
        "group_widths": dict(sorted(Counter(len(event["members"]) for event in started).items())),
        "transactions_per_group": stats(sum(member["transactions"] for member in event["members"])
                                        for event in started),
    }


def join_wal(timing, row, commit, members, syncs, checkpoint_barriers):
    wal_start, wal_end = commit["wal_started_ns"], commit["wal_finished_ns"]
    row["commit_wal_inclusive_ns"] = wal_end - wal_start
    for field in ("prepare_ns", "stage_ns", "serialize_ns", "checkpoint_wait_ns", "writeback_ns", "publish_ns"):
        row[f"commit_{field}"] = commit[field]
    matches = [member for member in members.between(wal_start, wal_end)
               if member["group"]["sync_finished_ns"] <= wal_end]
    if len(matches) != 1:
        timing["wal_join"] = "ambiguous" if matches else "missing"
        return
    member, = matches
    record = member["group"]
    queued, formed = member["queued_ns"], record["formed_ns"]
    sync_start, sync_end = record["sync_started_ns"], record["sync_finished_ns"]
    row.update({f"wal_{field}": value for field, value in wal_metrics(record).items() if field.endswith("_ns")})
    row.update(
        wal_envelope_prepare_ns=member["prepare_ns"],
        wal_member_queue_ns=formed - queued,
        wal_member_wait_before_group_receive_ns=max(0, record["received_ns"] - queued),
        wal_member_wait_in_group_formation_ns=formed - max(queued, record["received_ns"]),
        wal_queue_overlapping_earlier_physical_sync_ns=syncs.overlap(queued, formed),
        wal_member_after_sync_ns=wal_end - sync_end,
    )
    if checkpoint_barriers is not None:
        row.update(wal_queue_overlapping_any_checkpoint_barrier_ns=checkpoint_barriers.overlap(queued, formed),
                   wal_sync_overlapping_any_checkpoint_barrier_ns=checkpoint_barriers.overlap(sync_start, sync_end))
    timing["wal_join"] = "matched"
    timing["wal"] = {"queued_ns": queued, "formed_ns": formed, "sync_started_ns": sync_start,
                     "sync_finished_ns": sync_end, "member_count": len(record["members"])}


def request_timing(request, shard, origin, commits, members, intervals, syncs, barriers):
    due, sent, done = (request[key] for key in ("due_active_ns", "sent_active_ns", "done_active_ns"))
    issued = request.get("issued_active_ns")
    times = {"end_to_end_ns": done - due, "pre_dispatch_ns": sent - due, "post_dispatch_ns": done - sent}
    if issued is not None and due <= issued <= sent:
        times.update(generator_lateness_ns=issued - due, client_queue_ns=sent - issued)
    record = {"request": int(request["request"]), "shard": shard, "due_active_ns": due,
              "writer_span": "missing", "group_join": "unavailable", "wal_join": "unavailable", "times": times}
    durations, offsets = parse_timing(request.get("server_timing") or "")
    if not {"arrival", "writer_enqueued", "writer_started"} <= offsets.keys() or "writer_service" not in durations:
        return record
    arrived, enqueued, began = (origin + offsets[key] for key in ("arrival", "writer_enqueued", "writer_started"))
    finished = began + durations["writer_service"]
    if not due <= sent <= arrived <= enqueued <= began <= done or not began <= finished <= done + TIMING_TOLERANCE_NS:
        record["writer_span"] = "invalid_order"
        return record
    record.update(writer_span="valid", writer_enqueued_ns=enqueued, writer_started_ns=began)
    times.update(client_send_to_arrival_ns=arrived - sent, server_before_writer_ns=enqueued - arrived,
                 writer_queue_ns=began - enqueued, writer_service_ns=finished - began,
                 after_writer_ns=max(0, done - finished),
                 writer_queue_overlapping_earlier_physical_sync_ns=syncs.overlap(enqueued, began))
    if barriers is not None:
        times.update(writer_queue_overlapping_any_checkpoint_barrier_ns=barriers.overlap(enqueued, began),
                     writer_service_overlapping_any_checkpoint_barrier_ns=barriers.overlap(began, finished))
    for phase in ("foreground_work", "preparation", "dirty_flush", "completion", "wal_submission",
                  "checkpoint_or_wal_submission"):
        index = intervals.get((shard, phase))
        if index is not None:
            times[f"writer_queue_overlapping_shard_{phase}_ns"] = index.overlap(enqueued, began)
    matches = [group for group in commits.between(began, finished + TIMING_TOLERANCE_NS)
               if group["finished_ns"] <= finished + TIMING_TOLERANCE_NS]
    if len(matches) != 1:
        record["group_join"] = "ambiguous" if matches else "missing"
        return record
    commit, = matches
    record.update(group_join="matched", commit_first_sequence=commit["first_sequence"])
    join_wal(record, times, commit, members, syncs, barriers)
    return record


def cohort(rows):
    return {
        "requests": len(rows),
        **{field: dict(Counter(row[field] for row in rows)) for field in ("writer_span", "group_join", "wal_join")},
        "time_metrics": summarize_fields(row["times"] for row in rows),
    }


def largest_checkpoints(checkpoints, syncs):
    def describe(event):
        phases = checkpoint_phases(event)
        return {
            "shard": event["shard"], "operation": event["operation"], "started_ns": event["started_ns"],
            "finished_ns": event["finished_ns"], "forced": event["forced"], "succeeded": event["succeeded"],
            "metrics": checkpoint_metrics(event), "detail": event.get("checkpoint_detail"),
            "phase_overlap_with_wal_physical_sync_ns": {phase: syncs.overlap(*span)
                                                        for phase, span in phases.items() if span is not None},
        }

    out = {}
    for key in ("preparation_ns", "data_sync_ns", "metadata_sync_ns", "completion_ns"):
        ranked = sorted(checkpoints, key=lambda event: -checkpoint_metrics(event).get(key, 0))
        out[key] = [describe(event) for event in ranked[:10] if checkpoint_metrics(event).get(key, 0) > 0]
    return out


def summarize(summary, native, http):
    from capacity import coordinates

    if not native or native[-1]["kind"] != "end":
        raise ValueError("incomplete Native trace")
    start, origin = summary["start_active_ns"], summary["http_origin_active_ns"]
    stop = start + summary["duration_s"] * NANOSECONDS
    commits = defaultdict(list)
    members = defaultdict(list)
    checkpoints, wal = [], []
    for event in native[:-1]:
        kind = event["kind"]
        if kind == "commit":
            commits[event["shard"]].append(event)
        elif kind == "wal":
            wal.append(event)
            for member in event["members"]:
                members[member["shard"]].append(dict(member, group=event))
        elif kind == "maintenance":
            if event["operation"] != "idle_writeback":
                checkpoints.append(event)
        else:
            raise ValueError(f"unrecognized Native record {kind}")
    commit_index = {shard: ByStart(rows) for shard, rows in commits.items()}
    member_index = {shard: ByStart(rows, "queued_ns") for shard, rows in members.items()}
    phases, barriers = checkpoint_indices(checkpoints)
    for shard, rows in commits.items():
        spans = [(row["wal_started_ns"], row["wal_finished_ns"]) for row in rows]
        phases[shard, "wal_submission"] = spans
        foreground = phases.get((shard, "foreground_work"))
        if foreground:
            phases[shard, "checkpoint_or_wal_submission"] = [*spans, *foreground]
    intervals = {key: as_intervals(spans) for key, spans in phases.items()}
    syncs = Intervals(wal, "sync_started_ns", "sync_finished_ns")
    all_requests = []
    http_outcomes = Counter()
    for request in http:
        http_outcomes[request["outcome"]] += 1
        if request["outcome"] != "OK":
            continue
        due = request["due_active_ns"]
        if not start <= due < stop or not due <= request["done_active_ns"] <= stop:
            continue
        request_id = int(request["request"])
        shard = 1 if summary["shards"] == 1 else coordinates(request_id)[0] + 1
        all_requests.append(request_timing(request, shard, origin, commit_index.get(shard, EMPTY_INDEX),
                                           member_index.get(shard, EMPTY_INDEX), intervals, syncs, barriers))
    if not all_requests:
        raise ValueError("trace has no successful in-window writes")
    ranked = sorted(all_requests, key=lambda row: (-row["times"]["end_to_end_ns"], row["request"]))
    over_target = [row for row in ranked if row["times"]["end_to_end_ns"] >= TARGET_NS]
    checkpoints_in_window = [event for event in checkpoints if start <= event["started_ns"] < stop]
    wal_in_window = [event for event in wal if start <= event["formed_ns"] < stop]
    sync_in_window = [event for event in wal if start <= event["sync_started_ns"] < stop]
    wal_ranked = sorted(wal_in_window, key=lambda event: event["sync_started_ns"] - event["sync_finished_ns"])
    windows = defaultdict(list)
    for row in all_requests:
        windows[(row["due_active_ns"] - start) // (10 * NANOSECONDS)].append(row)
    return {
        "start_active_ns": start,
        "duration_s": summary["duration_s"],
        "write_p99_target_ns": TARGET_NS,
        "clock_qualified": summary["clock_qualified"],
        "native_trace_dropped": native[-1]["dropped"],
        "http_trace_omitted": summary.get("write_trace_omitted"),
        "traced_http_outcomes": dict(http_outcomes),
        "coverage_and_latency": cohort(all_requests),
        "top_one_percent": cohort(ranked[:math.ceil(len(ranked) / 100)]),
        "at_least_50_ms": cohort(over_target),
        "missed_ten_second_windows": [
            {"start_s": index * 10, "end_s": min((index + 1) * 10, summary["duration_s"]),
             "write_p99_ns": latency["p99"], "tail_at_least_50_ms": cohort([
                 row for row in rows if row["times"]["end_to_end_ns"] >= TARGET_NS
             ])}
            for index, rows in sorted(windows.items())
            if (latency := stats(row["times"]["end_to_end_ns"] for row in rows))["p99"] >= TARGET_NS
        ],
        "checkpoint_operations": dict(Counter(event["operation"] for event in checkpoints_in_window)),
        "checkpoint_outcomes": dict(Counter("succeeded" if event["succeeded"] else "failed"
                                             for event in checkpoints_in_window)),
        "checkpoints_with_phase_timestamps": sum(bool(event.get("checkpoint_detail")) for event in checkpoints_in_window),
        "checkpoint_metrics": summarize_fields(checkpoint_metrics(event) for event in checkpoints_in_window),
        "largest_checkpoint_phases": largest_checkpoints(checkpoints_in_window, syncs),
        "wal_metrics": summarize_fields(wal_metrics(event) for event in wal_in_window),
        "wal_window_time": wal_window_time(wal, wal_in_window, start, stop),
        "wal_sync_by_checkpoint_state_at_sync_start": wal_sync_by_start_state(sync_in_window, phases, checkpoints),
        "domain_physical_sync_wall_ns": syncs.overlap(start, stop),
        "checkpoint_barrier_wall_ns": barriers.overlap(start, stop) if barriers is not None else None,
        "largest_wal_physical_syncs": [
            {"sync_started_ns": event["sync_started_ns"], "sync_finished_ns": event["sync_finished_ns"],
             "members": [member["shard"] for member in event["members"]], "metrics": wal_metrics(event),
             "overlapping_any_checkpoint_barrier_ns": barriers.overlap(event["sync_started_ns"], event["sync_finished_ns"])
             if barriers is not None else None}
            for event in wal_ranked[:10]
        ],
        "largest_writes": ranked[:10],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("prefix", type=Path)
    prefix = parser.parse_args().prefix
    summary = json.loads(prefix.with_suffix(".json").read_text())
    native = load_rows(prefix.with_suffix(".native-trace.jsonl"))
    http = load_rows(prefix.with_suffix(".http-trace.jsonl"))
    print(json.dumps(summarize(summary, native, http), indent=2))


if __name__ == "__main__":
    main()
