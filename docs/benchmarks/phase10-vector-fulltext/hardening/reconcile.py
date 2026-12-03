"""Summarize the bounded graph rejection counts and verify actual replay totals."""
import hashlib
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
classes = ("document", "outgoing", "property", "replay")
for run in map(json.loads, (HERE / "semantic-runs.jsonl").read_text().splitlines()):
    backend = run["argv"][1]
    capture = HERE / f"{backend}-60s.jsonl"
    assert run["exit"] == 0 and hashlib.sha256(capture.read_bytes()).hexdigest() == run["raw_sha256"]
    config, result, check = map(json.loads, capture.read_text().splitlines())
    reasons = {}
    events = observed = samples = 0
    for scope in check["operations_by_scope"]:
        assert scope["replay_error"] is None
        events += 32 * scope["commits"]
        observed += scope["live_replayed_events"] + scope["replayed_after_reopen"]
        samples += len(scope["first_32_rejections"])
        for code, counts in scope["graph_rejections_document_outgoing_property_replay"].items():
            totals = reasons.setdefault(code, dict.fromkeys(classes, 0))
            for key, count in zip(classes, counts, strict=True):
                totals[key] += count
    read = result["result"]["read"]
    write = result["result"]["write"]
    assert events == observed and check["all_acknowledged_events_accounted"]
    assert read["worker_errors"] == sum(sum(counts.values()) for counts in reasons.values())
    print(json.dumps(dict(backend=backend, seconds=config["requested_seconds"], reasons=reasons, samples=samples,
        read_offered=read["offered"], read_completed=read["completed"], read_worker_errors=read["worker_errors"],
        write_offered=write["offered"], write_completed=write["completed"], write_worker_errors=write["worker_errors"],
        read_p99_ms=read["scheduled_to_completion"]["p99_us"]/1000, write_p99_ms=write["scheduled_to_completion"]["p99_us"]/1000,
        recovered_events=events, scopes=len(check["operations_by_scope"])),sort_keys=True))
