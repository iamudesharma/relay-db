"""Validate frozen captures and emit one reconciled result per completed case."""
import argparse
import hashlib
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parents[2] / "scripts"), str(HERE.with_name("phase8-5-native"))]
from report_phase84 import capture
import memory


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("captures", nargs="+", type=Path)
    parser.add_argument("--expect-executable", type=Path,
                        help="explicit executable for a separately recorded regression candidate")
    args = parser.parse_args()
    expected = "e320bf23046f63752f1c83d9a8e0906f4efe8a214784dcce85a44158085b43c4"
    if args.expect_executable:
        with args.expect_executable.open("rb") as artifact:
            expected = hashlib.file_digest(artifact, "sha256").hexdigest()
    for path in args.captures:
        header, rows, failures = capture(path)
        if failures or len(rows) != header["expected_cases"]:
            raise ValueError(f"{path.name}: {len(rows)} of {header['expected_cases']} cases, {len(failures)} failures")
        for row in rows:
            v = row["result"]
            if header["binary_sha256"] != expected:
                raise ValueError("unexpected executable fingerprint")
            if v["read_diagnostics"]["read_queue_per_shard"] != 64 or v["seed"] != 7204:
                raise ValueError("unexpected harness configuration")
            output = {"file":path.name, "engine":row["configuration"]["name"], "trial":row["trial"],
                      "seconds":v["seconds"], "binary_sha256":header["binary_sha256"]}
            for lane in ("read", "write"):
                o = v[lane]
                output[lane] = {k:o[k] for k in ("offered","completed","completed_in_window","completed_during_drain",
                             "queue_refused","scheduler_expired","worker_errors")}
                output[lane].update({k+"_p99_ms":o[k]["p99_us"]/1000
                                     for k in ("scheduled_to_completion","queue_wait","service","generator_lag")})
            w = v["write"]
            output.update(in_window_rows_s=w["completed_in_window"]*v["batch"]/v["seconds"],
                          writes_lt50ms=w["completed"]-w["completed_at_or_above_50ms"],
                          pct_successful_writes_lt50ms=100*(1-w["completed_at_or_above_50ms"]/w["completed"]),
                          peak_process_rss_bytes=row["process_peak_rss_bytes"],
                          backlog_at_window_close=v["outstanding_reads_writes_at_each_second_end"][-1],
                          sqlite_vfs_sync=v["sqlite_vfs_sync"])
            output["admission_latency_gates"] = (all(v[l]["offered"]==v[l]["completed"] for l in ("read","write"))
                    and output["read"]["scheduled_to_completion_p99_ms"]<3
                    and output["write"]["scheduled_to_completion_p99_ms"]<50
                    and output["pct_successful_writes_lt50ms"]>=99)
            snap = {s["phase"]:s for s in v["phase83_observations"] if s["phase"]!="measuring"}
            if snap.get("drained",{}).get("domains"):
                stats = lambda phase: snap[phase]["domains"][0]["stats"]
                def delta(key):
                    return stats("drained")[key] - stats("window_start")[key]
                elapsed = v["seconds"]*1_000_000_000
                output["durability"]={"barriers":delta("barriers"),"logical_transactions":delta("logical_transactions"),
                                      "transactions_per_barrier":delta("logical_transactions")/delta("barriers"),
                                      "commit_sync_occupancy_pct":100*delta("sync_ns")/elapsed,
                                      "coordinator_busy_pct":100*delta("coordinator_busy_ns")/elapsed,
                                      "physical_wal_bytes":delta("appended_bytes"), "rotations":delta("segment_rotations")}
                m=memory.summarize(path,header,row)
                output["memory"]={k:value for k,value in m.items() if any(word in k for word in
                   ("quarter","peak","working_set","internal_observation_errors","inferred_live_receipts","event_record_limit"))}
            print(json.dumps(output,sort_keys=True))


if __name__=="__main__":
    main()
