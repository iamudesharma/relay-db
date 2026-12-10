"""Compare preflight, host paging, and APFS evidence for Iteration 30."""

import argparse
import json
from pathlib import Path
import runpy


def audit(arm, quiet_log, summarize):
    summary = summarize(arm)
    stamp, *parts = quiet_log.read_text().splitlines()[-1].split()
    fields = dict(part.split("=", 1) for part in parts)
    before, after = (int(fields[key]) for key in ("swapouts_before", "swapouts_after"))
    summary["quiet_preflight"] = {
        "utc": stamp,
        "cpu_idle_percent": float(fields["idle_percent"]),
        "swapouts_before": before,
        "swapouts_after": after,
        "no_new_swapouts": before == after,
    }

    fixture = json.loads((arm / "compact.json").read_bytes())
    start = fixture["start_epoch_us"]
    end = start + fixture["duration_s"] * 1_000_000
    apfs = json.loads((arm / "compact.apfs.json").read_bytes())
    timestamps = [event["epoch_us"] for event in apfs["events"]]
    summary["apfs_events_by_offer_interval"] = {
        "before": sum(at < start for at in timestamps),
        "during": sum(start <= at < end for at in timestamps),
        "after": sum(at >= end for at in timestamps),
    }
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    arms = ("iteration28", "sustained", "quiet-repeat")
    for arm in arms:
        parser.add_argument(f"--{arm}", nargs=2, type=Path, required=True, metavar=("ARM", "QUIET_LOG"))
    args = vars(parser.parse_args())
    baseline_reducer = Path(__file__).resolve().parents[2] / "phase16-parallel-iteration29/inputs/host-audit.py"
    summarize = runpy.run_path(baseline_reducer)["summarize"]
    report = {arm: audit(*args[arm.replace("-", "_")], summarize) for arm in arms}
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
