"""Join delivered PCM measurements to the opt-in cascade stage trace."""
from collections import Counter, defaultdict
import json
import math
from pathlib import Path
import re
import sys


STAGE = re.compile(
    r'trace="(?P<trace>[a-f0-9]{16})".*stage="(?P<stage>[a-z_]+)" '
    r'recognized_turn=(?P<turn>[0-9]+)(?: generation=[0-9]+)? elapsed_us=(?P<time>[0-9]+)'
)


def timings(numbers):
    numbers = sorted(numbers)
    return {f"p{p}": round(numbers[math.ceil(len(numbers) * p / 100) - 1], 3)
            for p in (50, 95, 99, 100)} if numbers else {}


def summarize(root):
    result = json.loads((root / "summary.json").read_text())
    observed = defaultdict(dict)
    pressure_transitions = Counter()
    for line in (root / "voice.log").read_text().splitlines():
        if 'stage="output_queue_pressure"' in line:
            match = re.search(r"\bstalled=(true|false)\b", line)
            if match:
                pressure_transitions["entered" if match[1] == "true" else "cleared"] += 1
        if match := STAGE.search(line):
            values = match.groupdict()
            key = (values["trace"], int(values["turn"]))
            # TTS emits one timing per sentence. For tail attribution use the
            # first sentence duration, which includes response delivery after first PCM.
            observed[key].setdefault(values["stage"], int(values["time"]) / 1000)
    turns = []
    for session in result["turns"]:
        if session.get("outcome") != "ok":
            continue
        for ordinal, turn in enumerate(session.get("turns", []), start=1):
            stage = observed[(session["trace"], ordinal)]
            turns.append({"trial": session["trial"], "turn": ordinal, **turn, "server_stage_ms": stage})
    pressure = root / "pressure.jsonl"
    operations = [json.loads(line) for line in pressure.read_text().splitlines()] if pressure.exists() else []
    queued = "response_created_to_pcm"
    written = "response_created_to_pcm_written"
    phases = ("stt", "llm", "context", "tts", queued, written)
    output_delays = []
    for turn in turns:
        stage = turn["server_stage_ms"]
        if queued in stage and written in stage:
            output_delays.append(stage[written] - stage[queued])
    return {
        "backend": result["backend"], "duration_s": result["duration_s"],
        "sessions_with_pcm": result["accepted_with_audio"], "sessions_durably_ended": result["durable_ended"],
        "turns": len(turns), "turns_with_llm_and_pcm_stage": sum(
            {"llm", "response_created_to_pcm"}.issubset(turn["server_stage_ms"]) for turn in turns),
        "failed_sessions": [
            {"trial": entry["trial"], "completed_turns": len(entry.get("turns", [])),
             "error": entry.get("error"), "close_code": entry.get("close_code"),
             "close_reason": entry.get("close_reason"), "partial_turn": entry.get("partial_turn")}
            for entry in result["turns"] if entry.get("outcome") != "ok"
        ],
        "readiness_ms": timings(entry["ready_ms"] for entry in result["turns"] if "ready_ms" in entry),
        "delivered_pcm_ms": timings(turn["first_pcm_ms"] for turn in turns),
        "response_ms": timings(turn["response_ms"] for turn in turns),
        "stage_ms": {phase: timings(turn["server_stage_ms"][phase] for turn in turns
                                     if phase in turn["server_stage_ms"]) for phase in phases},
        "output_queue_to_write_samples": len(output_delays),
        "output_queue_to_write_ms": timings(output_delays),
        "output_queue_pressure_trace_transitions": dict(pressure_transitions),
        "peak_rss_bytes": result["process_peak_rss_bytes"], "child_exits": result["child_exits"],
        "background_outcomes": Counter(op["outcome"] for op in operations),
        "mixed_pressure": result.get("mixed_pressure"),
        "background_ms": {op: timings((row["done_s"] - row["sent_s"]) * 1000 for row in operations
                                      if row["operation"] == op and row["outcome"] == "ok")
                          for op in ("get", "transact")},
        "longest_delivered_pcm_turns": sorted(turns, key=lambda turn: turn["first_pcm_ms"], reverse=True)[:5],
    }


if __name__ == "__main__":
    print(json.dumps([summarize(Path(path)) for path in sys.argv[1:]], indent=2))
