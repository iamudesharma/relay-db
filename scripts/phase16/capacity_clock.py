"""Host-clock alignment for the local capacity fixture."""
import sys
import time


# Short scheduling delays on a running host advance both clocks together.
# Reject a run when the suspend-aware clock advances by at least this much
# more than the active clock between samples, after allowing for skew.
DISCONTINUITY_NS = 100_000_000


def platform_clocks():
    if sys.platform == "darwin":
        return "clock_uptime_raw", time.CLOCK_UPTIME_RAW, time.CLOCK_MONOTONIC_RAW
    if sys.platform == "linux" and hasattr(time, "CLOCK_BOOTTIME"):
        return "clock_monotonic", time.CLOCK_MONOTONIC, time.CLOCK_BOOTTIME
    return None


def clock_sample(active_id, continuous_id):
    begin = time.clock_gettime_ns(active_id)
    continuous_ns = time.clock_gettime_ns(continuous_id)
    epoch_us = time.time_ns() // 1_000
    end = time.clock_gettime_ns(active_id)
    return {"active_ns": (begin + end) // 2, "continuous_ns": continuous_ns,
            "epoch_us": epoch_us, "clock_bracket_ns": end - begin}


def clock_discontinuities(samples):
    events = []
    for before, after in zip(samples, samples[1:]):
        active = after["active_ns"] - before["active_ns"]
        continuous = after["continuous_ns"] - before["continuous_ns"]
        wall = (after["epoch_us"] - before["epoch_us"]) * 1_000
        skew = before["clock_bracket_ns"] + after["clock_bracket_ns"]
        if min(active, continuous) < 0 or skew >= DISCONTINUITY_NS:
            kind = "uncertain_clock_sample"
        elif continuous - active - skew >= DISCONTINUITY_NS:
            kind = "host_suspend"
        elif abs(wall - continuous) - skew >= DISCONTINUITY_NS:
            kind = "wall_clock_step"
        else:
            continue
        events.append({"kind": kind, "after_active_ns": before["active_ns"],
                       "before_active_ns": after["active_ns"], "active_delta_ns": active,
                       "continuous_delta_ns": continuous, "wall_delta_ns": wall,
                       "sample_skew_ns": skew})
    return events


def clock_qualified(events):
    return all(event["kind"] == "wall_clock_step" for event in events)


def timeline_sample_us(result, sample):
    start = result.get("start_active_ns")
    if start is None:
        return sample["epoch_us"] - result["start_epoch_us"]
    if sample.get("active_clock") != result["active_clock"] or sample.get("active_ns") is None:
        raise ValueError("timeline sample lacks the generator's shared clock")
    return (sample["active_ns"] - start) // 1_000
