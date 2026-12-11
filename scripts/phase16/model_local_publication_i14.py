#!/usr/bin/env python3
"""Explore the finite local WAL publication model and its negative controls."""

from collections import deque
from dataclasses import dataclass, replace
import json


@dataclass(frozen=True)
class State:
    phase: str = "ready"
    new_on_disk: bool = False
    live_version: int = 0
    acknowledged: bool = False
    pins: tuple[int | None, int | None] = (None, None)
    pins_used: int = 0


def transitions(state, fault):
    phase = state.phase
    if phase not in {"recovered", "crashed"}:
        for slot, version in enumerate(state.pins):
            mask = 1 << slot
            if not (state.pins_used & mask):
                pins = list(state.pins)
                pins[slot] = state.live_version
                yield f"pin-{slot}", replace(
                    state, pins=tuple(pins), pins_used=state.pins_used | mask
                )
            elif version is not None:
                pins = list(state.pins)
                pins[slot] = None
                yield f"drop-{slot}", replace(state, pins=tuple(pins))
        yield "crash", replace(state, phase="crashed", pins=(None, None), live_version=0)

    if phase == "ready":
        yield "stage", replace(state, phase="staged")
    elif phase == "staged":
        yield "append", replace(state, phase="appended")
    elif phase == "appended":
        yield "sync-ok", replace(state, phase="synced", new_on_disk=True)
        for persists in [False, True]:
            yield f"sync-error-{persists}", replace(
                state, phase="poisoned", new_on_disk=persists
            )
        if fault == "publish-before-sync":
            yield fault, replace(state, live_version=1)
        if fault == "ack-before-sync":
            yield fault, replace(state, acknowledged=True)
    elif phase == "synced":
        pins = state.pins
        if fault == "overwrite-pinned-version":
            pins = tuple(1 if version is not None else None for version in pins)
        yield "publish", replace(state, phase="published", live_version=1, pins=pins)
    elif phase == "published":
        yield "acknowledge", replace(state, phase="acknowledged", acknowledged=True)
    elif phase == "crashed":
        yield "reopen", replace(state, phase="recovered", live_version=int(state.new_on_disk))


def violation(before, after):
    if after.live_version and not after.new_on_disk:
        return "new visible root without durable WAL"
    if after.acknowledged and not after.new_on_disk:
        return "acknowledged write without durable WAL"
    if after.acknowledged and after.phase not in {"acknowledged", "crashed", "recovered"}:
        return "acknowledged write before publication"
    if any(
        old is not None and new is not None and old != new
        for old, new in zip(before.pins, after.pins)
    ):
        return "pin changed version without release"
    if after.phase == "poisoned" and after.live_version != 0:
        return "ambiguous live root advanced"
    if after.phase == "recovered" and after.live_version != int(after.new_on_disk):
        return "recovered visibility differs from persisted bytes"
    return None


def check(fault=None):
    initial = State()
    seen = {initial}
    queue = deque([(initial, [])])
    inspected = 0
    while queue:
        before, path = queue.popleft()
        for action, after in transitions(before, fault):
            inspected += 1
            if reason := violation(before, after):
                return {"reason": reason, "witness": path + [action]}
            if after not in seen:
                seen.add(after)
                queue.append((after, path + [action]))
    return {"states": len(seen), "transitions": inspected}


if __name__ == "__main__":
    result = check()
    assert "witness" not in result, result
    negative_controls = {
        fault: check(fault)
        for fault in ["publish-before-sync", "ack-before-sync", "overwrite-pinned-version"]
    }
    assert all("witness" in result for result in negative_controls.values()), negative_controls
    print(json.dumps({"correct_protocol": result, "negative_controls": negative_controls}, indent=2))
