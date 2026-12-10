#!/usr/bin/env python3
"""Ordered Native preparation and shared-barrier crash state enumeration."""
from dataclasses import dataclass, replace
from itertools import product
import json
from time import monotonic

IDLE, STAGED, APPENDED, DURABLE, PUBLISHED = range(5)
SLOTS = 2
CASES = ((None, False), (0, False), (1, False), (None, True))


@dataclass(frozen=True)
class Shard:
    step: int = 0
    encoded: int = 0
    phase: int = IDLE
    visible: int = 0
    durable: int = 0
    acknowledged: int = 0


def advance(state, schedules, broken):
    for index, shard in enumerate(state):
        trail = list(state)
        if shard.encoded < len(schedules[index]):
            trail[index] = replace(shard, encoded=shard.encoded + 1)
            yield tuple(trail)
        if shard.phase == IDLE and shard.step < shard.encoded:
            expected, _ = schedules[index][shard.step]
            next_shard = (replace(shard, phase=STAGED) if expected is None or expected == shard.visible
                          else replace(shard, step=shard.step + 1))
            trail[index] = next_shard
            yield tuple(trail)
        elif shard.phase == DURABLE or (broken and shard.phase == APPENDED):
            trail[index] = replace(shard, phase=PUBLISHED, visible=shard.visible + 1)
            yield tuple(trail)
        elif shard.phase == PUBLISHED:
            trail[index] = replace(shard, phase=IDLE, step=shard.step + 1, acknowledged=shard.visible)
            yield tuple(trail)
    appending = {i for i, shard in enumerate(state) if shard.phase == APPENDED}
    if appending:
        yield tuple(replace(shard, phase=DURABLE, durable=shard.durable + 1)
                    if i in appending else shard for i, shard in enumerate(state))
        return
    ready = {i for i, shard in enumerate(state) if shard.phase == STAGED}
    for mask in range(1, 1 << SLOTS):
        group = {i for i in range(SLOTS) if mask & (1 << i)}
        if group <= ready and (len(group) == 1 or not all(schedules[i][state[i].step][1] for i in group)):
            yield tuple(replace(shard, phase=APPENDED) if i in group else shard
                        for i, shard in enumerate(state))


def verify(schedules, broken=False):
    # Separate sequential CAS oracle for each shard. The revision identifies
    # every accepted update and its one receipt in this finite model.
    oracle = [[0] for _ in schedules]
    for trail, steps in zip(oracle, schedules, strict=True):
        for expected, _ in steps:
            trail.append(trail[-1] + int(expected is None or trail[-1] == expected))
    seen, pending = set(), [(Shard(),) * SLOTS]
    while pending:
        state = pending.pop()
        if state in seen:
            continue
        seen.add(state)
        for shard, trail in zip(state, oracle, strict=True):
            if not 0 <= shard.acknowledged <= shard.visible <= shard.durable:
                raise AssertionError(repr(state))
            assert shard.acknowledged == trail[shard.step]
            assert shard.visible == trail[shard.step + (shard.phase == PUBLISHED)]
            assert shard.durable == trail[shard.step + (shard.phase >= DURABLE)]
            assert shard.step + (shard.phase != IDLE) <= shard.encoded
            # Process loss discards preparations. A complete append awaiting
            # sync may replay; after sync the revision is mandatory.
            recovered = {shard.durable}
            if shard.phase == APPENDED:
                recovered.add(trail[shard.step + 1])
            assert all(r >= shard.acknowledged for r in recovered)
        pending.extend(advance(state, schedules, broken))
    return len(seen)


def main():
    before = monotonic()
    histories = states = 0
    schedules = [schedule for length in range(3) for schedule in product(CASES, repeat=length)]
    for case in product(schedules, repeat=SLOTS):
        states += verify(case)
        histories += 1
    try:
        verify((((None, False),), ()), broken=True)
    except AssertionError as error:
        negative = str(error)
        assert "visible=1, durable=0" in negative
    else:
        raise AssertionError("premature publication was accepted")
    print(json.dumps(dict(schedules=histories, states=states, shards=SLOTS, operations_per_shard=2,
                          negative_control=negative, elapsed_seconds=monotonic() - before)))


if __name__ == "__main__":
    main()
