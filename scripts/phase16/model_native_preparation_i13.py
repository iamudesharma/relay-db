#!/usr/bin/env python3
"""Finite state model for immutable encoding before predecessor-dependent staging."""
from dataclasses import dataclass, replace
from itertools import product
import json
from time import monotonic

PHASES = ("queued", "staged", "appended", "durable", "published", "acknowledged")
OPERATIONS = tuple(product((None, 0, 1, 2), (1, 2)))


@dataclass(frozen=True)
class State:
    phase: str = "queued"
    completed: int = 0
    encoded: int = 0
    visible: tuple = (0, 0)
    durable: tuple = (0, 0)
    tentative: tuple | None = None


def execute(state, operations):
    position = state.completed
    if position == len(operations):
        return
    if state.encoded < len(operations):
        yield replace(state, encoded=state.encoded + 1)
    if state.phase == "queued":
        if state.encoded <= position:
            return
        expected, value = operations[position]
        version, _ = state.visible
        if expected is not None and version != expected:
            yield replace(state, completed=position + 1)
        else:
            yield replace(state, phase="staged", tentative=(version + 1, value))
    elif state.phase == "staged":
        yield replace(state, phase="appended")
    elif state.phase == "appended":
        yield replace(state, phase="durable", durable=state.tentative)
    elif state.phase == "durable":
        yield replace(state, phase="published", visible=state.durable)
    elif state.phase == "published":
        yield replace(state, phase="acknowledged")
    elif state.phase == "acknowledged":
        yield replace(state, phase="queued", completed=position + 1, tentative=None)


def verify(operations):
    # Independent direct sequential CAS oracle, including transactions rejected at staging.
    oracle = [(0, 0)]
    for expected, value in operations:
        version, prior = oracle[-1]
        oracle.append((version + 1, value)
                      if expected is None or expected == version else (version, prior))
    seen, pending = set(), [State()]
    while pending:
        state = pending.pop()
        if state in seen:
            continue
        seen.add(state)
        index = state.completed
        phase = PHASES.index(state.phase)
        assert 0 <= state.encoded <= len(operations)
        assert state.encoded >= index + (phase > 0)
        assert state.visible == oracle[index + (phase >= 4)]
        assert state.durable == oracle[index + (phase >= 3)]
        # Crash before a durable barrier can leave old bytes or a complete,
        # unacknowledged new append. Published/acknowledged state must replay.
        recovery = {state.durable}
        if state.phase == "appended":
            recovery.add(state.tentative)
        assert recovery <= {oracle[index], oracle[min(index + 1, len(operations))]}
        if phase >= 4:
            assert recovery == {state.visible}
        pending.extend(execute(state, operations))
    return len(seen)


def main():
    began = monotonic()
    histories = states = 0
    for length in range(4):
        for operations in product(OPERATIONS, repeat=length):
            states += verify(operations)
            histories += 1
    print(json.dumps(dict(histories=histories, states=states, operations=3,
                          elapsed_seconds=monotonic() - began, result="pass")))


if __name__ == "__main__":
    main()
