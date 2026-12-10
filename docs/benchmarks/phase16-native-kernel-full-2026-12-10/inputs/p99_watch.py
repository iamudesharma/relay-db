"""Exact online failure certificates for the frozen RelayDB 1,300/s workload."""

from contextlib import contextmanager


WINDOW_US = 10_000_000
RATE = 1300
WRITE_COUNT = RATE * 10 // 5
THRESHOLD_US = 50_000
START_LEAD_NS = 50_000_000
MINIMUM_CONTEXT_NS = 2_000_000_000


class Watch:
    def __init__(self, duration_s, emit, on_anchor=None):
        if duration_s <= 0 or duration_s % 10:
            raise ValueError("expected complete ten-second offer windows")
        window_count = duration_s // 10
        self.duration_us = duration_s * 1_000_000
        self.emit = emit
        self.on_anchor = on_anchor
        self.start_active_ns = None
        self.settled = [0] * window_count
        self.successes = [0] * window_count
        self.slow = [[] for _ in range(window_count)]
        self.failed = [False] * window_count

    def observe(self, index, row):
        _, write, due, issued, sent, done, _, code = row
        if not write:
            return
        window = due // WINDOW_US
        if self.failed[window]:
            return
        if index % 5:
            raise ValueError("write slot differs from frozen workload")
        self.settled[window] += 1
        if self.settled[window] > WRITE_COUNT:
            raise ValueError("exceeded scheduled writes in window")
        if code == "OK" and done <= self.duration_us:
            self.successes[window] += 1
            if done - due >= THRESHOLD_US:
                self.slow[window].append((index, due, issued, sent, done))
        n_seen = self.settled[window]
        n_max = self.successes[window] + WRITE_COUNT - n_seen
        slow = self.slow[window]
        if len(slow) <= n_max // 100:
            return
        if self.start_active_ns is None:
            raise ValueError("frozen driver clock start not observed")
        self.failed[window] = True
        start = self.start_active_ns
        window_start_us = window * WINDOW_US
        oldest_due = min(fields[1] for fields in slow)
        last_done = max(fields[-1] for fields in slow)
        self.emit(
            {
                "kind": "write_p99_failure_certificate",
                "p99_threshold_us": THRESHOLD_US,
                "window_index": window,
                "window_start_us": window_start_us,
                "window_end_us": window_start_us + WINDOW_US,
                "window_start_active_ns": start + window_start_us * 1000,
                "oldest_slow_offer_active_ns": start + oldest_due * 1000,
                "last_slow_completion_active_ns": start + last_done * 1000,
                "suggested_trace_begin_active_ns": (
                    start + window_start_us * 1000 - MINIMUM_CONTEXT_NS
                ),
                "settled_writes": n_seen,
                "successful_writes_so_far": self.successes[window],
                "max_final_successes": n_max,
                "slow_writes": [
                    {
                        "request": req,
                        "due_us": due_us,
                        "issued_us": issued_us,
                        "sent_us": sent_us,
                        "done_us": done_us,
                        "latency_us": done_us - due_us,
                    }
                    for req, due_us, issued_us, sent_us, done_us in slow
                ],
            }
        )

    @contextmanager
    def instrument(self, capacity):
        """Apply only around one native call to capacity.exercise."""
        original_rows = capacity.ObservationRows
        original_clock_sample = capacity.clock_sample
        watch = self

        class AttachedRows(original_rows):
            def __setitem__(self, index, row):
                super().__setitem__(index, row)
                watch.observe(index, row)

        def anchored_clock_sample(*args):
            sample = original_clock_sample(*args)
            if watch.start_active_ns is None:
                watch.start_active_ns = sample["active_ns"] + START_LEAD_NS
                if watch.on_anchor:
                    watch.on_anchor(watch.start_active_ns)
            return sample

        capacity.ObservationRows = AttachedRows
        capacity.clock_sample = anchored_clock_sample
        try:
            yield
        finally:
            capacity.ObservationRows = original_rows
            capacity.clock_sample = original_clock_sample
