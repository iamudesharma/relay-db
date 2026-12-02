"""Absolute-arrival telemetry shared by the scheduler and workload controls."""

import asyncio
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import AbstractContextManager
import json
import os
from pathlib import Path
from queue import Full, Queue
import resource
import subprocess
from threading import Thread
import time

from benchmark_phase83 import make_sampler
from mixed import darwin_disk
from relaydb import ProtocolError


class Capture(AbstractContextManager):
    def __init__(self, path, mode):
        self.file = path.open('x', buffering=8192)
        self.mode = mode
        self.queue = Queue(4096) if mode == 'queued' else None
        self.failure = None
        self.inline_write_ns = 0
        self.thread = None
        if self.queue is not None:
            self.thread = Thread(target=self.consume, name='relaydb-capture', daemon=True)
            self.thread.start()

    def consume(self):
        try:
            while (row := self.queue.get()) is not None:
                print(json.dumps(row, separators=(',', ':')), file=self.file)
        except Exception as error:
            self.failure = error

    def emit(self, row):
        if self.failure is not None:
            raise RuntimeError('capture writer failed') from self.failure
        if self.queue is None:
            began = time.monotonic_ns()
            print(json.dumps(row, separators=(',', ':')), file=self.file, flush=True)
            self.inline_write_ns += time.monotonic_ns() - began
            return
        try:
            self.queue.put_nowait(row)
        except Full as error:
            raise RuntimeError('bounded raw capture queue is full') from error

    def __exit__(self, *exc):
        if self.thread is not None:
            while self.thread.is_alive():
                try:
                    self.queue.put(None, timeout=.1)
                    break
                except Full:
                    continue
            self.thread.join()
        self.file.close()
        if self.failure is not None:
            raise RuntimeError('capture writer failed') from self.failure


def process_io(pid):
    if pid is None:
        return None
    if not os.path.exists('/proc/self/io'):
        return darwin_disk(pid)
    try:
        lines = Path(f'/proc/{pid}/io').read_text().splitlines()
        return {k: int(v) for k, v in (line.split(':', 1) for line in lines)
                if k in ('read_bytes', 'write_bytes')}
    except OSError:
        return None


def host_pressure():
    sources = {}
    for name in ('cpu', 'memory', 'io'):
        path = Path(f'/proc/pressure/{name}')
        if path.is_file():
            sources[f'psi_{name}'] = path.read_text().splitlines()
    if not sources:
        try:
            memory = subprocess.check_output(['vm_stat'], text=True, timeout=2)
            sources['vm_stat'] = [line for line in memory.splitlines()
                                  if line.startswith(('Mach', 'Pages free:', 'Pages occupied by compressor:',
                                                      'Swapins:', 'Swapouts:', 'Pageouts:'))]
        except (OSError, subprocess.SubprocessError):
            pass
    try:
        # Aggregate process activity without capturing arguments or user process names.
        rows = subprocess.check_output(['ps', '-axo', 'pcpu=,comm='], text=True, timeout=2)
        compilers = {'cargo', 'rustc', 'clang', 'clang++', 'cc1', 'cc1plus', 'ld'}
        sources['compiler_processes'] = sum(line.strip().split(maxsplit=1)[-1].split('/')[-1] in compilers
                                            for line in rows.splitlines() if line.strip())
    except (OSError, subprocess.SubprocessError):
        pass
    return sources


async def host_telemetry(capture, label, server_pid, origin_ns, stop):
    sample = make_sampler()
    loop = asyncio.get_running_loop()
    tick = 0

    def snapshot():
        sample_started = time.monotonic_ns()
        driver = resource.getrusage(resource.RUSAGE_SELF)
        extra = host_pressure() if tick % 30 == 0 else None
        return dict(kind='host_sample', window=label, sample_ns=sample_started,
                    offset_ns=sample_started-origin_ns, load=os.getloadavg(),
                    driver_cpu_s=(driver.ru_utime, driver.ru_stime),
                    driver_rss=sample(os.getpid()), driver_io=process_io(os.getpid()),
                    server=sample(server_pid) if server_pid is not None else None,
                    server_io=process_io(server_pid), pressure=extra,
                    sample_cost_ns=time.monotonic_ns()-sample_started)

    # Keep host probes and their subprocess waits off the arrival event loop and
    # off the bounded connection workers.
    with ThreadPoolExecutor(max_workers=1, thread_name_prefix='relaydb-host') as executor:
        while not stop.is_set():
            capture.emit(await loop.run_in_executor(executor, snapshot))
            tick += 1
            try:
                await asyncio.wait_for(stop.wait(), 1)
            except TimeoutError:
                pass


async def window(capture, label, rate, seconds, first, schedule, tenants, capacity, *, server_pid=None, inline_sample=False):
    loop = asyncio.get_running_loop()
    origin = time.monotonic_ns()
    deadline = origin + seconds*1_000_000_000
    began_unix_ns = time.time_ns()
    threshold = max(30_000_000, (4_000_000_000+rate-1)//rate)
    pending = set()
    maintenance = None
    next_maintenance = origin + 10_000_000_000
    next_inline_sample = origin + 1_000_000_000
    sampler = make_sampler() if inline_sample and server_pid is not None else None
    waiting_host = asyncio.Event()
    host_task = asyncio.create_task(host_telemetry(capture, label, server_pid, origin, waiting_host))
    decisions = Counter()
    outcomes = Counter()
    drain = 0

    async def work(tenant, lane, sequence, due_ns, submitted_ns):
        nonlocal drain
        started = time.monotonic_ns()
        outcome, reason, stage, value = 'ok', None, None, None
        try:
            if tenant is not None:
                value = await (tenant.maintain() if lane == 'maintenance' else tenant.op(lane, sequence))
        except ProtocolError as failure:
            outcome, reason, stage = failure.code, failure.reason, getattr(failure, 'workflow_stage', None)
        except OSError:
            outcome = 'TRANSPORT_ERROR'
        completed = time.monotonic_ns()
        if lane != 'maintenance':
            outcomes[outcome] += 1
            drain += outcome == 'ok' and completed > deadline
        capture.emit(dict(kind='operation', window=label, sequence=sequence,
                          tenant=tenant.name if tenant is not None else None, lane=lane,
                          scheduled_ns=due_ns, submitted_ns=submitted_ns, dispatched_ns=started,
                          completed_ns=completed, dispatch_ns=started-due_ns,
                          client_queue_ns=started-submitted_ns, elapsed_ns=completed-due_ns,
                          status=outcome, reason=reason, workflow_stage=stage, value=value,
                          in_window=completed <= deadline))

    def enqueue(tenant, lane, sequence, due, submitted):
        job = loop.create_task(work(tenant, lane, sequence, due, submitted))
        pending.add(job)
        return job

    offered = rate*seconds
    capture.emit(dict(kind='window_start', window=label, rate=rate, duration_s=seconds,
                      start_ns=origin, start_unix_ns=began_unix_ns, end_ns=deadline,
                      first_sequence=first, offered=offered, late_threshold_ns=threshold))
    try:
        for i in range(offered):
            due = origin + i*1_000_000_000//rate
            await asyncio.sleep(max(0, (due-time.monotonic_ns())/1e9))
            woke = time.monotonic_ns()
            sample_ns = 0
            for job in [job for job in pending if job.done()]:
                job.result()
                pending.remove(job)
            if inline_sample and woke >= next_inline_sample:
                began = time.monotonic_ns()
                counters = sampler(server_pid) if sampler else resource.getrusage(resource.RUSAGE_SELF).ru_utime
                sample_ns = time.monotonic_ns() - began
                capture.emit(dict(kind='inline_probe', window=label, start_ns=began,
                                  cost_ns=sample_ns, value=counters, load=os.getloadavg()))
                next_inline_sample = woke + 1_000_000_000
            if tenants and next_maintenance <= woke < deadline-2_000_000_000:
                if maintenance is None or maintenance.done():
                    offset = (next_maintenance-origin)//10_000_000_000
                    maintenance = enqueue(tenants[offset % len(tenants)], 'maintenance', first+i, woke, time.monotonic_ns())
                next_maintenance += 10_000_000_000
            lane = schedule[(i*37) % len(schedule)]
            tenant = tenants[(i//len(schedule)+i % 7) % len(tenants)] if tenants else None
            submitted = time.monotonic_ns()
            if woke-due >= threshold:
                decision = 'SCHEDULING_MISS'
            elif len(pending) >= capacity:
                decision = 'DRIVER_REFUSED'
            else:
                decision = 'submitted'
            decisions[decision] += 1
            capture.emit(dict(kind='arrival', window=label, sequence=first+i, lane=lane,
                              tenant=tenant.name if tenant is not None else None,
                              scheduled_ns=due, woke_ns=woke, decision_ns=submitted,
                              generator_late_ns=woke-due, inline_probe_ns=sample_ns,
                              inline_write_ns_total=capture.inline_write_ns,
                              pending=len(pending), decision=decision))
            if decision == 'submitted':
                enqueue(tenant, lane, first+i, due, submitted)
        await asyncio.sleep(max(0, (deadline-time.monotonic_ns())/1e9))
        await asyncio.gather(*pending)
    finally:
        for job in pending:
            if not job.done():
                job.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        waiting_host.set()
        await host_task
    assert decisions['submitted'] == sum(outcomes.values()) and sum(decisions.values()) == offered
    result = dict(kind='window_end', window=label, rate=rate, offered=offered, decisions=dict(decisions),
                  outcomes=dict(outcomes), completed_in_window=outcomes['ok']-drain,
                  drain=drain, finished_ns=time.monotonic_ns())
    capture.emit(result)
    print(json.dumps(result, sort_keys=True), flush=True)
    return result
