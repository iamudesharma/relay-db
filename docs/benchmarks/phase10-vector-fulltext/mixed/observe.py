"""Run the frozen Phase 9 driver with host-load and Mach CPU tick calibration."""
import argparse
import ctypes
import datetime as dt
import json
import os
from pathlib import Path
import platform
import subprocess
import sys


def timebase():
    if sys.platform != 'darwin':
        return None
    class Scale(ctypes.Structure):
        _fields_ = [('numer', ctypes.c_uint32), ('denom', ctypes.c_uint32)]
    scale = Scale()
    if ctypes.CDLL('/usr/lib/libSystem.B.dylib').mach_timebase_info(ctypes.byref(scale)):
        raise RuntimeError('failed to obtain Mach timer scale')
    return [scale.numer, scale.denom]


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output', type=Path)
    parser.add_argument('observations', type=Path)
    parser.add_argument('cases', nargs='+')
    args = parser.parse_args()
    command = [sys.executable, 'scripts/benchmark_phase9_graph.py', str(args.output.resolve()), *args.cases]
    with args.observations.open('x', buffering=1) as log:
        def record(**data):
            print(json.dumps(dict(utc=dt.datetime.now(dt.timezone.utc).isoformat(), **data)), file=log)
        record(command=command, cwd=str(Path.cwd()), target=os.environ.get('CARGO_TARGET_DIR'),
               platform=platform.platform(), mach_tick_to_ns=timebase(), logical_cpus=os.cpu_count())
        with subprocess.Popen(command) as child:
            while True:
                record(load_1_5_15=os.getloadavg())
                try:
                    rc = child.wait(timeout=60)
                    break
                except subprocess.TimeoutExpired:
                    pass
            record(exit=rc)
    sys.exit(rc)
