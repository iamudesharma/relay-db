"""Authorize target-only kernel recording, then release the load gate."""
import argparse
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import time
from uuid import uuid4


def make_command(state, ready, stop, driver, fixture):
    backend = os.environ.get("RELAYDB_TRACE_BACKEND", "trace")
    names = {"ktrace": "kernel.ktrace", "stream": "kernel.txt.gz", "trace": "kernel.atrc"}
    trace_file = state / names[backend]
    owner = f"{os.getuid()}:{os.getgid()}"
    chown = shlex.join(["/usr/sbin/chown", "-h", owner, str(trace_file)])
    nonempty = shlex.join(["/bin/test", "-s", str(trace_file)])
    if backend == "stream":
        codes = Path(__file__).with_name("core-kdebug.codes")
        stream = ["/usr/bin/ktrace", "trace", "-t", "-n", "-T", "1225s", "-b", "128",
                  "--no-default-codes-files", "--only-named-events", "-C",str(codes),
                  "-f","S0x0140,S0x010C,S0x040C,C0x07", "-p",str(driver),str(fixture)]
        notification = shlex.join(["/usr/bin/notifyutil","-p",ready])
        output = shlex.quote(str(trace_file))
        gate = ('while IFS= read -r event; do printf "%s\\n" "$event"; '
                'case "$event" in *" MACH_"*|*" BSC_"*|*" MSC_"*) '
                + notification + '; /bin/cat; break;; esac; done')
        body = (f"set -o pipefail; umask 077; {shlex.join(stream)} | {{ {gate}; }} "
                f"| /usr/bin/gzip -1 > {output}; status=$?; "
                f"if {nonempty}; then {chown}; fi; exit $status")
        return shlex.join(["/bin/bash", "-c", body]),trace_file
    if backend == "ktrace":
        configure = ["/usr/bin/ktrace","trace","-r","-b","128","-f",
                     "S0x0140,S0x010C,S0x040C,C0x07","-p",str(driver),str(fixture)]
        dump = ["/usr/bin/ktrace","dump","-E","-l","fast","-T","1225s",
                "--notify-tracing-started",ready,str(trace_file)]
        return (f"umask 077; {shlex.join(configure)} || exit $?; "
                "trap '/usr/bin/ktrace remove' 0; "
                f"{shlex.join(dump)}; status=$?; if {nonempty}; then {chown}; fi; exit $status"),trace_file
    know = ["/usr/bin/trace", "record", str(trace_file), "--plan", "custom",
            "--add", "scheduling", "--add", "syscalls", "--add", "clock",
            "--process", str(driver), "--process", str(fixture),
            "--end-after-duration", "1240s", "--notify-after-start", ready,
            "--end-on-notification", stop]
    if os.environ.get("RELAYDB_TRACE_COMPRESS_DURING") == "1":
        know += ["--experimental", "--compress-during"]
    owner = f"{os.getuid()}:{os.getgid()}"
    # This is the entire authorized command. Benchmark code runs as its own user.
    trace = shlex.join(know)
    chown = shlex.join(["/usr/sbin/chown", "-h", owner, str(trace_file)])
    nonempty = shlex.join(["/bin/test", "-s", str(trace_file)])
    return f"umask 077; {trace}; status=$?; if {nonempty}; then {chown}; fi; exit $status",trace_file


def write(path, value):
    writing = path.with_suffix(path.suffix + ".writing")
    with writing.open("x") as stream:
        json.dump(value, stream, indent=2)
        stream.write("\n")
    writing.rename(path)


def control(state, terminal, log):
    target_file = state / "trace-targets.json"
    expires = time.monotonic() + 90
    while not target_file.exists() and time.monotonic() < expires:
        time.sleep(.1)
    ids = json.loads(target_file.read_bytes())
    driver, fixture = (int(ids[key]) for key in ("driver_pid","fixture_pid"))
    for pid in (driver, fixture):
        if pid <= 1:
            raise ValueError("invalid trace PID")
        # PID exists and is accessible to the benchmark's owner.
        os.kill(pid, 0)
    nonce = uuid4().hex
    ready = f"com.relaydb.kernel.{nonce}.ready"
    stop = f"com.relaydb.kernel.{nonce}.stop"
    command, trace_file = make_command(state, ready, stop, driver, fixture)
    write(state / "trace-config.json", {"target_pids":[driver,fixture], "ready":ready,"stop":stop,
                                      "privileged_command":command, "trace_file": str(trace_file)})
    watcher = subprocess.Popen(["/usr/bin/notifyutil","-1",ready], stdout=log, stderr=log)
    trace = None
    try:
        if terminal:
            command_file = state / "authorize.command"
            inner = shlex.join(["/bin/sh","-c",command])
            auth_log = shlex.quote(str(state/"terminal-kernel-trace.log"))
            auth_status = shlex.quote(str(state/"terminal-trace-exit"))
            script = ('#!/bin/bash\nset -u\n'
                      f"/usr/bin/sudo {inner} 2>&1 | /usr/bin/tee {auth_log}\n"
                      'code=${PIPESTATUS[0]}\n'
                      f'/bin/echo "$code" > {auth_status}\nexit "$code"\n')
            command_file.write_text(script)
            command_file.chmod(0o700)
            print(f"Authorize in Terminal with {command_file}", flush=True)
        else:
            trace = subprocess.Popen(
                ["/usr/bin/osascript", "-e", "on run argv",
                 "-e", "with timeout of 1450 seconds", "-e",
                 "do shell script (item 1 of argv) with administrator privileges",
                 "-e", "end timeout","-e", "end run", command], stdout=log, stderr=log
            )
        expires = time.monotonic() + 275
        while watcher.poll() is None:
            if (trace and trace.poll() is not None) or (state/"terminal-trace-exit").exists():
                raise RuntimeError("administrator command stopped before kernel recording was ready")
            if time.monotonic() >= expires:
                raise RuntimeError("no kernel trace start notification")
            time.sleep(.15)
        if watcher.returncode != 0:
            raise RuntimeError("kernel trace ready notification watcher failed")
        write(state/"trace-ready.json", {"driver_pid":driver,"fixture_pid":fixture,
                                        "notification_received_uptime_ns":time.clock_gettime_ns(time.CLOCK_UPTIME_RAW)})
        print("Kernel trace armed. Starting the full 1,200-second load.", flush=True)
        expires = time.monotonic() + 1230
        while not (state/"benchmark-stop.json").exists():
            if (trace and trace.poll() is not None) or (state/"terminal-trace-exit").exists():
                raise RuntimeError("kernel trace ended before the benchmark gate closed")
            if time.monotonic() >= expires:
                raise RuntimeError("benchmark did not finish on time")
            time.sleep(.20)
        if trace_file.suffix == ".atrc":
            subprocess.run(["/usr/bin/notifyutil","-p",stop], check=True)
        if trace:
            status = trace.wait(timeout=90)
        else:
            expires = time.monotonic() + 90
            while not (state/"terminal-trace-exit").exists() and time.monotonic() < expires:
                time.sleep(.20)
            status = int((state/"terminal-trace-exit").read_text())
        if status != 0 or not trace_file.stat().st_size:
            raise RuntimeError(f"kernel recording failed with exit {status}")
        print("Kernel recording complete", flush=True)
    except BaseException as exc:
        if (state/"trace-ready.json").exists():
            subprocess.run(["/usr/bin/notifyutil","-p",stop], check=False)
        write(state/"trace-abort.json", {"error":str(exc)})
        raise
    finally:
        if watcher.poll() is None:
            watcher.terminate()
            watcher.wait()
        if trace and trace.poll() is None and not (state/"trace-ready.json").exists():
            trace.terminate()
            trace.wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("state", type=Path)
    parser.add_argument("--terminal", action="store_true")
    args = parser.parse_args()
    try:
        with (args.state / "kernel-controller.log").open("x") as log:
            control(args.state.resolve(),args.terminal,log)
    except (RuntimeError, OSError, ValueError) as exc:
        sys.exit(str(exc))
