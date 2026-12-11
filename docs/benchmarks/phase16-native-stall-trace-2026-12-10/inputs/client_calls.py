"""Fixed-width user-space observations of CPython kqueue/socket boundaries."""
import errno
import selectors
import socket
import struct
import time

ROW = struct.Struct("=QQQqqqIi")
OPS = {1: "kqueue.control", 2: "socket.send", 3: "socket.recv", 4: "socket.recv_into"}


class Calls:
    def __init__(self, clock):
        self.clock = clock
        self.calls = bytearray(ROW.size * (1 << 18))
        self.count = 0
        self.frozen = False

    def put(self, entered, ended, cpu_ns, arg, count, result, operation, err):
        if self.frozen:
            return
        position = self.count & ((1 << 18) - 1)
        ROW.pack_into(self.calls, position * ROW.size, entered, ended, cpu_ns, arg, count,
                      result, operation, err)
        self.count += 1

    def install(self):
        calls = self
        original_init = selectors.KqueueSelector.__init__

        class Queue:
            def __init__(self, original):
                self.queue = original

            def __getattr__(self, key):
                return getattr(self.queue, key)

            def control(self, changes, max_events, timeout=None):
                if calls.frozen or not max_events:
                    return self.queue.control(changes, max_events, timeout)
                err = 0
                result = -1
                before_cpu = time.thread_time_ns()
                entered = calls.clock()
                try:
                    ready = self.queue.control(changes, max_events, timeout)
                    result = len(ready)
                    return ready
                except OSError as exc:
                    err = exc.errno or errno.EIO
                    raise
                finally:
                    ended = calls.clock()
                    cpu_delta = time.thread_time_ns() - before_cpu
                    calls.put(entered, ended, cpu_delta, self.queue.fileno(),
                              -1 if timeout is None else round(timeout*1e9), result, 1, err)

        def wrap_kqueue(selector):
            original_init(selector)
            selector._selector = Queue(selector._selector)

        def wrap_socket(original, operation):
            def observe(sock, *args, **kwargs):
                if calls.frozen:
                    return original(sock, *args, **kwargs)
                err = 0
                result = -1
                entered = calls.clock()
                try:
                    value = original(sock, *args, **kwargs)
                    result = value if isinstance(value, int) else len(value)
                    return value
                except OSError as exc:
                    err = exc.errno or errno.EIO
                    raise
                finally:
                    calls.put(entered, calls.clock(), 0, sock.fileno(), 0, result, operation, err)
            return observe

        selectors.KqueueSelector.__init__ = wrap_kqueue
        socket.socket.send = wrap_socket(socket.socket.send, 2)
        socket.socket.recv = wrap_socket(socket.socket.recv, 3)
        socket.socket.recv_into = wrap_socket(socket.socket.recv_into, 4)

    def export(self, output):
        capacity = len(self.calls) // ROW.size
        with output.open("xb") as stream:
            stream.write(struct.pack("=8sQQ", b"RLYPYKQ1", self.count, capacity))
            for index in range(max(0, self.count-capacity), self.count):
                offset = (index % capacity) * ROW.size
                stream.write(memoryview(self.calls)[offset:offset+ROW.size])
