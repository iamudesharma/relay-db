"""Optional Rust transport for the authenticated agent API on macOS arm64."""

import asyncio
import ctypes
from functools import lru_cache
import json
from pathlib import Path
import weakref

from . import ProtocolError


class NativeError(ProtocolError):
    """A scoped API or native transport failure. Local failures have status zero."""

    def __init__(self, code: str, status: int = 0):
        super().__init__(code)
        self.status = status


@lru_cache(maxsize=1)
def _library():
    path = Path(__file__).resolve().parent / "_native" / "librelaydb_native.dylib"
    try:
        library = ctypes.CDLL(str(path))
        library.relaydb_native_abi_version.argtypes = ()
        library.relaydb_native_abi_version.restype = ctypes.c_uint32
        if library.relaydb_native_abi_version() != 1:
            raise NativeError("INCOMPATIBLE_NATIVE_ABI")
        library.relaydb_native_open.argtypes = (ctypes.c_char_p, ctypes.c_size_t)
        library.relaydb_native_open.restype = ctypes.c_void_p
        library.relaydb_native_request.argtypes = (ctypes.c_uint32, ctypes.c_char_p, ctypes.c_size_t)
        library.relaydb_native_request.restype = ctypes.c_void_p
        library.relaydb_native_close.argtypes = (ctypes.c_uint32,)
        library.relaydb_native_close.restype = None
        library.relaydb_native_free_response.argtypes = (ctypes.c_void_p,)
        library.relaydb_native_free_response.restype = None
    except (OSError, AttributeError):
        raise NativeError("NATIVE_LIBRARY_UNAVAILABLE") from None
    return library


def _invoke(library, function, payload, *args):
    try:
        data = json.dumps(payload, allow_nan=False, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    except (TypeError, ValueError, RecursionError):
        raise NativeError("INVALID_ARGUMENTS") from None
    answer = function(*args, data, len(data))
    if not answer:
        raise NativeError("BRIDGE_FAILURE")
    try:
        response = json.loads(ctypes.string_at(answer))
    finally:
        library.relaydb_native_free_response(answer)
    if "error" in response:
        raise NativeError(response["error"]["code"], response["error"]["status"])
    return response["value"]


class NativeAgentClient:
    """Reuse one scoped Rust HTTP session, with I/O off the asyncio thread."""

    def __init__(self, endpoint: str, credential: str, *, timeout_ms: int = 12_000):
        self._library = _library()
        self._id = _invoke(self._library, self._library.relaydb_native_open, {
            "endpoint": endpoint, "credential": credential, "timeout_ms": timeout_ms,
        })["client"]
        self._close = weakref.finalize(self, self._library.relaydb_native_close, self._id)

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        self.close()

    def close(self):
        """Release the session. Already admitted requests may finish."""
        self._close()

    async def _request(self, payload):
        return await asyncio.to_thread(
            _invoke, self._library, self._library.relaydb_native_request, payload, self._id,
        )

    async def capabilities(self) -> dict:
        """Discover tools available to this credential."""
        return await self._request({"op": "capabilities"})

    async def call_tool(self, name: str, arguments: dict) -> dict:
        """Return the result envelope including evidence, consistency and cursor."""
        return await self._request({"op": "call", "tool": name, "arguments": arguments})
