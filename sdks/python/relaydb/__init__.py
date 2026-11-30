"""Async Python client for RelayDB protocol v1."""

import asyncio
import json
import urllib.error
import urllib.request
from collections.abc import Awaitable, Callable
from urllib.parse import urlsplit, urlunsplit

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidHandshake


class ProtocolError(Exception):
    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def _request(command: dict, request_id: str) -> str:
    return json.dumps({"version": 1, "request_id": request_id, "command": command})


def _check(message: dict) -> dict:
    if message.get("type") in ("error", "subscription_error"):
        raise ProtocolError(message["error"]["code"])
    return message


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *_args, **_kwargs):
        return None


class RelayClient:
    def __init__(self, endpoint: str, credential: str):
        url = urlsplit(endpoint)
        if url.scheme not in ("http", "https") or not url.hostname or url.username or url.password:
            raise ValueError("expected an HTTP(S) endpoint")
        self._http = urlunsplit((url.scheme, url.netloc, "/v1/command", "", ""))
        self._ws = urlunsplit(("wss" if url.scheme == "https" else "ws", url.netloc, "/v1/ws", "", ""))
        self._headers = {"Authorization": f"Bearer {credential}"}
        self._opener = urllib.request.build_opener(_NoRedirect())

    async def command(self, command: dict):
        def send():
            request = urllib.request.Request(
                self._http, data=_request(command, "request").encode(),
                headers={**self._headers, "Content-Type": "application/json"},
            )
            try:
                with self._opener.open(request, timeout=12) as response:
                    body = response.read(512 * 1024 + 1)
                    if len(body) > 512 * 1024:
                        raise ProtocolError("FRAME_TOO_LARGE")
                    return _check(json.loads(body))["result"]
            except urllib.error.HTTPError as error:
                with error:
                    body = json.loads(error.read(16 * 1024))
                raise ProtocolError(body.get("error", {}).get("code", "HTTP_ERROR")) from None

        return await asyncio.to_thread(send)

    async def subscribe(
        self, handler: Callable[[dict], Awaitable[None]], *,
        after: dict | None = None, filter: dict | None = None, retries: int = 4,
    ):
        """Deliver pages until cancelled. A successful handler advances the cursor."""
        cursor = after if after is not None else await self.command({"op": "event_head"})
        failures = 0
        while True:
            try:
                async with connect(
                    self._ws, additional_headers=self._headers, max_size=512 * 1024,
                    max_queue=16, open_timeout=8, close_timeout=2, proxy=None,
                ) as socket:
                    await socket.send(_request({"op": "subscribe", "after": cursor, "filter": filter or {}}, "subscribe"))
                    async for frame in socket:
                        message = _check(json.loads(frame))
                        if message["type"] == "events":
                            try:
                                await handler(message["page"])
                            except Exception as error:
                                raise _HandlerFailure(error) from error
                            cursor = message["page"]["cursor"]
                            failures = 0
                raise ConnectionError("RelayDB connection closed")
            except _HandlerFailure as failure:
                raise failure.error
            except InvalidHandshake as error:
                raise ProtocolError("HANDSHAKE_REJECTED") from error
            except (OSError, TimeoutError, ConnectionClosed):
                if failures >= retries:
                    raise
                await asyncio.sleep(min(0.1 * 2**failures, 2))
                failures += 1


class _HandlerFailure(Exception):
    def __init__(self, error: Exception):
        self.error = error
