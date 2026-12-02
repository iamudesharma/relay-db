"""Async Python client for RelayDB protocol v1."""

import asyncio
import ipaddress
import json
import re
import urllib.error
import urllib.request
from collections.abc import Awaitable, Callable
from urllib.parse import urlsplit, urlunsplit

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidHandshake


class ProtocolError(Exception):
    def __init__(self, code: str, reason: str | None = None):
        super().__init__(code)
        self.code = code
        self.reason = reason if isinstance(reason, str) else None


def _request(command: dict, request_id: str) -> str:
    return json.dumps({"version": 1, "request_id": request_id, "command": command})


def _check(message: dict) -> dict:
    if not isinstance(message, dict):
        raise ProtocolError("INVALID_RESPONSE")
    if message.get("type") in ("error", "subscription_error"):
        raise ProtocolError(message["error"]["code"], message["error"].get("reason"))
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
        self._origin = urlunsplit((url.scheme, url.netloc, "", "", ""))
        self._ws = urlunsplit(("wss" if url.scheme == "https" else "ws", url.netloc, "/v1/ws", "", ""))
        self._headers = {"Authorization": f"Bearer {credential}"}
        self._opener = urllib.request.build_opener(_NoRedirect())
        self._agent_opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())

    async def command(self, command: dict):
        response = await self._exchange(self._http, _request(command, "request").encode())
        return response["result"]

    async def capabilities(self) -> dict:
        """Discover tools available to this credential."""
        return await self._agent_request("/v1/agent/capabilities", None)

    async def call_tool(self, name: str, arguments: dict) -> dict:
        """Return the result envelope including evidence, consistency and cursor."""
        if not re.fullmatch(r"relaydb_v1_[a-z0-9_]{1,90}", name) or not isinstance(arguments, dict):
            raise ProtocolError("INVALID_ARGUMENTS")
        return await self._agent_request("/v1/agent/tools/" + name, json.dumps(arguments).encode())

    async def _agent_request(self, path: str, data: bytes | None) -> dict:
        url = urlsplit(self._origin)
        if url.scheme != "https" and url.hostname != "localhost":
            try:
                loopback = ipaddress.ip_address(url.hostname).is_loopback
            except ValueError:
                loopback = False
            if not loopback:
                raise ProtocolError("INVALID_ENDPOINT")
        if data and len(data) > 512 * 1024:
            raise ProtocolError("FRAME_TOO_LARGE")
        async with asyncio.timeout(12):
            return await self._exchange(self._origin + path, data, self._agent_opener)

    async def _exchange(self, url: str, data: bytes | None, opener=None, timeout: float = 12) -> dict:
        def send():
            request = urllib.request.Request(
                url, data=data,
                headers={**self._headers, "Content-Type": "application/json"},
            )
            try:
                with (opener or self._opener).open(request, timeout=timeout) as response:
                    body = response.read(512 * 1024 + 1)
                    if len(body) > 512 * 1024:
                        raise ProtocolError("FRAME_TOO_LARGE")
                    return _check(json.loads(body))
            except urllib.error.HTTPError as error:
                with error:
                    try:
                        body = json.loads(error.read(16 * 1024))
                    except (UnicodeError, ValueError):
                        body = {}
                    detail = body.get("error") if isinstance(body, dict) else None
                    code = detail.get("code", "HTTP_ERROR") if isinstance(detail, dict) else "HTTP_ERROR"
                    raise ProtocolError(code, detail.get("reason") if isinstance(detail, dict) else None) from None

        return await asyncio.to_thread(send)

    async def search(self, collection: str, request: dict) -> dict:
        """Execute a bounded retrieval or index maintenance request."""
        command = {"op": "search", "collection": collection, "request": request}
        if request.get("op") == "rebuild":
            budget = request.get("timeout_ms", 60_000)
            if isinstance(budget, int) and 1 <= budget <= 300_000:
                response = await self._exchange(self._http, _request(command, "request").encode(),
                                                timeout=max(12, budget / 1000 + 2))
                return response["result"]
        return await self.command(command)

    async def graphrag(self, collection: str, request: dict) -> dict:
        """Run a bounded knowledge ingestion or evidence-context operation."""
        return await self.command({"op": "graph_rag", "collection": collection, "request": request})

    async def persistent_memory(self, collection: str, request: dict, *, scope: str = "private") -> dict:
        """Run a versioned memory operation in the authenticated collection and scope."""
        command = {"op": "persistent_memory", "collection": collection, "scope": scope, "request": request}
        if request.get("op") == "reindex_embedding":
            response = await self._exchange(self._http, _request(command, "request").encode(), timeout=62)
            return response["result"]
        return await self.command(command)

    async def query_documents(self, collection: str, query: dict) -> dict:
        """Read a bounded typed document page or aggregate from SQLite."""
        return await self.command({"op": "query_documents", "collection": collection, "query": query})

    async def graph_query(self, collection: str, query: dict) -> dict:
        """Execute a bounded structured graph query in the authenticated partition."""
        return await self.command({"op": "graph_query", "collection": collection, "query": query})

    async def graph_memory_context(self, query: dict) -> dict:
        """Compose graph references and versioned memory in one authorized request."""
        return await self.command({"op": "graph_memory_context", "query": query})

    async def intelligent_context(self, query: dict) -> dict:
        """Compose the explicitly selected authorized context sources."""
        return await self.command({"op": "intelligent_context", "query": query})

    async def graph_transact(self, collection: str, mutations: list[dict], *,
                             idempotency_key: str | None = None, priority: str = "realtime") -> dict:
        return await self.command({"op": "graph_transact", "collection": collection,
                                   "mutations": mutations, "idempotency_key": idempotency_key,
                                   "priority": priority})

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
