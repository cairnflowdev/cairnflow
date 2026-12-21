# Copyright (c) The Cairnflow Authors
# SPDX-License-Identifier: Apache-2.0
"""Pull-mode worker transport (RFC 0009): HTTP/2-over-WebSocket (``cairnflow.pull.v1``).

Allows services running behind NAT, a firewall, or on ``localhost`` to serve Cairnflow
invocations by opening an outbound WebSocket connection to ``GET /workers/connect?pool=<name>``
without exposing an inbound port. Uses stdlib ``asyncio`` + ``ssl`` for the RFC 6455
WebSocket tunnel and the optional ``h2`` extra (``pip install 'cairnflow[bidi]'``) for HTTP/2.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import logging
import os
import random
import re
import ssl
import struct
import time
import urllib.parse
from collections.abc import Callable, Iterable
from typing import Any, Literal

from .endpoint import Endpoint
from .serve import warn_unverified
from .service import AnyService

log = logging.getLogger("cairnflow")

PULL_SUBPROTOCOL = "cairnflow.pull.v1"

_WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
_WS_WRITE_CHUNK = 64 << 10
_WS_MAX_FRAME_SIZE = 256 << 10
_WS_MAX_MESSAGE_SIZE = 1 << 20
_HEALTHY_SESSION_MIN_S = 5.0
_REJECT_BODY_LIMIT = 64 << 10
_POOL_RE = re.compile(r"^[A-Za-z0-9._-]{1,128}$")

PullWorkerErrorCode = Literal["INVALID_CONFIG", "REJECTED"]


class PullWorkerError(Exception):
    """Fatal pull-worker configuration or server rejection error (not retried)."""

    def __init__(
        self,
        code: PullWorkerErrorCode,
        message: str,
        *,
        status: int | None = None,
        body: str | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.status = status
        self.body = body


def build_worker_ws_url(
    server_url: str,
    *,
    pool: str,
    activate: bool = True,
    tenant: str | None = None,
) -> str:
    """Validates inputs and builds the ``ws://`` or ``wss://`` URL for ``GET /workers/connect``."""
    if not _POOL_RE.match(pool):
        raise PullWorkerError(
            "INVALID_CONFIG",
            "pool name must be 1..=128 ASCII characters in [A-Za-z0-9._-]",
        )
    parsed = urllib.parse.urlsplit(server_url.strip())
    if parsed.query or parsed.fragment:
        raise PullWorkerError("INVALID_CONFIG", "url must not contain a query string or fragment")
    if parsed.scheme in ("https", "wss"):
        ws_scheme = "wss"
    elif parsed.scheme in ("http", "ws"):
        ws_scheme = "ws"
    else:
        raise PullWorkerError(
            "INVALID_CONFIG",
            f"url scheme must be http, https, ws, or wss (got {parsed.scheme!r})",
        )
    if not parsed.netloc:
        raise PullWorkerError("INVALID_CONFIG", "url is missing host")
    trimmed = parsed.path.rstrip("/")
    if trimmed.endswith("/workers/connect"):
        next_path = trimmed
    elif not trimmed:
        next_path = "/workers/connect"
    else:
        next_path = f"{trimmed}/workers/connect"
    params: list[tuple[str, str]] = [("pool", pool)]
    if not activate:
        params.append(("activate", "false"))
    if tenant:
        params.append(("tenant", tenant))
    query = urllib.parse.urlencode(params)
    return urllib.parse.urlunsplit((ws_scheme, parsed.netloc, next_path, query, ""))


def _encode_client_frame(opcode: int, payload: bytes) -> bytes:
    """Encodes a single masked RFC 6455 client-to-server frame."""
    n = len(payload)
    mask = os.urandom(4)
    first = 0x80 | (opcode & 0x0F)
    if n < 126:
        head = struct.pack("!BB", first, 0x80 | n)
    elif n <= 0xFFFF:
        head = struct.pack("!BBH", first, 0x80 | 126, n)
    else:
        head = struct.pack("!BBQ", first, 0x80 | 127, n)
    masked = bytes(b ^ mask[i & 3] for i, b in enumerate(payload))
    return head + mask + masked


class _WsByteWriter:
    """Wraps outbound HTTP/2 bytes in masked RFC 6455 Binary frames (<= 64 KiB each)."""

    def __init__(self, writer: asyncio.StreamWriter) -> None:
        self._writer = writer
        self._close_sent = False

    def write(self, data: bytes) -> None:
        if self._writer.is_closing() or not data:
            return
        mv = memoryview(data)
        offset = 0
        total = len(data)
        while offset < total:
            end = min(offset + _WS_WRITE_CHUNK, total)
            self._writer.write(_encode_client_frame(0x2, bytes(mv[offset:end])))
            offset = end

    def send_pong(self, payload: bytes) -> None:
        if not self._writer.is_closing():
            self._writer.write(_encode_client_frame(0xA, payload))

    def send_close(self, code: int = 1000) -> None:
        if self._close_sent or self._writer.is_closing():
            return
        self._close_sent = True
        self._writer.write(_encode_client_frame(0x8, struct.pack("!H", code)))

    async def drain(self) -> None:
        if not self._writer.is_closing():
            await self._writer.drain()

    def is_closing(self) -> bool:
        return self._writer.is_closing()

    def close(self) -> None:
        self.send_close(1000)
        if not self._writer.is_closing():
            self._writer.close()


class _TransientError(Exception):
    pass


async def _dial_ws(
    ws_url: str,
    *,
    api_key: str | None,
    max_concurrency: int,
    connect_timeout: float,
    ssl_context: ssl.SSLContext | None,
) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    u = urllib.parse.urlsplit(ws_url)
    is_tls = u.scheme == "wss"
    host = u.hostname or ""
    port = u.port or (443 if is_tls else 80)
    tls_arg: ssl.SSLContext | None = None
    if is_tls:
        tls_arg = ssl_context if ssl_context is not None else ssl.create_default_context()

    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port, ssl=tls_arg, server_hostname=host if is_tls else None),
            timeout=connect_timeout,
        )
    except (OSError, asyncio.TimeoutError) as e:
        raise _TransientError(str(e) or type(e).__name__) from e

    ws_key = base64.b64encode(os.urandom(16)).decode("ascii")
    want_accept = base64.b64encode(hashlib.sha1((ws_key + _WS_GUID).encode("ascii")).digest()).decode("ascii")
    target = f"{u.path}?{u.query}" if u.query else u.path
    lines = [
        f"GET {target} HTTP/1.1",
        f"Host: {u.netloc}",
        "Connection: Upgrade",
        "Upgrade: websocket",
        "Sec-WebSocket-Version: 13",
        f"Sec-WebSocket-Key: {ws_key}",
        f"Sec-WebSocket-Protocol: {PULL_SUBPROTOCOL}",
        f"x-cairn-max-concurrency: {max_concurrency}",
    ]
    if api_key:
        lines.append(f"Authorization: Bearer {api_key}")
    req_bytes = ("\r\n".join(lines) + "\r\n\r\n").encode("latin-1")

    try:
        writer.write(req_bytes)
        await asyncio.wait_for(writer.drain(), timeout=connect_timeout)
        raw_head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=connect_timeout)
    except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError, asyncio.LimitOverrunError) as e:
        writer.close()
        raise _TransientError(str(e) or type(e).__name__) from e

    head_lines = raw_head.decode("latin-1").split("\r\n")
    status_parts = head_lines[0].split(" ", 2)
    if len(status_parts) < 2 or not status_parts[1].isdigit():
        writer.close()
        raise _TransientError(f"malformed HTTP response line: {head_lines[0]!r}")
    status = int(status_parts[1])
    headers: dict[str, str] = {}
    for line in head_lines[1:]:
        if not line:
            continue
        k, sep, v = line.partition(":")
        if sep:
            headers[k.strip().lower()] = v.strip()

    if status != 101:
        body = ""
        cl = headers.get("content-length", "")
        if cl.isdigit() and int(cl) > 0:
            to_read = min(int(cl), _REJECT_BODY_LIMIT)
            try:
                body = (await asyncio.wait_for(reader.readexactly(to_read), timeout=2.0)).decode(
                    "utf-8", errors="replace"
                )
            except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError):
                pass
        writer.close()
        if status in (400, 401, 403, 404):
            raise PullWorkerError(
                "REJECTED",
                f"server rejected pull worker with HTTP {status}: {body}",
                status=status,
                body=body,
            )
        raise _TransientError(f"HTTP {status}: {body[:200]}")

    if headers.get("sec-websocket-accept", "") != want_accept:
        writer.close()
        raise PullWorkerError("REJECTED", "server returned invalid Sec-WebSocket-Accept", status=status)
    proto = headers.get("sec-websocket-protocol", "")
    if proto != PULL_SUBPROTOCOL:
        writer.close()
        raise PullWorkerError(
            "REJECTED",
            f"server did not negotiate subprotocol {PULL_SUBPROTOCOL} (got {proto!r})",
            status=status,
        )
    return reader, writer


async def _ws_pump_incoming(
    raw_reader: asyncio.StreamReader,
    h2_reader: asyncio.StreamReader,
    ws_writer: _WsByteWriter,
) -> str:
    """Reads RFC 6455 frames from ``raw_reader`` and feeds binary bytes into ``h2_reader``."""
    frag_kind = 0  # 0=none, 1=text, 2=binary
    frag_bytes = 0
    try:
        while True:
            hdr = await raw_reader.readexactly(2)
            b0, b1 = hdr[0], hdr[1]
            fin = (b0 & 0x80) != 0
            rsv = b0 & 0x70
            opcode = b0 & 0x0F
            masked = (b1 & 0x80) != 0
            if rsv != 0:
                ws_writer.send_close(1002)
                return "unexpected RSV bits in WebSocket frame"

            length = b1 & 0x7F
            if length == 126:
                (length,) = struct.unpack("!H", await raw_reader.readexactly(2))
            elif length == 127:
                (length,) = struct.unpack("!Q", await raw_reader.readexactly(8))
            if length > _WS_MAX_FRAME_SIZE:
                ws_writer.send_close(1009)
                return "WebSocket frame exceeds max frame size"

            mask = await raw_reader.readexactly(4) if masked else b""
            payload = await raw_reader.readexactly(length) if length else b""
            if masked and payload:
                payload = bytes(b ^ mask[i & 3] for i, b in enumerate(payload))

            if opcode >= 0x8:
                if not fin or length > 125:
                    ws_writer.send_close(1002)
                    return "invalid WebSocket control frame"
                if opcode == 0x8:  # Close
                    ws_writer.send_close(1000)
                    return "server closed WebSocket"
                if opcode == 0x9:  # Ping -> Pong
                    ws_writer.send_pong(payload)
                    await ws_writer.drain()
                    continue
                if opcode == 0xA:  # Pong
                    continue
                ws_writer.send_close(1002)
                return f"unknown WebSocket control opcode {opcode}"

            if opcode == 0x2:  # Binary
                if frag_kind != 0:
                    ws_writer.send_close(1002)
                    return "unexpected binary frame during fragmented message"
                if payload:
                    h2_reader.feed_data(payload)
                if not fin:
                    frag_kind = 2
                    frag_bytes = length
            elif opcode == 0x1:  # Text (ignored per RFC 0009)
                if frag_kind != 0:
                    ws_writer.send_close(1002)
                    return "unexpected text frame during fragmented message"
                if not fin:
                    frag_kind = 1
                    frag_bytes = length
            elif opcode == 0x0:  # Continuation
                if frag_kind == 0:
                    ws_writer.send_close(1002)
                    return "unexpected continuation frame"
                frag_bytes += length
                if frag_bytes > _WS_MAX_MESSAGE_SIZE:
                    ws_writer.send_close(1009)
                    return "fragmented WebSocket message exceeds max size"
                if frag_kind == 2 and payload:
                    h2_reader.feed_data(payload)
                if fin:
                    frag_kind = 0
                    frag_bytes = 0
            else:
                ws_writer.send_close(1002)
                return f"unknown WebSocket data opcode {opcode}"
    except (asyncio.IncompleteReadError, ConnectionError, OSError) as e:
        return str(e) or "tunnel closed"
    finally:
        h2_reader.feed_eof()


def _reconnect_delay(attempt: int, min_s: float, max_s: float) -> float:
    shift = min(max(attempt - 1, 0), 16)
    exp = min(min_s * (2**shift), max_s)
    jitter = random.random() * (exp / 2.0)
    return min(exp + jitter, max_s)


class PullWorker:
    """Running outbound pull-mode worker. Use ``await worker.close()`` or ``async with``."""

    def __init__(
        self,
        endpoint: Endpoint,
        ws_url: str,
        *,
        api_key: str | None,
        max_concurrency: int,
        reconnect_min_backoff: float,
        reconnect_max_backoff: float,
        drain_timeout: float,
        connect_timeout: float,
        ssl_context: ssl.SSLContext | None,
        on_connect: Callable[[str, int], None] | None,
        on_disconnect: Callable[[str, float | None], None] | None,
    ) -> None:
        self._endpoint = endpoint
        self._ws_url = ws_url
        self._api_key = api_key
        self._max_concurrency = max(1, max_concurrency)
        self._min_backoff = max(0.01, reconnect_min_backoff)
        self._max_backoff = max(self._min_backoff, reconnect_max_backoff)
        self._drain_timeout = max(0.1, drain_timeout)
        self._connect_timeout = max(0.5, connect_timeout)
        self._ssl_context = ssl_context
        self._on_connect = on_connect
        self._on_disconnect = on_disconnect
        self._stop = asyncio.Event()
        self._ready = asyncio.Event()
        self._fatal: BaseException | None = None
        self._task: asyncio.Task[None] = asyncio.get_running_loop().create_task(self._loop())
        # Retrieve fatal exceptions if the caller only awaits `wait_ready()` / `connect_worker()`.
        self._task.add_done_callback(lambda t: None if t.cancelled() else t.exception())

    async def wait_ready(self) -> None:
        """Waits until the first tunnel connects, or raises on fatal rejection/error."""
        await self._ready.wait()
        if self._fatal is not None:
            raise self._fatal

    async def wait(self) -> None:
        """Waits until the worker exits (after ``close()`` or fatal rejection)."""
        await self._task

    async def close(self) -> None:
        """Initiates graceful HTTP/2 GOAWAY drain and closes the worker."""
        self._stop.set()
        try:
            await self._task
        except PullWorkerError:
            pass

    async def __aenter__(self) -> PullWorker:
        await self.wait_ready()
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()

    async def _sleep_or_stop(self, seconds: float) -> None:
        if self._stop.is_set() or seconds <= 0:
            return
        try:
            await asyncio.wait_for(self._stop.wait(), timeout=seconds)
        except asyncio.TimeoutError:
            pass

    async def _loop(self) -> None:
        from ._h2 import _Session

        attempt = 0
        try:
            while not self._stop.is_set():
                dial_task = asyncio.create_task(
                    _dial_ws(
                        self._ws_url,
                        api_key=self._api_key,
                        max_concurrency=self._max_concurrency,
                        connect_timeout=self._connect_timeout,
                        ssl_context=self._ssl_context,
                    )
                )
                stop_task = asyncio.create_task(self._stop.wait())
                done, _ = await asyncio.wait(
                    {dial_task, stop_task}, return_when=asyncio.FIRST_COMPLETED
                )
                if stop_task in done and not dial_task.done():
                    dial_task.cancel()
                    try:
                        await dial_task
                    except (asyncio.CancelledError, Exception):
                        pass
                    self._ready.set()
                    return
                stop_task.cancel()
                try:
                    raw_reader, raw_writer = dial_task.result()
                except PullWorkerError as e:
                    self._fatal = e
                    self._ready.set()
                    raise
                except _TransientError as e:
                    if self._stop.is_set():
                        self._ready.set()
                        return
                    attempt += 1
                    delay = _reconnect_delay(attempt, self._min_backoff, self._max_backoff)
                    if self._on_disconnect is not None:
                        self._on_disconnect(str(e), delay)
                    await self._sleep_or_stop(delay)
                    continue

                connected_at = time.monotonic()
                if self._on_connect is not None:
                    self._on_connect(self._ws_url, attempt)
                self._ready.set()

                ws_writer = _WsByteWriter(raw_writer)
                h2_reader = asyncio.StreamReader(limit=256 << 10)
                session = _Session(
                    self._endpoint, ws_writer, max_concurrency=self._max_concurrency
                )
                pump_task = asyncio.create_task(_ws_pump_incoming(raw_reader, h2_reader, ws_writer))
                h2_task = asyncio.create_task(session.run(h2_reader))
                stop_wait = asyncio.create_task(self._stop.wait())

                done, _ = await asyncio.wait(
                    {pump_task, h2_task, stop_wait}, return_when=asyncio.FIRST_COMPLETED
                )

                reason = "tunnel closed"
                if stop_wait in done:
                    await session.drain(self._drain_timeout)
                    pump_task.cancel()
                    h2_task.cancel()
                    await asyncio.gather(pump_task, h2_task, return_exceptions=True)
                    ws_writer.close()
                    if self._on_disconnect is not None:
                        self._on_disconnect("closed", None)
                    return

                stop_wait.cancel()
                if pump_task in done and not pump_task.cancelled():
                    reason = pump_task.result()
                else:
                    pump_task.cancel()
                h2_task.cancel()
                await asyncio.gather(pump_task, h2_task, return_exceptions=True)
                ws_writer.close()

                if self._stop.is_set():
                    if self._on_disconnect is not None:
                        self._on_disconnect(reason, None)
                    return

                attempt = 1 if (time.monotonic() - connected_at) >= _HEALTHY_SESSION_MIN_S else attempt + 1
                delay = _reconnect_delay(attempt, self._min_backoff, self._max_backoff)
                if self._on_disconnect is not None:
                    self._on_disconnect(reason, delay)
                await self._sleep_or_stop(delay)
        finally:
            self._ready.set()


async def connect_worker(
    services: Iterable[AnyService] | Endpoint,
    *,
    url: str,
    pool: str,
    api_key: str | None = None,
    tenant: str | None = None,
    activate: bool = True,
    max_concurrency: int = 100,
    reconnect_min_backoff: float = 0.25,
    reconnect_max_backoff: float = 15.0,
    drain_timeout: float = 30.0,
    connect_timeout: float = 20.0,
    ssl_context: ssl.SSLContext | None = None,
    on_connect: Callable[[str, int], None] | None = None,
    on_disconnect: Callable[[str, float | None], None] | None = None,
    **endpoint_options: Any,
) -> PullWorker:
    """Connects services outbound to Cairnflow's ``GET /workers/connect`` (RFC 0009).

    Defaults ``protocol_mode`` to ``'BIDI_STREAM'`` when passing raw ``services`` (pull tunnels
    carry HTTP/2 natively with no TLS proxy buffering). Requires the ``h2`` extra
    (``pip install 'cairnflow[bidi]'``).
    """
    # Fail fast with a clear ImportError if the optional `h2` dependency is missing.
    from ._h2 import _Session as _check_h2  # noqa: F401

    ws_url = build_worker_ws_url(url, pool=pool, activate=activate, tenant=tenant)
    if isinstance(services, Endpoint):
        endpoint = services
    else:
        endpoint_options.setdefault("protocol_mode", "BIDI_STREAM")
        endpoint = Endpoint(services, **endpoint_options)
    if endpoint.verifier is None:
        warn_unverified("connect_worker()")
    worker = PullWorker(
        endpoint,
        ws_url,
        api_key=api_key,
        max_concurrency=max_concurrency,
        reconnect_min_backoff=reconnect_min_backoff,
        reconnect_max_backoff=reconnect_max_backoff,
        drain_timeout=drain_timeout,
        connect_timeout=connect_timeout,
        ssl_context=ssl_context,
        on_connect=on_connect,
        on_disconnect=on_disconnect,
    )
    await worker.wait_ready()
    return worker


async def run_worker(
    services: Iterable[AnyService] | Endpoint,
    *,
    url: str,
    pool: str,
    **kwargs: Any,
) -> None:
    """Connects a pull-mode worker and runs until cancelled (draining gracefully on cancellation)."""
    worker = await connect_worker(services, url=url, pool=pool, **kwargs)
    try:
        await worker.wait()
    finally:
        await worker.close()
