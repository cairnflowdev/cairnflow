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
_H2_PING_INTERVAL_S = 20.0
_H2_PING_TIMEOUT_S = 10.0
_WS_PIPE_HIGH_WATER = 256 << 10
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


def _validate_api_key(api_key: str | None) -> None:
    if not api_key:
        return
    # Reject CR, LF, NUL, whitespace, control bytes, and non-ASCII characters so
    # an API key can never inject or split HTTP/1.1 upgrade headers.
    for ch in api_key:
        code = ord(ch)
        if code < 0x21 or code >= 0x7F:
            raise PullWorkerError(
                "INVALID_CONFIG",
                "api_key must contain printable ASCII characters without whitespace or control bytes",
            )


def _has_control_or_space(s: str) -> bool:
    return any(ord(ch) <= 0x20 or ord(ch) == 0x7F for ch in s)


def _format_host_header(host: str, port: int | None) -> str:
    bracketed = f"[{host}]" if ":" in host and not host.startswith("[") else host
    return f"{bracketed}:{port}" if port is not None else bracketed


def build_worker_ws_url(
    server_url: str,
    *,
    pool: str,
    activate: bool = True,
    tenant: str | None = None,
    revision: str | None = None,
) -> str:
    """Validates inputs and builds the ``ws://`` or ``wss://`` URL for ``GET /workers/connect``."""
    if not _POOL_RE.match(pool):
        raise PullWorkerError(
            "INVALID_CONFIG",
            "pool name must be 1..=128 ASCII characters in [A-Za-z0-9._-]",
        )
    rev = revision.strip() if revision is not None else None
    if rev and not _POOL_RE.match(rev):
        raise PullWorkerError(
            "INVALID_CONFIG",
            "revision must be 1..=128 ASCII characters in [A-Za-z0-9._-]",
        )
    trimmed_url = server_url.strip()
    if _has_control_or_space(trimmed_url):
        raise PullWorkerError(
            "INVALID_CONFIG",
            "url must not contain whitespace or control characters",
        )
    parsed = urllib.parse.urlsplit(trimmed_url)
    if parsed.username is not None or parsed.password is not None:
        raise PullWorkerError("INVALID_CONFIG", "url must not contain userinfo")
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
    if not parsed.hostname:
        raise PullWorkerError("INVALID_CONFIG", "url is missing host")
    try:
        port = parsed.port
    except ValueError as e:
        raise PullWorkerError("INVALID_CONFIG", f"invalid port in url: {e}") from e
    host_netloc = _format_host_header(parsed.hostname, port)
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
    if rev:
        params.append(("revision", rev))
    query = urllib.parse.urlencode(params)
    return urllib.parse.urlunsplit((ws_scheme, host_netloc, next_path, query, ""))


def _xor_mask(payload: bytes, mask: bytes) -> bytes:
    """Fast stdlib XOR masking via C-speed big-integer bitwise XOR."""
    n = len(payload)
    if n == 0:
        return b""
    repeated = (mask * ((n + 3) // 4))[:n]
    return (int.from_bytes(payload, "big") ^ int.from_bytes(repeated, "big")).to_bytes(n, "big")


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
    return head + mask + _xor_mask(payload, mask)


async def _close_writer(writer: asyncio.StreamWriter) -> None:
    if not writer.is_closing():
        writer.close()
    try:
        await asyncio.wait_for(writer.wait_closed(), timeout=0.5)
    except (OSError, asyncio.TimeoutError, asyncio.CancelledError):
        pass


class _BoundedBytePipe:
    """Backpressure-aware async byte pipe between ``_ws_pump_incoming`` and ``_Session.run``."""

    def __init__(self, high_water: int = _WS_PIPE_HIGH_WATER) -> None:
        self._high_water = max(4096, high_water)
        self._queue: asyncio.Queue[bytes | None] = asyncio.Queue()
        self._buffered = 0
        self._eof = False
        self._space = asyncio.Event()
        self._space.set()

    async def feed(self, data: bytes) -> None:
        if not data or self._eof:
            return
        while self._buffered >= self._high_water and not self._eof:
            await self._space.wait()
        if self._eof:
            return
        self._buffered += len(data)
        if self._buffered >= self._high_water:
            self._space.clear()
        self._queue.put_nowait(data)

    def feed_eof(self) -> None:
        if self._eof:
            return
        self._eof = True
        self._space.set()
        self._queue.put_nowait(None)

    async def read(self, n: int = -1) -> bytes:
        del n
        item = await self._queue.get()
        if item is None:
            return b""
        self._buffered = max(0, self._buffered - len(item))
        if self._buffered < self._high_water:
            self._space.set()
        return item


class _WsByteWriter:
    """Wraps outbound HTTP/2 bytes in masked RFC 6455 Binary frames (<= 64 KiB each)."""

    def __init__(self, writer: asyncio.StreamWriter) -> None:
        self._writer = writer
        self._close_sent = False

    def write(self, data: bytes) -> None:
        if self._close_sent or self._writer.is_closing() or not data:
            return
        mv = memoryview(data)
        offset = 0
        total = len(data)
        while offset < total:
            end = min(offset + _WS_WRITE_CHUNK, total)
            self._writer.write(_encode_client_frame(0x2, bytes(mv[offset:end])))
            offset = end

    def send_pong(self, payload: bytes) -> None:
        if not self._close_sent and not self._writer.is_closing():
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

    async def wait_closed(self) -> None:
        await _close_writer(self._writer)


class _TransientError(Exception):
    pass


async def _read_chunked_body(reader: asyncio.StreamReader, limit: int, deadline: float) -> bytes:
    out = bytearray()
    while len(out) < limit:
        rem = max(0.05, deadline - time.monotonic())
        size_line = await asyncio.wait_for(reader.readuntil(b"\r\n"), timeout=rem)
        size_str = size_line[:-2].split(b";", 1)[0].strip()
        chunk_len = int(size_str, 16)
        if chunk_len == 0:
            break
        rem = max(0.05, deadline - time.monotonic())
        chunk = await asyncio.wait_for(reader.readexactly(chunk_len + 2), timeout=rem)
        take = min(chunk_len, limit - len(out))
        out += chunk[:take]
    return bytes(out)


async def _dial_ws(
    ws_url: str,
    *,
    api_key: str | None,
    max_concurrency: int,
    connect_timeout: float,
    ssl_context: ssl.SSLContext | None,
) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    _validate_api_key(api_key)
    u = urllib.parse.urlsplit(ws_url)
    is_tls = u.scheme == "wss"
    host = u.hostname or ""
    if not host:
        raise PullWorkerError("INVALID_CONFIG", "url is missing host")
    try:
        explicit_port = u.port
    except ValueError as e:
        raise PullWorkerError("INVALID_CONFIG", f"invalid port in url: {e}") from e
    port = explicit_port or (443 if is_tls else 80)
    tls_arg: ssl.SSLContext | None = None
    if is_tls:
        tls_arg = ssl_context if ssl_context is not None else ssl.create_default_context()

    deadline = time.monotonic() + connect_timeout

    def remaining() -> float:
        rem = deadline - time.monotonic()
        if rem <= 0:
            raise asyncio.TimeoutError("pull worker WebSocket connect timed out")
        return rem

    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port, ssl=tls_arg, server_hostname=host if is_tls else None),
            timeout=remaining(),
        )
    except (OSError, asyncio.TimeoutError) as e:
        raise _TransientError(str(e) or type(e).__name__) from e

    ws_key = base64.b64encode(os.urandom(16)).decode("ascii")
    want_accept = base64.b64encode(hashlib.sha1((ws_key + _WS_GUID).encode("ascii")).digest()).decode("ascii")
    target = f"{u.path}?{u.query}" if u.query else u.path
    host_hdr = _format_host_header(host, explicit_port)
    lines = [
        f"GET {target} HTTP/1.1",
        f"Host: {host_hdr}",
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
        await asyncio.wait_for(writer.drain(), timeout=remaining())
        raw_head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=remaining())
    except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError, asyncio.LimitOverrunError) as e:
        await _close_writer(writer)
        raise _TransientError(str(e) or type(e).__name__) from e
    except BaseException:
        await _close_writer(writer)
        raise

    head_lines = raw_head.decode("latin-1").split("\r\n")
    status_parts = head_lines[0].split(" ", 2)
    if (
        len(status_parts) < 2
        or not status_parts[0].startswith("HTTP/1.")
        or not status_parts[1].isdigit()
    ):
        await _close_writer(writer)
        raise _TransientError(f"malformed HTTP response line: {head_lines[0]!r}")
    status = int(status_parts[1])
    headers: dict[str, str] = {}
    for line in head_lines[1:]:
        if not line:
            continue
        k, sep, v = line.partition(":")
        if sep:
            lk = k.strip().lower()
            val = v.strip()
            headers[lk] = f"{headers[lk]}, {val}" if lk in headers else val

    if status != 101:
        body = ""
        body_deadline = min(deadline, time.monotonic() + 2.0)
        cl = headers.get("content-length", "")
        te = headers.get("transfer-encoding", "").lower()
        try:
            if cl.isdigit() and int(cl) > 0:
                to_read = min(int(cl), _REJECT_BODY_LIMIT)
                rem = max(0.05, body_deadline - time.monotonic())
                body = (await asyncio.wait_for(reader.readexactly(to_read), timeout=rem)).decode(
                    "utf-8", errors="replace"
                )
            elif "chunked" in te:
                raw_body = await _read_chunked_body(reader, _REJECT_BODY_LIMIT, body_deadline)
                body = raw_body.decode("utf-8", errors="replace")
            elif not cl:
                rem = max(0.05, min(0.5, body_deadline - time.monotonic()))
                body = (await asyncio.wait_for(reader.read(_REJECT_BODY_LIMIT), timeout=rem)).decode(
                    "utf-8", errors="replace"
                )
        except (OSError, ValueError, asyncio.TimeoutError, asyncio.IncompleteReadError, asyncio.LimitOverrunError):
            pass
        await _close_writer(writer)
        if status in (400, 401, 403, 404):
            raise PullWorkerError(
                "REJECTED",
                f"server rejected pull worker with HTTP {status}: {body}",
                status=status,
                body=body,
            )
        raise _TransientError(f"HTTP {status}: {body[:200]}")

    upgrade = headers.get("upgrade", "").lower()
    conn_tokens = {tok.strip().lower() for tok in headers.get("connection", "").split(",")}
    if upgrade != "websocket" or "upgrade" not in conn_tokens:
        await _close_writer(writer)
        raise PullWorkerError(
            "REJECTED",
            "server returned invalid WebSocket Upgrade/Connection headers",
            status=status,
        )
    if headers.get("sec-websocket-accept", "") != want_accept:
        await _close_writer(writer)
        raise PullWorkerError("REJECTED", "server returned invalid Sec-WebSocket-Accept", status=status)
    proto = headers.get("sec-websocket-protocol", "")
    if proto != PULL_SUBPROTOCOL:
        await _close_writer(writer)
        raise PullWorkerError(
            "REJECTED",
            f"server did not negotiate subprotocol {PULL_SUBPROTOCOL} (got {proto!r})",
            status=status,
        )
    return reader, writer


async def _ws_pump_incoming(
    raw_reader: asyncio.StreamReader,
    h2_pipe: _BoundedBytePipe,
    ws_writer: _WsByteWriter,
) -> str:
    """Reads RFC 6455 frames from ``raw_reader`` and feeds binary bytes into ``h2_pipe``."""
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
            if masked:
                # RFC 6455 §5.1: a server MUST NOT mask frames sent to a client.
                ws_writer.send_close(1002)
                return "server sent masked WebSocket frame"

            length = b1 & 0x7F
            if length == 126:
                (length,) = struct.unpack("!H", await raw_reader.readexactly(2))
            elif length == 127:
                (length,) = struct.unpack("!Q", await raw_reader.readexactly(8))
            if length > _WS_MAX_FRAME_SIZE:
                ws_writer.send_close(1009)
                return "WebSocket frame exceeds max frame size"

            payload = await raw_reader.readexactly(length) if length else b""

            if opcode >= 0x8:
                if not fin or length > 125:
                    ws_writer.send_close(1002)
                    return "invalid WebSocket control frame"
                if opcode == 0x8:  # Close
                    if length == 1:
                        ws_writer.send_close(1002)
                        return "invalid 1-byte WebSocket close frame"
                    if length >= 2:
                        (code,) = struct.unpack("!H", payload[:2])
                        close_reason = payload[2:].decode("utf-8", errors="replace")
                        ws_writer.send_close(1000)
                        if code in (4401, 4403, 4410):
                            raise PullWorkerError(
                                "REJECTED",
                                f"server closed pull worker with code {code}: {close_reason}",
                                status=code,
                                body=close_reason,
                            )
                        return (
                            f"server closed WebSocket ({code}: {close_reason})"
                            if close_reason
                            else "server closed WebSocket"
                        )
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
                    await h2_pipe.feed(payload)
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
                    await h2_pipe.feed(payload)
                if fin:
                    frag_kind = 0
                    frag_bytes = 0
            else:
                ws_writer.send_close(1002)
                return f"unknown WebSocket data opcode {opcode}"
    except (asyncio.IncompleteReadError, ConnectionError, OSError) as e:
        return str(e) or "tunnel closed"
    finally:
        h2_pipe.feed_eof()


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
        ping_interval: float = _H2_PING_INTERVAL_S,
        ping_timeout: float = _H2_PING_TIMEOUT_S,
    ) -> None:
        _validate_api_key(api_key)
        self._endpoint = endpoint
        self._ws_url = ws_url
        self._api_key = api_key
        self._max_concurrency = max(1, max_concurrency)
        self._min_backoff = max(0.01, reconnect_min_backoff)
        self._max_backoff = max(self._min_backoff, reconnect_max_backoff)
        self._drain_timeout = max(0.1, drain_timeout)
        self._connect_timeout = max(0.5, connect_timeout)
        self._ping_interval = ping_interval
        self._ping_timeout = ping_timeout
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
        attempt = 0
        try:
            from ._h2 import _Session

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

                if self._stop.is_set():
                    await _close_writer(raw_writer)
                    self._ready.set()
                    return

                connected_at = time.monotonic()
                if self._on_connect is not None:
                    self._on_connect(self._ws_url, attempt)
                self._ready.set()

                if self._stop.is_set():
                    await _close_writer(raw_writer)
                    if self._on_disconnect is not None:
                        self._on_disconnect("closed", None)
                    return

                ws_writer = _WsByteWriter(raw_writer)
                h2_pipe = _BoundedBytePipe(_WS_PIPE_HIGH_WATER)
                session = _Session(
                    self._endpoint,
                    ws_writer,
                    max_concurrency=self._max_concurrency,
                    ping_interval=self._ping_interval,
                    ping_timeout=self._ping_timeout,
                )
                pump_task = asyncio.create_task(_ws_pump_incoming(raw_reader, h2_pipe, ws_writer))
                h2_task = asyncio.create_task(session.run(h2_pipe))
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
                    await ws_writer.wait_closed()
                    if self._on_disconnect is not None:
                        self._on_disconnect("closed", None)
                    return

                stop_wait.cancel()
                fatal_close: PullWorkerError | None = None
                if pump_task in done and not pump_task.cancelled():
                    try:
                        reason = pump_task.result()
                    except PullWorkerError as e:
                        fatal_close = e
                        reason = str(e)
                else:
                    pump_task.cancel()
                h2_task.cancel()
                await asyncio.gather(pump_task, h2_task, return_exceptions=True)
                ws_writer.close()
                await ws_writer.wait_closed()

                if fatal_close is not None:
                    self._fatal = fatal_close
                    if self._on_disconnect is not None:
                        self._on_disconnect(reason, None)
                    raise fatal_close

                if self._stop.is_set():
                    if self._on_disconnect is not None:
                        self._on_disconnect(reason, None)
                    return

                attempt = 1 if (time.monotonic() - connected_at) >= _HEALTHY_SESSION_MIN_S else attempt + 1
                delay = _reconnect_delay(attempt, self._min_backoff, self._max_backoff)
                if self._on_disconnect is not None:
                    self._on_disconnect(reason, delay)
                await self._sleep_or_stop(delay)
        except Exception as e:
            if self._fatal is None:
                self._fatal = e
            raise
        finally:
            self._ready.set()


async def connect_worker(
    services: Iterable[AnyService] | Endpoint,
    *,
    url: str,
    pool: str,
    api_key: str | None = None,
    tenant: str | None = None,
    revision: str | None = None,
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
    carry HTTP/2 natively with no TLS proxy buffering).
    """
    from ._h2 import _Session as _check_h2  # noqa: F401

    _validate_api_key(api_key)
    eff_rev = revision if revision is not None else (os.environ.get("CAIRNFLOW_WORKER_REVISION") or "").strip() or None
    ws_url = build_worker_ws_url(url, pool=pool, activate=activate, tenant=tenant, revision=eff_rev)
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
