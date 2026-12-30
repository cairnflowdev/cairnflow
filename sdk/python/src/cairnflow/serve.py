# Copyright (c) The Cairnflow Authors
# SPDX-License-Identifier: Apache-2.0
"""A small HTTP/1.1 server on ``asyncio.start_server``: run an endpoint with no
dependency at all. For production behind your own stack, use the ASGI app
(``cairnflow.app``) with uvicorn or hypercorn instead.

::

    import asyncio, cairnflow
    asyncio.run(cairnflow.serve([greeter], port=9080))
"""

from __future__ import annotations

import asyncio
import logging
import warnings
from collections.abc import Iterable
from typing import Any

from .endpoint import MAX_REQUEST_BODY, Answer, BodyTooLarge, Endpoint
from .service import AnyService

log = logging.getLogger("cairnflow")

_MAX_HEADER = 64 << 10
_HEAD_TIMEOUT = 10.0
_BODY_TIMEOUT = 300.0
_IDLE_TIMEOUT = 120.0
_SHUTDOWN_GRACE = 30.0
_REASONS = {200: "OK", 400: "Bad Request", 401: "Unauthorized", 404: "Not Found", 408: "Request Timeout", 409: "Conflict",
            413: "Payload Too Large", 415: "Unsupported Media Type", 500: "Internal Server Error"}


_warned = False


def warn_unverified(who: str) -> None:
    """Said once per process: an endpoint without ``identity_keys`` runs anyone's journal."""
    global _warned
    if _warned:
        return
    _warned = True
    warnings.warn(
        f"{who} has no identity_keys: anyone who can reach this endpoint can run your handlers on a forged "
        "journal, input and state (real side effects on fake data). Without them the REQUEST_RESPONSE replay "
        "cache stays off, and segmented values (wire v6, which make the endpoint fetch segment URLs from "
        "Start.segment_urls) are only served when segment_origins lists the runtime's value read origins. "
        "Set identity_keys to the kid listed at the runtime's GET /identity",
        UserWarning,
        stacklevel=3,
    )


class _BadRequest(Exception):
    pass


async def _read_head(reader: asyncio.StreamReader) -> tuple[str, str, dict[str, str]] | None:
    try:
        raw = await reader.readuntil(b"\r\n\r\n")
    except asyncio.IncompleteReadError as e:
        if e.partial.strip():
            raise _BadRequest("truncated request head") from None
        return None
    except asyncio.LimitOverrunError:
        raise _BadRequest("request head too large") from None
    lines = raw.decode("latin-1").split("\r\n")
    parts = lines[0].split(" ")
    if len(parts) != 3 or not parts[2].startswith("HTTP/1."):
        raise _BadRequest("malformed request line")
    headers: dict[str, str] = {}
    for line in lines[1:]:
        if not line:
            continue
        name, sep, value = line.partition(":")
        if not sep:
            raise _BadRequest("malformed header line")
        key = name.strip().lower()
        headers[key] = f"{headers[key]}, {value.strip()}" if key in headers else value.strip()
    return parts[0].upper(), parts[1], headers


async def _read_body(reader: asyncio.StreamReader, headers: dict[str, str]) -> bytes:
    if "chunked" in headers.get("transfer-encoding", "").lower():
        out = bytearray()
        while True:
            size_line = await reader.readuntil(b"\r\n")
            size = int(size_line.split(b";")[0].strip(), 16)
            if size == 0:
                await reader.readuntil(b"\r\n")  # trailer end (no trailers expected)
                return bytes(out)
            if len(out) + size > MAX_REQUEST_BODY:
                raise BodyTooLarge()
            out += await reader.readexactly(size)
            await reader.readexactly(2)
    length = int(headers.get("content-length", "0") or "0")
    if length > MAX_REQUEST_BODY:
        raise BodyTooLarge()
    return await reader.readexactly(length) if length else b""


def _has_body(headers: dict[str, str]) -> bool:
    """Whether the request carries a body (any ``transfer-encoding``, or a length that is not 0)."""
    if "transfer-encoding" in headers:
        return True
    return headers.get("content-length", "").strip() not in ("", "0")


def _response(answer: Answer, keep_alive: bool) -> bytes:
    head = [
        f"HTTP/1.1 {answer.status} {_REASONS.get(answer.status, 'Unknown')}",
        f"content-type: {answer.content_type}",
        f"content-length: {len(answer.body)}",
        f"connection: {'keep-alive' if keep_alive else 'close'}",
    ]
    head += [f"{k}: {v}" for k, v in answer.headers.items()]
    return ("\r\n".join(head) + "\r\n\r\n").encode("latin-1") + answer.body


class _BodyTimeout(Exception):
    pass


async def _connection(
    endpoint: Endpoint,
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    *,
    head_timeout: float | None = None,
    body_timeout: float | None = None,
    idle_timeout: float | None = None,
    active: set[asyncio.Task[Any]] | None = None,
    closing: asyncio.Event | None = None,
) -> None:
    task = asyncio.current_task()
    if active is not None and task is not None:
        active.add(task)
    ht = _HEAD_TIMEOUT if head_timeout is None else head_timeout
    bt = _BODY_TIMEOUT if body_timeout is None else body_timeout
    it = _IDLE_TIMEOUT if idle_timeout is None else idle_timeout
    first_request = True
    try:
        while True:
            if closing is not None and closing.is_set():
                break
            try:
                if closing is not None:
                    read_task: asyncio.Task[Any] = asyncio.create_task(_read_head(reader))
                    close_task: asyncio.Task[Any] = asyncio.create_task(closing.wait())
                    try:
                        done, pending = await asyncio.wait(
                            (read_task, close_task),
                            timeout=ht if first_request else it,
                            return_when=asyncio.FIRST_COMPLETED,
                        )
                        for p in pending:
                            p.cancel()
                        if pending:
                            await asyncio.gather(*pending, return_exceptions=True)
                        if not done:
                            raise asyncio.TimeoutError
                        if close_task in done and read_task not in done:
                            break
                        head = read_task.result()
                    except BaseException:
                        read_task.cancel()
                        close_task.cancel()
                        raise
                else:
                    head = await asyncio.wait_for(_read_head(reader), timeout=ht if first_request else it)
            except asyncio.TimeoutError:
                if first_request:
                    writer.write(_response(Answer(408, "text/plain", b"request header timeout"), False))
                    try:
                        await writer.drain()
                    except ConnectionError:
                        pass
                break
            except _BadRequest as e:
                writer.write(_response(Answer(400, "text/plain", str(e).encode()), False))
                break
            first_request = False
            if head is None:
                break
            method, target, headers = head
            path = target.split("?", 1)[0]
            consumed: list[bool] = []

            async def body() -> bytes:
                consumed.append(True)
                try:
                    return await asyncio.wait_for(_read_body(reader, headers), timeout=bt)
                except asyncio.TimeoutError as e:
                    raise _BodyTimeout() from e

            try:
                answer = await endpoint.answer(method, path, headers, body)
            except _BodyTimeout:
                writer.write(_response(Answer(408, "text/plain", b"request body timeout"), False))
                try:
                    await writer.drain()
                except ConnectionError:
                    pass
                break
            except Exception as e:  # noqa: BLE001 - one request's failure, not the server's
                log.exception("cairnflow: request %s %s failed", method, path)
                answer = Answer(500, "application/json", f'{{"error":"{type(e).__name__}"}}'.encode())
            keep = headers.get("connection", "").lower() != "close"
            if not consumed and _has_body(headers):
                # The body was not read (an early 404/415): close the connection rather than
                # read up to MAX_REQUEST_BODY of a request nothing has verified.
                keep = False
            writer.write(_response(answer, keep))
            await writer.drain()
            if not keep:
                break
    except (ConnectionError, asyncio.IncompleteReadError):
        pass
    finally:
        if active is not None and task is not None:
            active.discard(task)
        writer.close()


async def start(
    services: Iterable[AnyService] | Endpoint,
    *,
    host: str = "127.0.0.1",
    port: int = 9080,
    head_timeout: float | None = None,
    body_timeout: float | None = None,
    idle_timeout: float | None = None,
    **endpoint_options: Any,
) -> asyncio.Server:
    """Starts serving and returns the ``asyncio.Server`` (``port=0`` picks a free port)."""
    endpoint = services if isinstance(services, Endpoint) else Endpoint(services, **endpoint_options)
    if endpoint.verifier is None:
        warn_unverified("serve()")
    if endpoint.mode != "REQUEST_RESPONSE":
        from ._h2 import start_bidi

        return await start_bidi(
            endpoint,
            host=host,
            port=port,
            head_timeout=head_timeout,
            body_timeout=body_timeout,
            idle_timeout=idle_timeout,
        )
    active: set[asyncio.Task[Any]] = set()
    closing = asyncio.Event()
    server = await asyncio.start_server(
        lambda r, w: _connection(
            endpoint,
            r,
            w,
            head_timeout=head_timeout,
            body_timeout=body_timeout,
            idle_timeout=idle_timeout,
            active=active,
            closing=closing,
        ),
        host,
        port,
        limit=_MAX_HEADER,
    )
    server._cairn_active = active  # type: ignore[attr-defined]
    server._cairn_closing = closing  # type: ignore[attr-defined]
    return server


async def serve(
    services: Iterable[AnyService] | Endpoint,
    *,
    host: str = "127.0.0.1",
    port: int = 9080,
    shutdown_grace: float = _SHUTDOWN_GRACE,
    **endpoint_options: Any,
) -> None:
    """Serves until cancelled, then drains active connections/sessions cleanly."""
    server = await start(services, host=host, port=port, **endpoint_options)
    addr = server.sockets[0].getsockname() if server.sockets else (host, port)
    log.info("cairnflow endpoint listening on %s:%s", addr[0], addr[1])
    try:
        await server.serve_forever()
    finally:
        server.close()
        closing = getattr(server, "_cairn_closing", None)
        if closing is not None:
            closing.set()
        sessions = getattr(server, "_cairn_sessions", None)
        if sessions:
            await asyncio.gather(*(s.drain(shutdown_grace) for s in list(sessions)), return_exceptions=True)
        active = getattr(server, "_cairn_active", None)
        if active:
            pending = list(active)
            if pending:
                _, still = await asyncio.wait(pending, timeout=shutdown_grace)
                for t in still:
                    t.cancel()
                if still:
                    await asyncio.gather(*still, return_exceptions=True)
        await server.wait_closed()
