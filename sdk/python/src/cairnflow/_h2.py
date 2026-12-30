# Copyright (c) The Cairnflow Authors
# SPDX-License-Identifier: Apache-2.0
"""``BIDI_STREAM`` transport: h2c with prior knowledge, on the same port as HTTP/1.1.

``/discover`` always runs over HTTP/1.1 (section 4), so one port serves both: the first
bytes of a connection are compared with the 24-byte HTTP/2 preface. Uses ``h2`` (installed
by default with ``cairnflow``).
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import zlib
from typing import Any, Protocol

from ._bidi import FrameSplitter, QueueStream, run_bidi
from ._wire import FrameError
from .endpoint import DISCOVERY_V1, INVOCATION_V1, MAX_REQUEST_BODY, BodyTooLarge, Endpoint
from .identity import DISCOVER_JTI

try:
    from h2.config import H2Configuration
    from h2.connection import H2Connection
    from h2.errors import ErrorCodes
    from h2.events import (
        ConnectionTerminated,
        DataReceived,
        PingAckReceived,
        RequestReceived,
        StreamEnded,
        StreamReset,
        WindowUpdated,
    )
    from h2.exceptions import ProtocolError, StreamClosedError
    from h2.settings import SettingCodes
    from hyperframe.frame import GoAwayFrame
except ImportError as e:  # pragma: no cover - exercised only if h2 was uninstalled
    raise ImportError(
        "BIDI_STREAM and pull mode require the h2 dependency (installed by default with cairnflow; "
        "push serve() can also use protocol_mode='REQUEST_RESPONSE')"
    ) from e


class _ByteReader(Protocol):
    async def read(self, n: int = -1) -> bytes: ...


class _ByteWriter(Protocol):
    def write(self, data: bytes) -> Any: ...
    async def drain(self) -> None: ...
    def is_closing(self) -> bool: ...
    def close(self) -> None: ...


class _RrStream:
    def __init__(self, sid: int, method: str, path: str, headers: dict[str, str]) -> None:
        self.sid = sid
        self.method = method
        self.path = path
        self.headers = headers
        self.buf = bytearray()
        self.too_large = False

log = logging.getLogger("cairnflow")

H2_PREFACE = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"


class _Stream:
    def __init__(
        self, session: _Session, sid: int, gzipped: bool, *, response_only: bool = False
    ) -> None:
        self.session = session
        self.sid = sid
        self.response_only = response_only
        self.out = bytearray()
        self.want_end = False
        self.closed = False
        #: The runtime ended (or reset) its side.
        self.remote_ended = False
        self.split = FrameSplitter()
        self.gunzip = zlib.decompressobj(wbits=31) if gzipped else None
        self.received = 0
        self.io = QueueStream(self.write, self.end)
        self.task: asyncio.Task[None] | None = None

    def write(self, data: bytes) -> None:
        if self.closed:
            return
        self.out += data
        self.session.pump(self)

    def end(self) -> None:
        if self.closed:
            return
        self.want_end = True
        self.session.pump(self)

    def feed(self, data: bytes) -> None:
        if self.gunzip is not None:
            data = self.gunzip.decompress(data)
        self.received += len(data)
        if self.received > MAX_REQUEST_BODY and self.gunzip is not None:
            raise FrameError(f"stream exceeds {MAX_REQUEST_BODY} bytes after decompression")
        for f in self.split.push(data):
            self.io.offer(f)


class _Session:
    def __init__(
        self,
        endpoint: Endpoint,
        writer: _ByteWriter,
        *,
        max_concurrency: int | None = None,
        ping_interval: float | None = None,
        ping_timeout: float = 10.0,
        idle_timeout: float | None = None,
    ) -> None:
        self.endpoint = endpoint
        self.writer = writer
        self._max_concurrency = max_concurrency
        self._ping_interval = ping_interval
        self._ping_timeout = ping_timeout
        self._idle_timeout = idle_timeout
        self.conn = H2Connection(H2Configuration(client_side=False, header_encoding="utf-8"))
        self.streams: dict[int, _Stream] = {}
        self._rr: dict[int, _RrStream] = {}
        self._tasks: set[asyncio.Task[None]] = set()
        self._draining = False
        self._terminated = False
        self._idle = asyncio.Event()
        self._idle.set()
        self._pending_ping: bytes | None = None
        self._ping_ack = asyncio.Event()

    def _update_idle(self) -> None:
        if not self._tasks and not self._rr and not self.streams:
            self._idle.set()
        else:
            self._idle.clear()

    def flush(self) -> None:
        data = self.conn.data_to_send()
        if data and not self.writer.is_closing():
            self.writer.write(data)

    async def drain(self, timeout: float) -> None:
        """Sends GOAWAY upfront, waits up to ``timeout`` for active streams/flushes, then closes."""
        if self._draining:
            return
        self._draining = True
        # Emit a raw HTTP/2 GOAWAY frame immediately so the server's tunnel pool stops
        # routing new turns to this worker without transitioning h2's state machine to CLOSED
        # before active streams finish flushing their responses.
        try:
            if not self.writer.is_closing():
                goaway = GoAwayFrame(
                    0,
                    last_stream_id=self.conn.highest_inbound_stream_id,
                    error_code=0,
                ).serialize()
                self.writer.write(goaway)
                await self.writer.drain()
        except (ConnectionError, OSError):
            pass

        self._update_idle()
        if not self._idle.is_set():
            try:
                await asyncio.wait_for(self._idle.wait(), timeout=max(0.05, timeout))
            except asyncio.TimeoutError:
                pass

        if self._tasks:
            remaining = list(self._tasks)
            for t in remaining:
                t.cancel()
            await asyncio.gather(*remaining, return_exceptions=True)

        try:
            self.conn.close_connection()
            self.flush()
            if not self.writer.is_closing():
                await self.writer.drain()
        except (ConnectionError, OSError, ProtocolError):
            pass
        if not self.writer.is_closing():
            self.writer.close()

    def _spawn(self, coro: Any) -> asyncio.Task[None]:
        task: asyncio.Task[None] = asyncio.get_running_loop().create_task(coro)
        self._tasks.add(task)
        self._update_idle()

        def _done(t: asyncio.Task[None]) -> None:
            self._tasks.discard(t)
            self._update_idle()

        task.add_done_callback(_done)
        return task

    async def _ping_loop(self) -> None:
        assert self._ping_interval is not None
        try:
            while not self._terminated and not self._draining and not self.writer.is_closing():
                await asyncio.sleep(self._ping_interval)
                if self._terminated or self._draining or self.writer.is_closing():
                    return
                token = os.urandom(8)
                self._pending_ping = token
                self._ping_ack.clear()
                try:
                    self.conn.ping(token)
                    self.flush()
                    await self.writer.drain()
                except (ConnectionError, OSError, ProtocolError):
                    return
                try:
                    await asyncio.wait_for(self._ping_ack.wait(), timeout=self._ping_timeout)
                except asyncio.TimeoutError:
                    self._terminated = True
                    if not self.writer.is_closing():
                        self.writer.close()
                    return
        except asyncio.CancelledError:
            return

    def pump(self, s: _Stream) -> None:
        """Sends what flow control allows; ends the stream once everything is out."""
        try:
            while s.out:
                window = min(self.conn.local_flow_control_window(s.sid), self.conn.max_outbound_frame_size)
                if window <= 0:
                    break
                chunk = bytes(s.out[:window])
                del s.out[:window]
                self.conn.send_data(s.sid, chunk)
            if not s.out and s.want_end and not s.closed:
                s.closed = True
                self.conn.end_stream(s.sid)
        except (StreamClosedError, ProtocolError):
            s.closed = True
            s.out.clear()
        self.forget(s)
        self.flush()

    def forget(self, s: _Stream) -> None:
        """Drops a stream both sides have finished with (long-lived connections)."""
        if s.closed and s.remote_ended:
            self.streams.pop(s.sid, None)
            self._update_idle()

    async def run(self, reader: _ByteReader, prefix: bytes = b"") -> None:
        self.conn.initiate_connection()
        if self._max_concurrency is not None:
            self.conn.update_settings({SettingCodes.MAX_CONCURRENT_STREAMS: self._max_concurrency})
        self.flush()
        if not self.writer.is_closing():
            await self.writer.drain()
        ping_task: asyncio.Task[None] | None = None
        if self._ping_interval is not None and self._ping_interval > 0:
            ping_task = asyncio.get_running_loop().create_task(self._ping_loop())
        data = prefix
        try:
            while True:
                if data:
                    try:
                        events = self.conn.receive_data(data)
                    except ProtocolError:
                        self.flush()
                        return
                    for ev in events:
                        self.handle(ev)
                    self.flush()
                    if not self.writer.is_closing():
                        await self.writer.drain()
                    if self._terminated:
                        return
                if self._idle_timeout is not None:
                    if not self._tasks and not self.streams and not self._rr:
                        try:
                            data = await asyncio.wait_for(
                                reader.read(65536), timeout=self._idle_timeout
                            )
                        except asyncio.TimeoutError:
                            return
                    else:
                        # Race `reader.read` against `self._idle.wait()` so once all
                        # active streams finish we immediately loop back and arm
                        # `self._idle_timeout` instead of blocking forever.
                        read_task: asyncio.Task[Any] = asyncio.create_task(reader.read(65536))
                        idle_task: asyncio.Task[Any] = asyncio.create_task(self._idle.wait())
                        done, pending = await asyncio.wait(
                            {read_task, idle_task}, return_when=asyncio.FIRST_COMPLETED
                        )
                        for p in pending:
                            p.cancel()
                        if pending:
                            await asyncio.gather(*pending, return_exceptions=True)
                        if read_task in done:
                            data = read_task.result()
                        else:
                            data = b""
                            if self._terminated:
                                return
                            continue
                else:
                    data = await reader.read(65536)
                if not data or self._terminated:
                    return
        except (ConnectionError, OSError, asyncio.IncompleteReadError):
            return
        finally:
            if ping_task is not None:
                ping_task.cancel()
            self._rr.clear()
            for s in list(self.streams.values()):
                s.closed = True
                s.io.finish()
            self.streams.clear()
            for t in list(self._tasks):
                t.cancel()
            self._update_idle()
            if not self.writer.is_closing():
                self.writer.close()

    def respond(
        self,
        sid: int,
        status: int,
        content_type: str,
        body: bytes,
        extra_headers: dict[str, str] | None = None,
    ) -> None:
        hdrs: list[tuple[str, str]] = [(":status", str(status)), ("content-type", content_type)]
        if extra_headers:
            for k, v in extra_headers.items():
                lk = k.lower()
                if lk not in (":status", "content-type", "content-length"):
                    hdrs.append((lk, v))
        try:
            self.conn.send_headers(sid, hdrs, end_stream=(len(body) == 0))
        except (StreamClosedError, ProtocolError):
            return
        if not body:
            self.flush()
            return
        s = _Stream(self, sid, False, response_only=True)
        s.remote_ended = True
        self.streams[sid] = s
        self._update_idle()
        s.out += body
        s.want_end = True
        self.pump(s)

    def _finish_rr(self, rr: _RrStream) -> None:
        async def run_rr() -> None:
            async def read_body() -> bytes:
                if rr.too_large:
                    raise BodyTooLarge()
                return bytes(rr.buf)

            try:
                ans = await self.endpoint.answer(rr.method, rr.path, rr.headers, read_body)
            except Exception as e:  # noqa: BLE001 - isolate one turn failure
                log.exception("cairnflow: request %s %s failed", rr.method, rr.path)
                self.respond(rr.sid, 500, "application/json", json.dumps({"error": type(e).__name__}).encode())
                return
            self.respond(rr.sid, ans.status, ans.content_type, ans.body, ans.headers)

        self._spawn(run_rr())

    def handle(self, ev: Any) -> None:
        if isinstance(ev, RequestReceived):
            self.request(ev)
        elif isinstance(ev, DataReceived):
            self.conn.acknowledge_received_data(ev.flow_controlled_length, ev.stream_id)
            rr = self._rr.get(ev.stream_id)
            if rr is not None:
                if not rr.too_large:
                    if len(rr.buf) + len(ev.data) > MAX_REQUEST_BODY:
                        rr.too_large = True
                        rr.buf.clear()
                    else:
                        rr.buf += ev.data
                return
            s = self.streams.get(ev.stream_id)
            if s is not None and not s.closed and not s.response_only:
                try:
                    s.feed(ev.data)
                except (FrameError, zlib.error):
                    # A broken byte stream: no way to find the frame boundary again.
                    s.closed = True
                    s.io.finish()
                    self.conn.reset_stream(ev.stream_id, ErrorCodes.PROTOCOL_ERROR)
        elif isinstance(ev, StreamEnded):
            rr = self._rr.pop(ev.stream_id, None)
            if rr is not None:
                self._finish_rr(rr)
                self._update_idle()
                return
            s = self.streams.get(ev.stream_id)
            if s is not None:
                s.remote_ended = True
                s.io.finish()
                self.forget(s)
        elif isinstance(ev, StreamReset):
            # The runtime closing the stream is how it says "turn over"; not an error.
            self._rr.pop(ev.stream_id, None)
            s = self.streams.pop(ev.stream_id, None)
            if s is not None:
                s.closed = True
                s.remote_ended = True
                s.io.finish()
            self._update_idle()
        elif isinstance(ev, WindowUpdated):
            targets = list(self.streams.values()) if ev.stream_id == 0 else [self.streams.get(ev.stream_id)]
            for s in targets:
                if s is not None and (s.out or s.want_end):
                    self.pump(s)
        elif isinstance(ev, PingAckReceived):
            if self._pending_ping is not None and ev.ping_data == self._pending_ping:
                self._ping_ack.set()
        elif isinstance(ev, ConnectionTerminated):
            self._terminated = True
            self._rr.clear()
            for s in list(self.streams.values()):
                s.closed = True
                s.io.finish()
            self.streams.clear()
            self._update_idle()

    def request(self, ev: RequestReceived) -> None:
        sid = ev.stream_id
        if self._draining:
            try:
                self.conn.reset_stream(sid, ErrorCodes.REFUSED_STREAM)
            except (StreamClosedError, ProtocolError):
                pass
            return
        headers: dict[str, str] = {}
        for k, v in ev.headers:
            headers[str(k).lower()] = str(v)
        method = headers.get(":method", "GET")
        path = headers.get(":path", "/").split("?", 1)[0]
        ep = self.endpoint
        if ep.mode == "REQUEST_RESPONSE":
            rr = _RrStream(sid, method, path, headers)
            if ev.stream_ended is not None:
                self._finish_rr(rr)
            else:
                self._rr[sid] = rr
                self._update_idle()
            return
        if method == "GET" and path == "/discover":
            who = ep.identify(headers, path, DISCOVER_JTI)
            if isinstance(who, str):
                self.respond(sid, 401, "application/json", json.dumps({"error": who}).encode())
                return
            self.respond(sid, 200, DISCOVERY_V1, json.dumps(ep.manifest(), separators=(",", ":")).encode())
            return
        if not ep.is_invoke_path(method, path):
            self.respond(sid, 404, "application/json", json.dumps({"error": f"no route for {method} {path}"}).encode())
            return
        opened = ep.open_bidi(headers, path)
        if isinstance(opened, tuple):
            status, message = opened
            self.respond(sid, status, "application/json", json.dumps({"error": message}).encode())
            return
        routed = ep.route(method, path)
        if routed is None:
            self.respond(sid, 404, "application/json", json.dumps({"error": f"no route for {method} {path}"}).encode())
            return
        svc, h = routed
        # Response headers go out at once, before reading any byte of the body: the
        # runtime takes them as "the stream is open" (section 4).
        self.conn.send_headers(sid, [(":status", "200"), ("content-type", INVOCATION_V1)])
        s = _Stream(self, sid, headers.get("content-encoding", "").strip().lower() == "gzip")
        self.streams[sid] = s
        self._update_idle()
        if ev.stream_ended is not None:
            s.remote_ended = True
            s.io.finish()
        wire = ep.wire_of(headers.get("content-type"))
        io = ep.gate_bidi(opened, s.io, lambda: self.refuse(s))

        async def go() -> None:
            try:
                await run_bidi(
                    h.fn,
                    io,
                    wire,
                    ep.values,
                    clock=ep.clock,
                    log_level=svc.log_level(h.name),
                    input_type=h.input_type,
                    takes_input=h.takes_input,
                )
            except Exception:  # noqa: BLE001 - an SDK bug; no channel left to report on
                log.exception("cairnflow: run_bidi failed")
                self.refuse(s)
            finally:
                self.forget(s)

        s.task = self._spawn(go())

    def refuse(self, s: _Stream) -> None:
        if s.closed:
            return
        s.closed = True
        s.remote_ended = True
        s.io.finish()
        self.streams.pop(s.sid, None)
        self._update_idle()
        try:
            self.conn.reset_stream(s.sid, ErrorCodes.REFUSED_STREAM)
        except (StreamClosedError, ProtocolError):
            pass
        self.flush()


async def _connection(
    endpoint: Endpoint,
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    *,
    head_timeout: float | None = None,
    body_timeout: float | None = None,
    idle_timeout: float | None = None,
    sessions: set[_Session] | None = None,
    active: set[asyncio.Task[Any]] | None = None,
    closing: asyncio.Event | None = None,
) -> None:
    from .serve import _HEAD_TIMEOUT, _IDLE_TIMEOUT, _connection as h1

    ht = _HEAD_TIMEOUT if head_timeout is None else head_timeout
    it = _IDLE_TIMEOUT if idle_timeout is None else idle_timeout
    seen = b""
    # One differing byte is enough to conclude h1: "PRI " and "POST" differ at byte 2.
    # Bound the preface sniff so silent/trickling slowloris connections are dropped,
    # and wake immediately on graceful shutdown (`closing`).
    cur_task = asyncio.current_task()
    if active is not None and cur_task is not None:
        active.add(cur_task)
    deadline = asyncio.get_running_loop().time() + ht
    try:
        while len(seen) < len(H2_PREFACE) and H2_PREFACE.startswith(seen):
            if closing is not None and closing.is_set():
                writer.close()
                return
            left = deadline - asyncio.get_running_loop().time()
            if left <= 0:
                writer.close()
                return
            if closing is not None:
                read_t: asyncio.Task[Any] = asyncio.create_task(reader.read(65536))
                close_t: asyncio.Task[Any] = asyncio.create_task(closing.wait())
                done, pending = await asyncio.wait(
                    {read_t, close_t}, timeout=left, return_when=asyncio.FIRST_COMPLETED
                )
                for p in pending:
                    p.cancel()
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)
                if close_t in done or read_t not in done:
                    writer.close()
                    return
                chunk = read_t.result()
            else:
                try:
                    chunk = await asyncio.wait_for(reader.read(65536), timeout=left)
                except asyncio.TimeoutError:
                    writer.close()
                    return
            if not chunk:
                writer.close()
                return
            seen += chunk
    finally:
        if active is not None and cur_task is not None:
            active.discard(cur_task)
    if seen.startswith(H2_PREFACE):
        sess = _Session(endpoint, writer, idle_timeout=it)
        if sessions is not None:
            sessions.add(sess)
        try:
            await sess.run(reader, seen)
        finally:
            if sessions is not None:
                sessions.discard(sess)
        return
    # HTTP/1.1: hand over a reader that replays what was already read.
    replay = asyncio.StreamReader(limit=64 << 10)
    replay.feed_data(seen)

    async def pump() -> None:
        try:
            while chunk := await reader.read(65536):
                replay.feed_data(chunk)
        except ConnectionError:
            pass
        finally:
            replay.feed_eof()

    task = asyncio.get_running_loop().create_task(pump())
    try:
        await h1(
            endpoint,
            replay,
            writer,
            head_timeout=head_timeout,
            body_timeout=body_timeout,
            idle_timeout=idle_timeout,
            active=active,
            closing=closing,
        )
    finally:
        task.cancel()


async def start_bidi(
    endpoint: Endpoint,
    *,
    host: str,
    port: int,
    head_timeout: float | None = None,
    body_timeout: float | None = None,
    idle_timeout: float | None = None,
) -> asyncio.Server:
    sessions: set[_Session] = set()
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
            sessions=sessions,
            active=active,
            closing=closing,
        ),
        host,
        port,
        limit=64 << 10,
    )
    server._cairn_sessions = sessions  # type: ignore[attr-defined]
    server._cairn_active = active  # type: ignore[attr-defined]
    server._cairn_closing = closing  # type: ignore[attr-defined]
    return server
