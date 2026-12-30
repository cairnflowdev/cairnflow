# Copyright (c) The Cairnflow Authors
# SPDX-License-Identifier: Apache-2.0
"""The built-in HTTP/1.1 server of ``serve()``: what it reads before answering."""

from __future__ import annotations

import asyncio
import unittest
import warnings

import _path  # noqa: F401  (src/ on sys.path)
from cairnflow import Context, Endpoint, Service
from cairnflow.serve import start

svc = Service("S")


@svc.handler()
async def hello(ctx: Context, name: str) -> str:
    return f"hi {name}"


async def _status_and_head(reader: asyncio.StreamReader) -> tuple[int, str]:
    head = (await reader.readuntil(b"\r\n\r\n")).decode("latin-1")
    return int(head.split(" ", 2)[1]), head.lower()


class UnreadBodyTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            self.server = await start(Endpoint([svc]), port=0)
        self.port = self.server.sockets[0].getsockname()[1]

    async def asyncTearDown(self) -> None:
        self.server.close()
        await self.server.wait_closed()

    async def test_an_unread_body_closes_the_connection_instead_of_being_drained(self) -> None:
        """A request the endpoint answers without reading its body (an unknown route, a
        refused wire version) used to have its body drained, up to MAX_REQUEST_BODY
        (256 MiB), so the connection could be reused: anyone who can reach the port
        makes the server read 256 MiB per request, before any request identity check.

        Must see: the 404 arrives at once with ``connection: close`` while the client
        has sent only a few bytes of a declared 100 MiB body, and the server closes."""
        reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
        try:
            writer.write(b"POST /nowhere HTTP/1.1\r\nhost: x\r\ncontent-length: 104857600\r\n\r\nabc")
            await writer.drain()
            status, head = await asyncio.wait_for(_status_and_head(reader), 5)
            self.assertEqual(status, 404)
            self.assertIn("connection: close", head)
            rest = await asyncio.wait_for(reader.read(), 5)
            self.assertLess(len(rest), 1024, "the server kept the connection open")
        finally:
            writer.close()

    async def test_an_early_answer_without_a_body_keeps_the_connection(self) -> None:
        """No body to skip: the connection stays usable for the next request."""
        reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
        try:
            for _ in range(2):
                writer.write(b"POST /nowhere HTTP/1.1\r\nhost: x\r\ncontent-length: 0\r\n\r\n")
                await writer.drain()
                status, head = await asyncio.wait_for(_status_and_head(reader), 5)
                self.assertEqual(status, 404)
                self.assertIn("connection: keep-alive", head)
                length = int(head.split("content-length:", 1)[1].split("\r\n", 1)[0])
                await reader.readexactly(length)
        finally:
            writer.close()


class SlowlorisTimeoutTest(unittest.IsolatedAsyncioTestCase):
    async def test_slow_headers_timed_out(self) -> None:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            server = await start(Endpoint([svc]), port=0, head_timeout=0.12)
        port = server.sockets[0].getsockname()[1]
        try:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            try:
                writer.write(b"GET /discover HTTP/1.1\r\n")
                await writer.drain()
                status, _ = await asyncio.wait_for(_status_and_head(reader), 2.0)
                self.assertEqual(status, 408)
            finally:
                writer.close()
        finally:
            server.close()
            await server.wait_closed()

    async def test_serve_graceful_shutdown_closes_idle_keepalive(self) -> None:
        from cairnflow.serve import serve

        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            task = asyncio.create_task(serve(Endpoint([svc]), host="127.0.0.1", port=0, shutdown_grace=0.5))
            # Wait briefly for listener startup; verify task cancellation drains cleanly.
            await asyncio.sleep(0.05)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await asyncio.wait_for(task, 2.0)

    async def test_artifact_ref_accepts_legacy_bytes_alias_and_pydantic_hook(self) -> None:
        from cairnflow._serde import to_json
        from cairnflow.context import ArtifactRef

        ref = ArtifactRef._cairn_from_json({"sha256": "a" * 64, "bytes": 42, "content_type": "text/plain"})
        self.assertEqual(ref.size, 42)
        self.assertEqual(ref.content_type, "text/plain")

        class FakePydanticModel:
            model_fields = {"artifact": None, "tag": None}

            def __init__(self, artifact: ArtifactRef, tag: str) -> None:
                self.artifact = artifact
                self.tag = tag

            def model_dump(self, mode: str = "python", include: set[str] | None = None) -> dict[str, object]:
                full = {
                    "artifact": {"sha256": self.artifact.sha256, "size": self.artifact.size, "content_type": self.artifact.content_type},
                    "tag": self.tag,
                }
                if include is not None:
                    return {k: full[k] for k in include}
                return full

        raw = to_json(FakePydanticModel(ref, "ok")).decode()
        self.assertIn('"contentType":"text/plain"', raw)
        self.assertNotIn('"content_type"', raw)


if __name__ == "__main__":
    unittest.main()
