# Copyright (c) The Cairnflow Authors
# SPDX-License-Identifier: Apache-2.0
"""Pull-mode worker (RFC 0009) unit and real-binary E2E tests for the Python SDK."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
import re
import secrets
import shutil
import subprocess
import tempfile
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

import _path  # noqa: F401
from cairnflow import (
    PULL_SUBPROTOCOL,
    Context,
    PullWorkerError,
    Service,
    VirtualObject,
    build_worker_ws_url,
    connect,
    connect_worker,
)

ROOT = Path(__file__).resolve().parents[3]
BINARY = Path(os.environ.get("CAIRNFLOW_BINARY", ROOT / "target" / "debug" / "cairnflow"))

try:
    import h2  # noqa: F401

    HAS_H2 = True
except ImportError:
    HAS_H2 = False


class _RunningNode:
    def __init__(self) -> None:
        self.data_dir = tempfile.mkdtemp(prefix="cairn-py-pull-")
        self.admin_key = f"cf_py_pull_{secrets.token_hex(20)}"
        self.identity_master = f"py-pull-identity-master-{secrets.token_hex(20)}"
        env = {
            **os.environ,
            "CAIRNFLOW_ADMIN_KEY": self.admin_key,
            "CAIRNFLOW_IDENTITY_MASTER": self.identity_master,
        }
        self.proc = subprocess.Popen(
            [
                str(BINARY),
                "--data-dir",
                self.data_dir,
                "--tick-interval-ms",
                "50",
                "--port",
                "0",
                "--node-id",
                "py-pull-e2e",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            env=env,
        )
        assert self.proc.stdout is not None
        deadline = time.monotonic() + 30.0
        url: str | None = None
        lines: list[str] = []
        while time.monotonic() < deadline:
            line = self.proc.stdout.readline()
            if not line:
                break
            lines.append(line)
            m = re.search(r"http://[\d.]+:\d+", line)
            if m:
                url = m.group(0)
                break
        if url is None:
            self.close()
            raise RuntimeError(f"cairnflow did not start:\n{''.join(lines)}")
        self.url = url

        # Wait for range leadership.
        while time.monotonic() < deadline:
            try:
                body = self.get_json("/cluster")
                parts = body.get("partitions", [])
                if parts and all(p.get("leader") for p in parts):
                    break
            except Exception:
                pass
            time.sleep(0.05)

        ident = self.get_json("/identity")
        self.kid: str = ident["keys"][0]["kid"]

    def get_json(self, path: str) -> Any:
        req = urllib.request.Request(
            f"{self.url}{path}",
            headers={"authorization": f"Bearer {self.admin_key}"},
        )
        with urllib.request.urlopen(req, timeout=5) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def close(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        if self.proc.stdout is not None:
            self.proc.stdout.close()
        shutil.rmtree(self.data_dir, ignore_errors=True)


class TestBuildWorkerWsUrl(unittest.TestCase):
    def test_valid_and_invalid_urls(self) -> None:
        self.assertEqual(
            build_worker_ws_url("http://127.0.0.1:8080", pool="orders"),
            "ws://127.0.0.1:8080/workers/connect?pool=orders",
        )
        self.assertEqual(
            build_worker_ws_url("https://cairn.example.com/api/", pool="orders.v2", activate=False, tenant="acme"),
            "wss://cairn.example.com/api/workers/connect?pool=orders.v2&activate=false&tenant=acme",
        )
        self.assertEqual(
            build_worker_ws_url("wss://cairn.example.com/workers/connect", pool="worker_1-a"),
            "wss://cairn.example.com/workers/connect?pool=worker_1-a",
        )
        for bad_pool in ("", "bad/pool", "has space", "a" * 129):
            with self.assertRaises(PullWorkerError) as cm:
                build_worker_ws_url("http://127.0.0.1:8080", pool=bad_pool)
            self.assertEqual(cm.exception.code, "INVALID_CONFIG")
        for bad_url in ("http://127.0.0.1:8080?x=1", "http://127.0.0.1:8080#frag", "ftp://127.0.0.1:8080"):
            with self.assertRaises(PullWorkerError) as cm:
                build_worker_ws_url(bad_url, pool="ok")
            self.assertEqual(cm.exception.code, "INVALID_CONFIG")


@unittest.skipUnless(HAS_H2, "pull mode requires optional h2 dependency")
class TestPullWorkerUnit(unittest.IsolatedAsyncioTestCase):
    async def test_reconnects_after_abrupt_drop(self) -> None:
        upgrades = 0
        hold = asyncio.Event()

        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            nonlocal upgrades
            try:
                raw = await reader.readuntil(b"\r\n\r\n")
                ws_key = ""
                for line in raw.decode("latin-1").split("\r\n")[1:]:
                    k, _, v = line.partition(":")
                    if k.strip().lower() == "sec-websocket-key":
                        ws_key = v.strip()
                accept = base64.b64encode(
                    hashlib.sha1((ws_key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode("ascii")).digest()
                ).decode("ascii")
                writer.write(
                    (
                        "HTTP/1.1 101 Switching Protocols\r\n"
                        "Upgrade: websocket\r\n"
                        "Connection: Upgrade\r\n"
                        f"Sec-WebSocket-Accept: {accept}\r\n"
                        f"Sec-WebSocket-Protocol: {PULL_SUBPROTOCOL}\r\n\r\n"
                    ).encode("latin-1")
                )
                await writer.drain()
                upgrades += 1
                if upgrades == 1:
                    await asyncio.sleep(0.02)
                    writer.close()
                    return
                await hold.wait()
            except Exception:
                pass
            finally:
                writer.close()

        server = await asyncio.start_server(handle, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        svc = Service("Dummy")

        @svc.handler()
        async def ok(_ctx: Context) -> int:
            return 1

        connects = 0
        disconnects = 0
        reconnected = asyncio.Event()

        def on_connect(_url: str, _attempt: int) -> None:
            nonlocal connects
            connects += 1
            if connects >= 2:
                reconnected.set()

        def on_disconnect(_reason: str, _retry: float | None) -> None:
            nonlocal disconnects
            disconnects += 1

        try:
            worker = await connect_worker(
                [svc],
                url=f"http://127.0.0.1:{port}",
                pool="py-reconn-unit",
                reconnect_min_backoff=0.03,
                reconnect_max_backoff=0.1,
                drain_timeout=0.2,
                on_connect=on_connect,
                on_disconnect=on_disconnect,
            )
            await asyncio.wait_for(reconnected.wait(), timeout=5.0)
            hold.set()
            await worker.close()
            self.assertGreaterEqual(connects, 2)
            self.assertGreaterEqual(disconnects, 1)
            self.assertGreaterEqual(upgrades, 2)
        finally:
            hold.set()
            server.close()
            await server.wait_closed()


@unittest.skipUnless(HAS_H2 and BINARY.exists(), "needs h2 extra and built cairnflow binary")
class TestPullWorkerE2E(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.node = _RunningNode()

    async def asyncTearDown(self) -> None:
        self.node.close()

    async def _wait_deployments(self, pool: str, want: int, timeout: float = 10.0) -> list[dict[str, Any]]:
        deadline = time.monotonic() + timeout
        endpoint = f"pull://{pool}"
        while time.monotonic() < deadline:
            rows = self.node.get_json("/deployments")
            matched = [d for d in rows if d.get("endpoint") == endpoint]
            if len(matched) == want:
                return matched
            await asyncio.sleep(0.05)
        raise AssertionError(f"timed out waiting for {want} deployments for {endpoint}")

    async def test_bidi_identity_revision_reuse_and_graceful_drain(self) -> None:
        run_count = 0
        slow_started = asyncio.Event()
        release_slow = asyncio.Event()

        def make_obj() -> VirtualObject:
            obj = VirtualObject("PyPullOrders")

            @obj.handler()
            async def submit(ctx: Context, order: dict[str, Any]) -> dict[str, Any]:
                nonlocal run_count
                total = (await ctx.get("total")) or 0

                def charge() -> str:
                    nonlocal run_count
                    run_count += 1
                    return f"rcpt-{order['amount']}"

                rcpt = await ctx.run("charge", charge)
                await ctx.sleep(0.05)
                nxt = total + order["amount"]
                ctx.set("total", nxt)
                return {"receipt": rcpt, "total": nxt}

            @obj.handler()
            async def slow(ctx: Context, payload: dict[str, Any]) -> dict[str, Any]:
                async def wait_gate() -> str:
                    slow_started.set()
                    await release_slow.wait()
                    return str(payload["tag"])

                done_tag = await ctx.run("wait", wait_gate)
                return {"done": done_tag}

            return obj

        w1 = await connect_worker(
            [make_obj()],
            url=self.node.url,
            pool="py-orders",
            api_key=self.node.admin_key,
            identity_keys=[self.node.kid],
            identity_hosts=["pull.py-orders"],
            max_concurrency=16,
            drain_timeout=5.0,
        )
        try:
            await self._wait_deployments("py-orders", 1)

            # Second replica shares the exact same deployment revision.
            w2 = await connect_worker(
                [make_obj()],
                url=self.node.url,
                pool="py-orders",
                api_key=self.node.admin_key,
                identity_keys=[self.node.kid],
                identity_hosts=["pull.py-orders"],
                max_concurrency=16,
            )
            try:
                await asyncio.sleep(0.15)
                deps = await self._wait_deployments("py-orders", 1)
                self.assertEqual(len(deps), 1)

                c = connect(self.node.url, api_key=self.node.admin_key)
                r1 = await c.object("PyPullOrders", "o-1").call("submit", {"amount": 40})
                self.assertEqual(r1, {"receipt": "rcpt-40", "total": 40})
                r2 = await c.object("PyPullOrders", "o-1").call("submit", {"amount": 60})
                self.assertEqual(r2, {"receipt": "rcpt-60", "total": 100})
                self.assertEqual(run_count, 2)
            finally:
                await w2.close()

            # Verify replica 1 drains an in-flight turn on close().
            c = connect(self.node.url, api_key=self.node.admin_key)
            inflight = asyncio.create_task(
                c.object("PyPullOrders", "s-1").call("slow", {"tag": "drained"})
            )
            await asyncio.wait_for(slow_started.wait(), timeout=10.0)
            closing = asyncio.create_task(w1.close())
            await asyncio.sleep(0.08)
            release_slow.set()
            res = await asyncio.wait_for(inflight, timeout=10.0)
            self.assertEqual(res, {"done": "drained"})
            await closing
        finally:
            await w1.close()

    async def test_request_response_auth_rejection_and_activate_false(self) -> None:
        svc = Service("PyPullRR")

        @svc.handler()
        async def steps(ctx: Context, payload: dict[str, Any]) -> dict[str, Any]:
            acc = 0
            for i in range(1, payload["n"] + 1):
                acc += await ctx.run(f"step-{i}", lambda v=i * 10: v)
            return {"acc": acc}

        # 1. Fatal 401 on wrong API key.
        with self.assertRaises(PullWorkerError) as cm:
            await connect_worker(
                [svc],
                url=self.node.url,
                pool="py-auth",
                api_key="cf_wrong_key_000000000000000000000000000000",
                identity_keys=[self.node.kid],
            )
        self.assertEqual(cm.exception.code, "REJECTED")
        self.assertEqual(cm.exception.status, 401)

        # 2. REQUEST_RESPONSE mode over pull tunnel with replay cache + Ed25519 identity.
        w1 = await connect_worker(
            [svc],
            url=self.node.url,
            pool="py-rr",
            api_key=self.node.admin_key,
            protocol_mode="REQUEST_RESPONSE",
            identity_keys=[self.node.kid],
            replay_cache=True,
            compression=True,
        )
        try:
            await self._wait_deployments("py-rr", 1)
            c = connect(self.node.url, api_key=self.node.admin_key)
            out = await c.service("PyPullRR").call("steps", {"n": 4})
            self.assertEqual(out, {"acc": 100})

            # 3. activate=False registers a 2nd revision without switching the catalog.
            svc_v2 = Service("PyPullRR")

            @svc_v2.handler("steps")
            async def steps_v2(_ctx: Context, _payload: dict[str, Any]) -> dict[str, Any]:
                return {"acc": 999}

            @svc_v2.handler("extra")
            async def extra(_ctx: Context) -> str:
                return "v2"

            w2 = await connect_worker(
                [svc_v2],
                url=self.node.url,
                pool="py-rr",
                api_key=self.node.admin_key,
                protocol_mode="REQUEST_RESPONSE",
                identity_keys=[self.node.kid],
                activate=False,
            )
            try:
                await self._wait_deployments("py-rr", 2)
                out2 = await c.service("PyPullRR").call("steps", {"n": 2})
                self.assertEqual(out2, {"acc": 30})
            finally:
                await w2.close()
        finally:
            await w1.close()
