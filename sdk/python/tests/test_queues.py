# Copyright (c) The Cairnflow Authors
# SPDX-License-Identifier: Apache-2.0
"""Durable ingestion queues in the Python SDK."""

from __future__ import annotations

import json
import unittest
from collections.abc import Mapping
from typing import Any

import _path  # noqa: F401  (src/ on sys.path)
from cairnflow import CairnHttpError, QueueTarget, connect
from cairnflow._http import Response


def _json_resp(status: int, body: Any, headers: Mapping[str, str] | None = None) -> Response:
    h = {"content-type": "application/json", **(headers or {})}
    return Response(status, h, json.dumps(body).encode())


SAMPLE_VIEW = {
    "name": "ingest",
    "id": "0123456789abcdef0123456789abcdef",
    "target": {"service": "Worker", "handler": "run"},
    "ratePerSec": 100,
    "burst": 100,
    "rateUnit": "invocations",
    "batchSize": 10,
    "batchWindowMs": 500,
    "maxInFlight": 0,
    "maxBacklogBytes": 0,
    "paused": False,
    "deleting": False,
    "tailSeq": 0,
    "cursorSeq": 0,
    "backlog": 0,
    "inFlight": 0,
    "backlogBytes": 0,
    "chunkCount": 0,
    "deadLetterQueue": "ingest-dlq",
    "onFailure": {"service": "Alerts", "handler": "onFailed", "key": "ops"},
    "debounceMs": 5000,
    "debounceMaxWaitMs": 20000,
    "singletonMode": "skip",
    "pendingDebounceKeys": 0,
    "createdAt": 1,
    "updatedAt": 1,
}


class QueuesClientTest(unittest.IsolatedAsyncioTestCase):
    async def test_queues_crud_handle_scoped_and_advance(self) -> None:
        seen: list[tuple[str, str, dict[str, str], Any]] = []

        async def fake_fetch(
            method: str, url: str, headers: Mapping[str, str], body: bytes | None, stream: bool
        ) -> Response:
            parsed = json.loads(body.decode()) if body else None
            seen.append((method, url, {k.lower(): v for k, v in headers.items()}, parsed))
            if method == "GET" and url.endswith("/queues/missing"):
                return _json_resp(404, {"error": "not found"})
            if method == "DELETE" and url.endswith("/queues/missing"):
                return _json_resp(404, {"error": "not found"})
            if method == "DELETE":
                return _json_resp(200, {"deleted": True, "deleting": False})
            if url.endswith("/advance"):
                return _json_resp(
                    200,
                    {
                        "applied": bool(parsed and parsed.get("apply")),
                        "startSeq": 0,
                        "endSeq": 40,
                        "count": 40,
                        "nextCursorChunkStart": 40,
                    },
                )
            if url.endswith("/messages"):
                return _json_resp(200, {"startSeq": 0, "endSeq": 2, "tailSeq": 2, "deduplicated": False})
            if method == "GET" and (url.endswith("/queues") or url.endswith("/scope/s1/queues")):
                return _json_resp(200, {"queues": [SAMPLE_VIEW], "partial": False, "missing": [], "missingRanges": []})
            return _json_resp(200, SAMPLE_VIEW)

        c = connect("http://n1:8080", fetch=fake_fetch)
        created = await c.queues.put(
            "ingest",
            target=QueueTarget("Worker", "run"),
            rate_per_sec=100,
            batch_size=10,
            batch_window=0.5,
            dead_letter_queue="ingest-dlq",
            on_failure=QueueTarget("Alerts", "onFailed", key="ops"),
            debounce_ms=5000,
            debounce_max_wait_ms=20000,
            singleton_mode="skip",
        )
        self.assertEqual(created["name"], "ingest")
        self.assertEqual(created.get("deadLetterQueue"), "ingest-dlq")
        self.assertEqual(created.get("onFailure"), {"service": "Alerts", "handler": "onFailed", "key": "ops"})
        self.assertEqual(created.get("debounceMs"), 5000)
        self.assertEqual(created.get("debounceMaxWaitMs"), 20000)
        self.assertEqual(created.get("singletonMode"), "skip")
        self.assertEqual(seen[0][0], "PUT")
        self.assertEqual(seen[0][1], "http://n1:8080/queues/ingest")
        self.assertEqual(seen[0][3]["batchWindowMs"], 500)
        self.assertEqual(seen[0][3]["deadLetterQueue"], "ingest-dlq")
        self.assertEqual(seen[0][3]["onFailure"], {"service": "Alerts", "handler": "onFailed", "key": "ops"})
        self.assertEqual(seen[0][3]["debounceMs"], 5000)
        self.assertEqual(seen[0][3]["debounceMaxWaitMs"], 20000)
        self.assertEqual(seen[0][3]["singletonMode"], "skip")

        self.assertIsNone(await c.queues.get("missing"))
        self.assertIsNone(await c.queues.delete("missing"))

        q = c.queue("ingest", scope="s1")
        ack = await q.enqueue(
            [{"key": "doc-1", "body": {"a": 1}, "eventTimestampMs": 1_700_000_000_000}, {"body": {"a": 2}}],
            match_seq=0,
        )
        self.assertEqual(ack["endSeq"], 2)
        enq_method, enq_url, enq_hdrs, enq_body = seen[-1]
        self.assertEqual(enq_method, "POST")
        self.assertEqual(enq_url, "http://n1:8080/scope/s1/queues/ingest/messages")
        self.assertGreaterEqual(len(enq_hdrs["idempotency-key"]), 16)
        self.assertEqual(
            enq_body,
            {
                "messages": [
                    {"key": "doc-1", "body": {"a": 1}, "eventTimestampMs": 1_700_000_000_000},
                    {"body": {"a": 2}},
                ],
                "matchSeq": 0,
            },
        )

        dry = await q.advance(0)
        self.assertFalse(dry["applied"])
        applied = await q.advance(0, apply=True)
        self.assertTrue(applied["applied"])

        await q.pause()
        self.assertEqual(seen[-1][1], "http://n1:8080/scope/s1/queues/ingest/pause")
        await q.resume()
        self.assertEqual(seen[-1][1], "http://n1:8080/scope/s1/queues/ingest/resume")
        self.assertEqual(await q.delete(), {"deleted": True, "deleting": False})

        lst = await c.queues.list(scope="s1")
        self.assertEqual(len(lst["queues"]), 1)

    async def test_enqueue_retries_504_with_same_key_and_non_idempotent_504_fails(self) -> None:
        seen: list[tuple[str, str, dict[str, str]]] = []

        async def fake_fetch(
            method: str, url: str, headers: Mapping[str, str], body: bytes | None, stream: bool
        ) -> Response:
            seen.append((method, url, {k.lower(): v for k, v in headers.items()}))
            if url.endswith("/messages") and len(seen) == 1:
                return _json_resp(504, {"error": "gateway timeout"})
            if url.endswith("/messages"):
                return _json_resp(200, {"startSeq": 0, "endSeq": 1, "tailSeq": 1, "deduplicated": True})
            return _json_resp(504, {"error": "gateway timeout"})

        c = connect("http://n1:8080", fetch=fake_fetch, max_attempts=4)
        ack = await c.queue("q").enqueue([{"body": 1}])
        self.assertTrue(ack["deduplicated"])
        self.assertEqual(len(seen), 2)
        self.assertEqual(seen[0][2]["idempotency-key"], seen[1][2]["idempotency-key"])

        before = len(seen)
        with self.assertRaises(CairnHttpError) as ctx:
            await c.queue("q").pause()
        self.assertEqual(ctx.exception.status, 504)
        self.assertEqual(len(seen), before + 1)

    async def test_429_queue_bytes_limit_fails_fast_and_queue_overloaded_retries(self) -> None:
        seen: list[str] = []

        async def fake_fetch(
            method: str, url: str, headers: Mapping[str, str], body: bytes | None, stream: bool
        ) -> Response:
            seen.append(url)
            if "/queues/full/" in url:
                return _json_resp(429, {"error": "backlog full", "code": "queue_bytes_limit"}, {"retry-after": "0"})
            if len(seen) <= 2:
                return _json_resp(429, {"error": "saturated", "code": "queue_overloaded"}, {"retry-after": "0"})
            return _json_resp(200, {"startSeq": 0, "endSeq": 1, "tailSeq": 1, "deduplicated": False})

        c = connect("http://n1:8080", fetch=fake_fetch, max_attempts=4)
        with self.assertRaises(CairnHttpError) as ctx:
            await c.queue("full").enqueue([{"body": 1}])
        self.assertEqual(ctx.exception.status, 429)
        self.assertEqual(ctx.exception.code, "queue_bytes_limit")
        self.assertEqual(len(seen), 1)

        ack = await c.queue("busy").enqueue([{"body": 1}])
        self.assertEqual(ack["endSeq"], 1)
        self.assertEqual(len(seen), 3)


if __name__ == "__main__":
    unittest.main()
