// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

/**
 * Durable ingestion queues in the TypeScript SDK: `c.queues`, `c.queue(name, opts?)`,
 * auto-UUID `Idempotency-Key`, `504` retry when idempotent, `429 queue_bytes_limit`
 * fail-fast vs `429 queue_overloaded` retry honoring `Retry-After`.
 */

import assert from "node:assert/strict";
import { test } from "node:test";
import { CairnHttpError, connect } from "../src/client.ts";

interface SeenReq {
  url: string;
  method: string;
  headers: Record<string, string>;
  body: unknown;
}

function makeFakeFetch(handler: (req: SeenReq, n: number) => Response): {
  fetch: typeof fetch;
  seen: SeenReq[];
} {
  const seen: SeenReq[] = [];
  const fake: typeof fetch = async (input, init) => {
    const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
    const headers: Record<string, string> = {};
    if (init?.headers) {
      for (const [k, v] of Object.entries(init.headers as Record<string, string>)) {
        headers[k.toLowerCase()] = v;
      }
    }
    let body: unknown = undefined;
    if (typeof init?.body === "string" && init.body.length > 0) {
      body = JSON.parse(init.body);
    }
    const req: SeenReq = { url, method: init?.method ?? "GET", headers, body };
    seen.push(req);
    return handler(req, seen.length);
  };
  return { fetch: fake, seen };
}

function jsonResp(status: number, body: unknown, headers: Record<string, string> = {}): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json", ...headers },
  });
}

const SAMPLE_VIEW = {
  name: "ingest",
  id: "0123456789abcdef0123456789abcdef",
  target: { service: "Worker", handler: "run" },
  ratePerSec: 100,
  burst: 100,
  rateUnit: "invocations",
  batchSize: 10,
  batchWindowMs: 500,
  maxInFlight: 0,
  maxBacklogBytes: 0,
  paused: false,
  deleting: false,
  tailSeq: 0,
  cursorSeq: 0,
  backlog: 0,
  inFlight: 0,
  backlogBytes: 0,
  chunkCount: 0,
  deadLetterQueue: "ingest-dlq",
  onFailure: { service: "Alerts", handler: "onFailed", key: "ops" },
  debounceMs: 5000,
  debounceMaxWaitMs: 20000,
  singletonMode: "skip",
  pendingDebounceKeys: 0,
  createdAt: 1,
  updatedAt: 1,
};

test("queues client CRUD, handle, scoped paths, and advance", async () => {
  const { fetch: fake, seen } = makeFakeFetch((req) => {
    if (req.method === "GET" && req.url.endsWith("/queues/missing")) {
      return jsonResp(404, { error: "not found" });
    }
    if (req.method === "DELETE" && req.url.endsWith("/queues/missing")) {
      return jsonResp(404, { error: "not found" });
    }
    if (req.method === "DELETE") {
      return jsonResp(200, { deleted: true, deleting: false });
    }
    if (req.url.endsWith("/advance")) {
      return jsonResp(200, {
        applied: (req.body as { apply?: boolean }).apply ?? false,
        startSeq: 0,
        endSeq: 40,
        count: 40,
        nextCursorChunkStart: 40,
      });
    }
    if (req.url.endsWith("/messages")) {
      return jsonResp(200, { startSeq: 0, endSeq: 2, tailSeq: 2, deduplicated: false });
    }
    if (req.method === "GET" && (req.url.endsWith("/queues") || req.url.endsWith("/scope/s1/queues"))) {
      return jsonResp(200, { queues: [SAMPLE_VIEW], partial: false, missing: [], missingRanges: [] });
    }
    return jsonResp(200, SAMPLE_VIEW);
  });

  const c = connect({ url: "http://n1:8080", fetch: fake });
  const created = await c.queues.put("ingest", {
    target: { service: "Worker", handler: "run" },
    ratePerSec: 100,
    batchSize: 10,
    deadLetterQueue: "ingest-dlq",
    onFailure: { service: "Alerts", handler: "onFailed", key: "ops" },
    debounceMs: 5000,
    debounceMaxWaitMs: 20000,
    singletonMode: "skip",
  });
  assert.equal(created.name, "ingest");
  assert.equal(created.deadLetterQueue, "ingest-dlq");
  assert.deepEqual(created.onFailure, { service: "Alerts", handler: "onFailed", key: "ops" });
  assert.equal(created.debounceMs, 5000);
  assert.equal(created.debounceMaxWaitMs, 20000);
  assert.equal(created.singletonMode, "skip");
  assert.equal(seen[0]?.method, "PUT");
  assert.equal(seen[0]?.url, "http://n1:8080/queues/ingest");
  assert.equal((seen[0]?.body as { deadLetterQueue?: string }).deadLetterQueue, "ingest-dlq");
  assert.equal((seen[0]?.body as { debounceMs?: number }).debounceMs, 5000);
  assert.equal((seen[0]?.body as { debounceMaxWaitMs?: number }).debounceMaxWaitMs, 20000);
  assert.equal((seen[0]?.body as { singletonMode?: string }).singletonMode, "skip");
  assert.deepEqual((seen[0]?.body as { onFailure?: unknown }).onFailure, {
    service: "Alerts",
    handler: "onFailed",
    key: "ops",
  });

  assert.equal(await c.queues.get("missing"), undefined);
  assert.equal(await c.queues.delete("missing"), undefined);

  const q = c.queue("ingest", { scope: "s1" });
  const ack = await q.enqueue(
    [
      { key: "doc-1", body: { a: 1 }, eventTimestampMs: 1_700_000_000_000 },
      { body: { a: 2 } },
    ],
    { matchSeq: 0 },
  );
  assert.equal(ack.endSeq, 2);
  const enqReq = seen.at(-1)!;
  assert.equal(enqReq.url, "http://n1:8080/scope/s1/queues/ingest/messages");
  assert.ok(enqReq.headers["idempotency-key"] && enqReq.headers["idempotency-key"].length >= 16);
  assert.deepEqual(enqReq.body, {
    messages: [
      { key: "doc-1", body: { a: 1 }, eventTimestampMs: 1_700_000_000_000 },
      { body: { a: 2 } },
    ],
    matchSeq: 0,
  });

  const dry = await q.advance(0);
  assert.equal(dry.applied, false);
  assert.deepEqual(seen.at(-1)?.body, { pastChunk: 0, apply: false });

  const applied = await q.advance(0, { apply: true });
  assert.equal(applied.applied, true);
  assert.deepEqual(seen.at(-1)?.body, { pastChunk: 0, apply: true });

  await q.pause();
  assert.equal(seen.at(-1)?.url, "http://n1:8080/scope/s1/queues/ingest/pause");
  await q.resume();
  assert.equal(seen.at(-1)?.url, "http://n1:8080/scope/s1/queues/ingest/resume");
  const del = await q.delete();
  assert.deepEqual(del, { deleted: true, deleting: false });

  const list = await c.queues.list({ scope: "s1" });
  assert.equal(list.queues.length, 1);
  assert.equal(seen.at(-1)?.url, "http://n1:8080/scope/s1/queues");
});

test("enqueue retries 504 with same auto-UUID Idempotency-Key; non-idempotent 504 does not retry", async () => {
  const { fetch: fake, seen } = makeFakeFetch((req, n) => {
    if (req.url.endsWith("/messages") && n === 1) {
      return jsonResp(504, { error: "gateway timeout" });
    }
    if (req.url.endsWith("/messages")) {
      return jsonResp(200, { startSeq: 0, endSeq: 1, tailSeq: 1, deduplicated: true });
    }
    return jsonResp(504, { error: "gateway timeout" });
  });

  const c = connect({ url: "http://n1:8080", fetch: fake, maxAttempts: 4 });
  const ack = await c.queue("q").enqueue([{ body: 1 }]);
  assert.equal(ack.deduplicated, true);
  assert.equal(seen.length, 2);
  assert.equal(seen[0]?.headers["idempotency-key"], seen[1]?.headers["idempotency-key"]);

  // Without Idempotency-Key (e.g. pause), 504 fails immediately without retry.
  const before = seen.length;
  await assert.rejects(
    () => c.queue("q").pause(),
    (e: unknown) => e instanceof CairnHttpError && e.status === 504,
  );
  assert.equal(seen.length, before + 1);
});

test("429 queue_bytes_limit fails fast while 429 queue_overloaded retries honoring Retry-After", async () => {
  const { fetch: fake, seen } = makeFakeFetch((req, n) => {
    if (req.url.includes("/queues/full/")) {
      return jsonResp(429, { error: "backlog full", code: "queue_bytes_limit" }, { "retry-after": "0" });
    }
    if (n <= 2) {
      return jsonResp(429, { error: "saturated", code: "queue_overloaded" }, { "retry-after": "0" });
    }
    return jsonResp(200, { startSeq: 0, endSeq: 1, tailSeq: 1, deduplicated: false });
  });

  const c = connect({ url: "http://n1:8080", fetch: fake, maxAttempts: 4 });
  await assert.rejects(
    () => c.queue("full").enqueue([{ body: 1 }]),
    (e: unknown) => e instanceof CairnHttpError && e.status === 429 && e.code === "queue_bytes_limit",
  );
  assert.equal(seen.length, 1, "queue_bytes_limit must not retry");

  const ack = await c.queue("busy").enqueue([{ body: 1 }]);
  assert.equal(ack.endSeq, 1);
  assert.equal(seen.length, 3, "queue_overloaded must retry until 200");
});
