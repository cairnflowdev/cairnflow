// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

/**
 * Tests for `@cairnflow/sdk/proxy` (`createChatProxy`):
 * - Zero `node:*` imports in its module graph (works on Edge, Workers, Next.js, Bun, Deno).
 * - Strict 8-route allowlist scoped to one service/handler/stream/scope; blocks everything else.
 * - Keeps API key on the server, strips browser Cookie/Authorization, forwards safe headers
 *   plus `x-cairn-forward: leader` and `x-cairn-limit-key`.
 * - Tracks `invocationId → chatId` across `send`/`active`/`messages` and supports stateless
 *   `resolveChatId` fallback for `authorize(req, ctx)`.
 * - Zero-buffering SSE pass-through with `moved.leader` rewritten to `null` even across
 *   arbitrary chunk boundaries.
 * - Multi-node `urls` failover and end-to-end wiring with `cairnChatTransport`.
 */

import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as path from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { cairnChatTransport } from "../src/client.ts";
import { type ChatProxyContext, createChatProxy } from "../src/proxy.ts";

const ID = "ab".repeat(24);
const enc = new TextEncoder();

interface Seen {
  url: string;
  method: string;
  headers: Record<string, string>;
  body: string | undefined;
}

function mockUpstream(
  handler: (req: Seen) => Response | Error | Promise<Response | Error>,
): { fetch: typeof fetch; seen: Seen[] } {
  const seen: Seen[] = [];
  return {
    seen,
    fetch: (async (input: string | URL | Request, init?: RequestInit) => {
      const rec: Seen = {
        url: String(input),
        method: init?.method ?? "GET",
        headers: { ...((init?.headers ?? {}) as Record<string, string>) },
        body: init?.body === undefined ? undefined : String(init.body),
      };
      seen.push(rec);
      const r = await handler(rec);
      if (r instanceof Error) throw r;
      return r;
    }) as typeof fetch,
  };
}

test("proxy subpath has zero node:* imports in its module graph", () => {
  const srcDir = path.resolve(fileURLToPath(new URL(".", import.meta.url)), "..", "src");
  const seen = new Set<string>();
  const queue = [path.join(srcDir, "proxy.ts")];
  const nodeImports: string[] = [];
  while (queue.length > 0) {
    const file = queue.pop()!;
    if (seen.has(file)) continue;
    seen.add(file);
    const src = fs.readFileSync(file, "utf8");
    for (const m of src.matchAll(/(?:from|import)\s+["']([^"']+)["']/g)) {
      const spec = m[1]!;
      if (spec.startsWith("node:")) nodeImports.push(`${path.basename(file)} -> ${spec}`);
      else if (spec.startsWith(".")) {
        const next = path.resolve(path.dirname(file), spec);
        if (fs.existsSync(next)) queue.push(next);
      }
    }
  }
  assert.deepEqual(nodeImports, [], `proxy subpath must have zero node:* imports: ${nodeImports.join(", ")}`);
});

test("strict allowlist blocks unauthorized services, handlers, scopes, methods, and hard cancel", async () => {
  const up = mockUpstream(() => new Response(JSON.stringify({ ok: true }), { status: 200 }));
  const proxy = createChatProxy({
    url: "http://cairn-1:8080",
    apiKey: "cf_secret",
    service: "ResearchChat",
    scope: "sandbox",
    basePath: "/api/chat-proxy",
    fetch: up.fetch,
  });

  // Outside basePath ⇒ 404.
  assert.equal((await proxy(new Request("https://app.test/other/invoke/ResearchChat/active?key=c1", { method: "POST" }))).status, 404);
  // Disallowed HTTP method ⇒ 405.
  assert.equal((await proxy(new Request("https://app.test/api/chat-proxy/invoke/ResearchChat/active?key=c1", { method: "DELETE" }))).status, 405);
  // Blocked routes ⇒ 403 and upstream is never touched.
  const blocked = [
    ["POST", "/api/chat-proxy/query"],
    ["POST", "/api/chat-proxy/admin/keys"],
    ["POST", "/api/chat-proxy/scope/sandbox/invoke/OtherService/send/send?key=c1"],
    ["POST", "/api/chat-proxy/scope/other/invoke/ResearchChat/send/send?key=c1"],
    ["POST", "/api/chat-proxy/invoke/ResearchChat/send/send?key=c1"], // missing required scope
    ["POST", "/api/chat-proxy/scope/sandbox/invoke/ResearchChat/send/send"], // missing key
    ["POST", "/api/chat-proxy/scope/sandbox/invoke/ResearchChat/secretHandler?key=c1"],
    ["GET", `/api/chat-proxy/invocations/${ID}/streams/other`],
    ["GET", `/api/chat-proxy/invocations/${ID}`],
  ] as const;
  for (const [method, p] of blocked) {
    const res = await proxy(new Request(`https://app.test${p}`, { method }));
    assert.equal(res.status, 403, `${method} ${p} must be 403`);
  }
  assert.equal(up.seen.length, 0, "blocked routes must never call upstream");

  // Hard cancel is coerced to cooperative ?mode=signal by default.
  const cancelRes = await proxy(
    new Request(`https://app.test/api/chat-proxy/invocations/${ID}/cancel?mode=hard`, { method: "POST" }),
  );
  assert.equal(cancelRes.status, 200);
  assert.equal(up.seen[0]!.url, `http://cairn-1:8080/invocations/${ID}/cancel?mode=signal`);
});

test("strips browser Cookie/Authorization, injects API key + x-cairn-forward + limitKey, and tracks id -> chatId for authorize", async () => {
  const seenCtx: ChatProxyContext[] = [];
  const up = mockUpstream((req) => {
    if (req.url.includes("/send/send")) {
      return new Response(JSON.stringify({ status: "waiting", id: ID }), {
        status: 202,
        headers: { "content-type": "application/json", "x-cairn-invocation-id": ID },
      });
    }
    return new Response(JSON.stringify({ id: ID, cancelled: true, status: "running" }), {
      status: 200,
      headers: { "content-type": "application/json" },
    });
  });

  const proxy = createChatProxy({
    url: "http://cairn-1:8080",
    apiKey: "cf_invoke_key",
    service: "Chat",
    authorize: (req, ctx) => {
      seenCtx.push(ctx);
      if (req.headers.get("x-user") === "anon") return new Response("login required", { status: 401 });
      return ctx.chatId === "chat-42";
    },
    limitKey: (req) => req.headers.get("x-user"),
    fetch: up.fetch,
  });

  // Unauthenticated ⇒ custom 401 Response.
  const unauth = await proxy(
    new Request("https://app.test/api/cairn/invoke/Chat/send/send?key=chat-42", {
      method: "POST",
      headers: { "x-user": "anon" },
      body: "{}",
    }),
  );
  assert.equal(unauth.status, 401);

  // Wrong chat ⇒ 403.
  const wrongChat = await proxy(
    new Request("https://app.test/api/cairn/invoke/Chat/send/send?key=chat-99", {
      method: "POST",
      headers: { "x-user": "alice" },
      body: "{}",
    }),
  );
  assert.equal(wrongChat.status, 403);

  // Allowed send: strips Cookie/Authorization, injects Bearer key + limit key + forward header.
  const sent = await proxy(
    new Request("https://app.test/api/cairn/invoke/Chat/send/send?key=chat-42", {
      method: "POST",
      headers: {
        "x-user": "alice",
        cookie: "session=topsecret",
        authorization: "Bearer browser-jwt",
        "idempotency-key": "idem-1",
        "content-type": "application/json",
      },
      body: JSON.stringify({ chatId: "chat-42" }),
    }),
  );
  assert.equal(sent.status, 202);
  assert.equal(up.seen[0]!.headers["authorization"], "Bearer cf_invoke_key");
  assert.equal(up.seen[0]!.headers["x-cairn-forward"], "leader");
  assert.equal(up.seen[0]!.headers["x-cairn-limit-key"], "alice");
  assert.equal(up.seen[0]!.headers["idempotency-key"], "idem-1");
  assert.equal(up.seen[0]!.headers["cookie"], undefined);

  // Subsequent cancel by invocationId gets `chatId: "chat-42"` automatically from tracked map!
  const cancelled = await proxy(
    new Request(`https://app.test/api/cairn/invocations/${ID}/cancel?mode=signal`, {
      method: "POST",
      headers: { "x-user": "alice" },
    }),
  );
  assert.equal(cancelled.status, 200);
  assert.deepEqual(seenCtx.at(-1), { route: "cancel", invocationId: ID, chatId: "chat-42" });

  // Stateless serverless replica using `resolveChatId`.
  const replica = createChatProxy({
    url: "http://cairn-1:8080",
    service: "Chat",
    resolveChatId: async (invId) => (invId === ID ? "chat-42" : null),
    authorize: (_req, ctx) => ctx.chatId === "chat-42",
    fetch: up.fetch,
  });
  const okReplica = await replica(new Request(`https://app.test/api/cairn/invocations/${ID}/cancel`, { method: "POST" }));
  assert.equal(okReplica.status, 200);
  const deniedReplica = await replica(
    new Request(`https://app.test/api/cairn/invocations/${"ff".repeat(24)}/cancel`, { method: "POST" }),
  );
  assert.equal(deniedReplica.status, 403);
});

test("SSE pass-through rewrites moved.leader to null across split chunks and fails over across multi-node urls", async () => {
  let attempts = 0;
  const up = mockUpstream((req) => {
    attempts += 1;
    if (attempts === 1) return new TypeError("node-a killed");
    assert.equal(req.url, `http://cairn-2:8080/invocations/${ID}/streams/ui?from=0`);
    const parts = [
      'event: record\nid: 0\ndata: {"offset":0,"data":{"type":"text-delta","id":"t","delta":"hi"}}\n\n',
      'event: moved\ndata: {"lea',
      'der":"cairnflow-node-b:8080"}\n\n',
      "event: reset\ndata: {}\n\n",
      'event: end\ndata: {"next":1}\n\n',
    ];
    return new Response(
      new ReadableStream({
        start(c) {
          for (const p of parts) c.enqueue(enc.encode(p));
          c.close();
        },
      }),
      { status: 200, headers: { "content-type": "text/event-stream" } },
    );
  });

  const proxy = createChatProxy({
    urls: ["http://cairn-1:8080", "http://cairn-2:8080"],
    service: "Chat",
    fetch: up.fetch,
  });
  const res = await proxy(new Request(`https://app.test/api/cairn/invocations/${ID}/streams/ui?from=0`));
  assert.equal(res.status, 200);
  assert.equal(res.headers.get("x-accel-buffering"), "no");
  assert.equal(res.headers.get("cache-control"), "no-cache, no-transform");
  const text = await res.text();
  assert.ok(!text.includes("cairnflow-node-b"), `internal leader leaked into SSE body: ${text}`);
  assert.ok(text.includes('event: moved\ndata: {"leader":null}\n\n'), `expected sanitized moved event: ${text}`);
  assert.ok(text.includes('"delta":"hi"'));
});

test("end-to-end: cairnChatTransport talking through createChatProxy (send, stream, moved, messages, approve, cancel)", async () => {
  let streamConn = 0;
  let resolvedOnce = false;
  const up = mockUpstream((req) => {
    if (req.url.includes("/invoke/Chat/send/send?key=chat-1")) {
      return new Response(JSON.stringify({ status: "waiting", id: ID }), {
        status: 202,
        headers: { "content-type": "application/json", "x-cairn-invocation-id": ID },
      });
    }
    if (req.url.includes(`/invocations/${ID}/streams/ui`)) {
      streamConn += 1;
      const body =
        streamConn === 1
          ? [
              `event: record\nid: 0\ndata: ${JSON.stringify({ offset: 0, durable: false, data: { type: "start-step" } })}\n\n`,
              `event: moved\ndata: {"leader":"cairnflow-internal-b:8080"}\n\n`,
              `event: reset\ndata: {}\n\n`,
            ].join("")
          : [
              `event: record\nid: 0\ndata: ${JSON.stringify({ offset: 0, durable: false, data: { type: "start-step" } })}\n\n`,
              `event: record\nid: 1\ndata: ${JSON.stringify({ offset: 1, durable: false, data: { type: "text-delta", id: "t", delta: "hello" } })}\n\n`,
              `event: record\nid: 2\ndata: ${JSON.stringify({ offset: 2, durable: false, data: { type: "finish-step" } })}\n\n`,
              `event: end\ndata: {"next":3}\n\n`,
            ].join("");
      return new Response(body, { status: 200, headers: { "content-type": "text/event-stream" } });
    }
    if (req.url.includes("/invoke/Chat/messages?key=chat-1")) {
      return new Response(JSON.stringify({ status: "completed", id: "m1", output: JSON.stringify([{ id: "u1" }]) }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    }
    if (req.url.includes("/invoke/Chat/active?key=chat-1")) {
      return new Response(JSON.stringify({ status: "completed", id: "a1", output: JSON.stringify(ID) }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    }
    if (req.method === "POST" && req.url.includes("/promises/Chat/chat-1/approve-tc1/resolve")) {
      const completed = !resolvedOnce;
      resolvedOnce = true;
      return new Response(JSON.stringify({ completed }), { status: 200, headers: { "content-type": "application/json" } });
    }
    if (req.method === "GET" && req.url.includes("/promises/Chat/chat-1/approve-tc1")) {
      return new Response(JSON.stringify({ completed: true, value: JSON.stringify({ approved: true }) }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    }
    if (req.method === "POST" && req.url.includes(`/invocations/${ID}/cancel?mode=signal`)) {
      return new Response(JSON.stringify({ id: ID, cancelled: true, status: "running" }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    }
    return new Response("not found", { status: 404 });
  });

  const proxy = createChatProxy({
    url: "http://cairn-1:8080",
    apiKey: "cf_secret",
    service: "Chat",
    scope: "sandbox",
    basePath: "/api/chat-proxy",
    authorize: (_req, ctx) => ctx.chatId === "chat-1",
    fetch: up.fetch,
  });

  // Wire relative browser requests directly into the Web Fetch proxy handler!
  const browserFetch = ((input: string | URL | Request, init?: RequestInit) =>
    proxy(new Request(new URL(String(input), "https://app.test"), init))) as typeof fetch;

  const transport = cairnChatTransport({
    baseUrl: "/api/chat-proxy",
    service: "Chat",
    scope: "sandbox",
    fetch: browserFetch,
  });

  const stream = await transport.sendMessages({
    chatId: "chat-1",
    messages: [{ id: "u1", role: "user", parts: [] }],
    abortSignal: undefined,
    trigger: "submit-message",
    messageId: undefined,
  });
  const chunks: Array<{ type: string; delta?: string }> = [];
  for await (const c of stream as unknown as AsyncIterable<{ type: string; delta?: string }>) chunks.push(c);
  assert.ok(chunks.some((c) => c.type === "reset-step"));
  assert.ok(chunks.some((c) => c.type === "text-delta" && c.delta === "hello"));

  assert.deepEqual(await transport.messages("chat-1"), [{ id: "u1" }]);
  await transport.approve("chat-1", "approve-tc1", { approved: true });
  // Second approve with same decision hits `completed: false` ⇒ proxy allows `GET /promises/...`!
  await transport.approve("chat-1", "approve-tc1", { approved: true });
  assert.equal(await transport.cancel("chat-1"), true);
});

test(
  "createChatProxy sanitizes leader on non-SSE 503 JSON responses and returns 502 on upstream network errors",
  async () => {
    const up503 = mockUpstream(
      () =>
        new Response(JSON.stringify({ error: "not leader", leader: "http://cairn-internal-b:8080" }), {
          status: 503,
          headers: { "content-type": "application/json" },
        }),
    );
    const proxy503 = createChatProxy({
      url: "http://cairn-internal-a:8080",
      service: "Chat",
      maxAttempts: 1,
      fetch: up503.fetch,
    });
    for (const req of [
      new Request("https://app.test/api/cairn/invoke/Chat/send/send?key=c1", { method: "POST", body: "{}" }),
      new Request(`https://app.test/api/cairn/invocations/${ID}/streams/ui`),
    ]) {
      const res = await proxy503(req);
      assert.equal(res.status, 503);
      const body = await res.json();
      assert.equal((body as { leader: unknown }).leader, null, `internal leader leaked: ${JSON.stringify(body)}`);
    }

    const upDown = mockUpstream(() => new TypeError("connect ECONNREFUSED cairn-internal-a:8080"));
    const proxyDown = createChatProxy({
      url: "http://cairn-internal-a:8080",
      service: "Chat",
      maxAttempts: 1,
      fetch: upDown.fetch,
    });
    const res502 = await proxyDown(
      new Request("https://app.test/api/cairn/invoke/Chat/messages?key=c1", { method: "POST", body: "null" }),
    );
    assert.equal(res502.status, 502);
    const errText = await res502.text();
    assert.ok(!errText.includes("cairn-internal-a"), `upstream host leaked in 502: ${errText}`);
  },
);

test(
  "createChatProxy tracks the active send invocation ID resolved via cold-start active -> 202 -> attach",
  async () => {
    const ACTIVE_ID = "aa".repeat(24);
    const SEND_ID = "bb".repeat(24);
    const up = mockUpstream((req) => {
      if (req.url.includes("/invoke/Chat/active?key=chat-1")) {
        return new Response(JSON.stringify({ status: "waiting", id: ACTIVE_ID }), {
          status: 202,
          headers: { "content-type": "application/json", "x-cairn-invocation-id": ACTIVE_ID },
        });
      }
      if (req.url.includes(`/invocations/${ACTIVE_ID}/attach`)) {
        return new Response(JSON.stringify({ status: "completed", id: ACTIVE_ID, output: JSON.stringify(SEND_ID) }), {
          status: 200,
          headers: { "content-type": "application/json" },
        });
      }
      if (req.url.includes(`/invocations/${SEND_ID}/cancel`)) {
        return new Response(JSON.stringify({ id: SEND_ID, cancelled: true, status: "running" }), {
          status: 200,
          headers: { "content-type": "application/json" },
        });
      }
      return new Response("not found", { status: 404 });
    });

    const proxy = createChatProxy({
      url: "http://cairn-1:8080",
      service: "Chat",
      authorize: (_req, ctx) => ctx.chatId === "chat-1",
      fetch: up.fetch,
    });
    const browserFetch = ((input: string | URL | Request, init?: RequestInit) =>
      proxy(new Request(new URL(String(input), "https://app.test"), init))) as typeof fetch;

    const transport = cairnChatTransport({ baseUrl: "/api/cairn", service: "Chat", fetch: browserFetch });
    // Cold reload: cancel() asks active (202) -> attaches ACTIVE_ID -> gets SEND_ID -> cancels SEND_ID.
    assert.equal(await transport.cancel("chat-1"), true);
  },
);
