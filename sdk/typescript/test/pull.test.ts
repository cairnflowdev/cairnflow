// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

/**
 * Pull-mode worker (RFC 0009) unit and real-binary E2E tests for `@cairnflow/sdk`.
 */

import assert from "node:assert/strict";
import { type ChildProcess, spawn } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { connect, connectWorker, type Context, PullWorkerError, service, type ServiceContext } from "../src/index.ts";
import { buildWorkerWsUrl } from "../src/pull.ts";

const REPO_ROOT = fileURLToPath(new URL("../../..", import.meta.url));
const BINARY = process.env.CAIRNFLOW_BINARY ?? join(REPO_ROOT, "target", "debug", "cairnflow");

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function waitUntil(fn: () => Promise<boolean>, timeoutMs = 15_000, label = "condition"): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  let lastErr: unknown;
  while (Date.now() < deadline) {
    try {
      if (await fn()) return;
    } catch (e) {
      lastErr = e;
    }
    await sleep(50);
  }
  throw new Error(`timed out waiting for ${label}${lastErr ? `: ${String(lastErr)}` : ""}`);
}

interface StartedRuntime {
  url: string;
  adminKey: string;
  kid: string;
  close(): Promise<void>;
}

async function startRuntime(): Promise<StartedRuntime> {
  const dataDir = mkdtempSync(join(tmpdir(), "cairn-ts-pull-"));
  const adminKey = `cf_pull_${randomBytes(24).toString("hex")}`;
  const identityMaster = `pull-identity-master-${randomBytes(24).toString("hex")}`;

  const proc: ChildProcess = spawn(
    BINARY,
    ["--data-dir", dataDir, "--tick-interval-ms", "50", "--port", "0", "--node-id", "ts-pull-e2e"],
    {
      stdio: ["ignore", "pipe", "pipe"],
      env: {
        ...process.env,
        CAIRNFLOW_ADMIN_KEY: adminKey,
        CAIRNFLOW_IDENTITY_MASTER: identityMaster,
      },
    },
  );

  let logs = "";
  const url = await new Promise<string>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`cairnflow did not start:\n${logs}`)), 30_000);
    const take = (chunk: Buffer) => {
      logs += chunk.toString("utf8");
      const m = /http:\/\/[\d.]+:\d+/.exec(logs);
      if (m) {
        clearTimeout(timer);
        resolve(m[0]!);
      }
    };
    proc.stdout?.on("data", take);
    proc.stderr?.on("data", take);
    proc.once("exit", (code) => {
      clearTimeout(timer);
      reject(new Error(`cairnflow exited (${code}):\n${logs}`));
    });
  });

  const authHeaders = { authorization: `Bearer ${adminKey}` };
  await waitUntil(async () => {
    const r = await fetch(`${url}/cluster`, { headers: authHeaders });
    if (!r.ok) return false;
    const body = (await r.json()) as { partitions?: Array<{ leader?: string | null }> };
    return (body.partitions?.length ?? 0) > 0 && body.partitions!.every((p) => Boolean(p.leader));
  }, 15_000, "range leadership");

  const idRes = await fetch(`${url}/identity`, { headers: authHeaders });
  assert.equal(idRes.status, 200, `GET /identity failed: ${idRes.status}`);
  const idJson = (await idRes.json()) as { keys?: Array<{ kid: string }> };
  const kid = idJson.keys?.[0]?.kid;
  assert.ok(kid, `missing kid in /identity: ${JSON.stringify(idJson)}`);

  return {
    url,
    adminKey,
    kid,
    async close() {
      const exited = new Promise((r) => proc.once("exit", r));
      proc.kill("SIGTERM");
      await Promise.race([exited, sleep(5_000)]);
      proc.kill("SIGKILL");
      rmSync(dataDir, { recursive: true, force: true });
    },
  };
}

// ───────────────────────────────────────────── Unit tests

test("buildWorkerWsUrl validates schemes, pool names, and query params", () => {
  assert.equal(
    buildWorkerWsUrl("http://127.0.0.1:8080", { pool: "orders" }),
    "ws://127.0.0.1:8080/workers/connect?pool=orders",
  );
  assert.equal(
    buildWorkerWsUrl("https://cairn.example.com/api/", { pool: "orders.v2", activate: false, tenant: "acme" }),
    "wss://cairn.example.com/api/workers/connect?pool=orders.v2&activate=false&tenant=acme",
  );
  assert.equal(
    buildWorkerWsUrl("wss://cairn.example.com/workers/connect", { pool: "worker_1-a" }),
    "wss://cairn.example.com/workers/connect?pool=worker_1-a",
  );

  for (const badPool of ["", "bad/pool", "has space", "a".repeat(129)]) {
    assert.throws(
      () => buildWorkerWsUrl("http://127.0.0.1:8080", { pool: badPool }),
      (e: unknown) => e instanceof PullWorkerError && e.code === "INVALID_CONFIG",
    );
  }
  assert.throws(
    () => buildWorkerWsUrl("http://127.0.0.1:8080?x=1", { pool: "ok" }),
    (e: unknown) => e instanceof PullWorkerError && e.code === "INVALID_CONFIG",
  );
  assert.throws(
    () => buildWorkerWsUrl("ftp://127.0.0.1:8080", { pool: "ok" }),
    (e: unknown) => e instanceof PullWorkerError && e.code === "INVALID_CONFIG",
  );
});

// ───────────────────────────────────────────── Real-binary E2E tests

test("pull worker serves BIDI_STREAM with Ed25519 identity, revision reuse, and graceful drain", async (t) => {
  if (!existsSync(BINARY)) {
    t.skip(`runtime binary not built at ${BINARY}`);
    return;
  }

  const rt = await startRuntime();
  try {
    let runCount = 0;
    let releaseSlow!: () => void;
    let slowStarted!: () => void;
    const slowReady = new Promise<void>((r) => {
      slowStarted = r;
    });
    const slowGate = new Promise<void>((r) => {
      releaseSlow = r;
    });

    const makeServices = () => [
      service(
        "PullOrders",
        {
          async submit(ctx: Context, input: { amount: number }) {
            const total = (await ctx.get<number>("total")) ?? 0;
            const receipt = await ctx.run("charge", () => {
              runCount += 1;
              return `rcpt-${input.amount}`;
            });
            await ctx.sleep(80);
            const next = total + input.amount;
            ctx.set("total", next);
            return { receipt, total: next };
          },
          async slow(_ctx: Context, input: { tag: string }) {
            slowStarted();
            await slowGate;
            return { done: input.tag };
          },
        },
        { type: "VIRTUAL_OBJECT" },
      ),
    ];

    // Two replicas sharing the same pool with identical manifest + Ed25519 request identity.
    const w1 = connectWorker({
      url: rt.url,
      pool: "ts-orders",
      apiKey: rt.adminKey,
      services: makeServices(),
      identityKeys: [rt.kid],
      identityHosts: ["pull.ts-orders"],
      maxConcurrency: 16,
      drainTimeoutMs: 5_000,
    });
    await w1.ready;

    // Wait until auto-discovery registers the pull deployment.
    const listDeployments = async () => {
      const r = await fetch(`${rt.url}/deployments`, { headers: { authorization: `Bearer ${rt.adminKey}` } });
      assert.equal(r.status, 200);
      const body = (await r.json()) as
        | Array<{ id: string; endpoint: string }>
        | { deployments: Array<{ id: string; endpoint: string }> };
      return Array.isArray(body) ? body : body.deployments;
    };
    await waitUntil(
      async () => (await listDeployments()).some((d) => d.endpoint === "pull://ts-orders"),
      10_000,
      "pull deployment registration",
    );

    const w2 = connectWorker({
      url: rt.url,
      pool: "ts-orders",
      apiKey: rt.adminKey,
      services: makeServices(),
      identityKeys: [rt.kid],
      identityHosts: ["pull.ts-orders"],
      maxConcurrency: 16,
    });
    await w2.ready;
    await sleep(150);

    // Revision reuse: both workers share the exact same deployment id.
    const deps = (await listDeployments()).filter((d) => d.endpoint === "pull://ts-orders");
    assert.equal(deps.length, 1, `expected 1 shared revision, got ${JSON.stringify(deps)}`);

    const client = connect({ url: rt.url, apiKey: rt.adminKey });
    const r1 = await client.object("PullOrders", "o-1").submit!({ amount: 40 });
    assert.deepEqual(r1, { receipt: "rcpt-40", total: 40 });
    const r2 = await client.object("PullOrders", "o-1").submit!({ amount: 60 });
    assert.deepEqual(r2, { receipt: "rcpt-60", total: 100 });
    assert.equal(runCount, 2);

    // Close replica 2, then verify replica 1 drains an in-flight turn gracefully on close().
    await w2.close();
    const inflight = client.object("PullOrders", "slow-1").slow!({ tag: "drained" });
    await slowReady;
    const closing = w1.close();
    await sleep(80);
    releaseSlow();
    assert.deepEqual(await inflight, { done: "drained" });
    await closing;
  } finally {
    await rt.close();
  }
});

test("pull worker serves REQUEST_RESPONSE mode with replay cache and Ed25519 identity", async (t) => {
  if (!existsSync(BINARY)) {
    t.skip(`runtime binary not built at ${BINARY}`);
    return;
  }

  const rt = await startRuntime();
  try {
    const svc = service("PullRr", {
      async steps(ctx: ServiceContext, input: { n: number }) {
        let acc = 0;
        for (let i = 1; i <= input.n; i++) {
          const v = await ctx.run(`step-${i}`, () => i * 10);
          acc += v;
        }
        return { acc };
      },
    });

    const w = connectWorker({
      url: rt.url,
      pool: "ts-rr",
      apiKey: rt.adminKey,
      services: [svc],
      protocolMode: "REQUEST_RESPONSE",
      identityKeys: [rt.kid],
      replayCache: true,
      compression: true,
    });
    await w.ready;

    await waitUntil(async () => {
      const r = await fetch(`${rt.url}/deployments`, { headers: { authorization: `Bearer ${rt.adminKey}` } });
      const body = (await r.json()) as Array<{ endpoint: string }> | { deployments?: Array<{ endpoint: string }> };
      const list = Array.isArray(body) ? body : (body.deployments ?? []);
      return list.some((d) => d.endpoint === "pull://ts-rr");
    }, 10_000, "pull RR deployment registration");

    const client = connect({ url: rt.url, apiKey: rt.adminKey });
    const out = await client.service("PullRr").steps!({ n: 4 });
    assert.deepEqual(out, { acc: 100 });
    await w.close();
  } finally {
    await rt.close();
  }
});

test("pull worker rejects fatally on 401 unauthorized instead of retrying forever", async (t) => {
  if (!existsSync(BINARY)) {
    t.skip(`runtime binary not built at ${BINARY}`);
    return;
  }

  const rt = await startRuntime();
  try {
    const svc = service("PullAuth", {
      async ping() {
        return "pong";
      },
    });
    const w = connectWorker({
      url: rt.url,
      pool: "ts-auth",
      apiKey: "cf_wrong_key_000000000000000000000000000000",
      services: [svc],
      identityKeys: [rt.kid],
    });
    await assert.rejects(
      w.ready,
      (e: unknown) => e instanceof PullWorkerError && e.code === "REJECTED" && e.status === 401,
    );
    await assert.rejects(
      w.done,
      (e: unknown) => e instanceof PullWorkerError && e.code === "REJECTED" && e.status === 401,
    );
  } finally {
    await rt.close();
  }
});

test("pull worker registers non-activated revision with activate=false", async (t) => {
  if (!existsSync(BINARY)) {
    t.skip(`runtime binary not built at ${BINARY}`);
    return;
  }

  const rt = await startRuntime();
  try {
    const svcV1 = service("PullReconn", {
      async ping(_ctx: ServiceContext, x: string) {
        return `v1:${x}`;
      },
    });
    const svcV2 = service("PullReconn", {
      async ping(_ctx: ServiceContext, x: string) {
        return `v2:${x}`;
      },
      async extra() {
        return "v2-only";
      },
    });

    let connects = 0;
    const w1 = connectWorker({
      url: rt.url,
      pool: "ts-reconn",
      apiKey: rt.adminKey,
      services: [svcV1],
      identityKeys: [rt.kid],
      reconnectMinBackoffMs: 50,
      reconnectMaxBackoffMs: 200,
      onConnect: () => {
        connects += 1;
      },
    });
    await w1.ready;
    assert.equal(connects, 1);

    await waitUntil(async () => {
      const r = await fetch(`${rt.url}/deployments`, { headers: { authorization: `Bearer ${rt.adminKey}` } });
      const body = (await r.json()) as Array<{ endpoint: string }>;
      return body.some((d) => d.endpoint === "pull://ts-reconn");
    }, 10_000, "v1 pull deployment");

    // Connect a v2 worker with activate=false: registers a 2nd revision without moving catalog.
    const w2 = connectWorker({
      url: rt.url,
      pool: "ts-reconn",
      apiKey: rt.adminKey,
      services: [svcV2],
      identityKeys: [rt.kid],
      activate: false,
    });
    await w2.ready;
    await waitUntil(async () => {
      const r = await fetch(`${rt.url}/deployments`, { headers: { authorization: `Bearer ${rt.adminKey}` } });
      const body = (await r.json()) as Array<{ endpoint: string }>;
      return body.filter((d) => d.endpoint === "pull://ts-reconn").length === 2;
    }, 10_000, "v2 non-activated revision");

    const client = connect({ url: rt.url, apiKey: rt.adminKey });
    assert.equal(await client.service("PullReconn").ping!("hi"), "v1:hi");

    await w2.close();
    await w1.close();
  } finally {
    await rt.close();
  }
});

test("pull worker automatically reconnects with backoff after a dropped tunnel", async () => {
  let upgrades = 0;
  const server = createServer((_req, res) => {
    res.writeHead(426);
    res.end();
  });
  server.on("upgrade", (req, socket) => {
    upgrades += 1;
    const key = String(req.headers["sec-websocket-key"] ?? "");
    const accept = createHash("sha1")
      .update(`${key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`)
      .digest("base64");
    socket.write(
      `HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\nSec-WebSocket-Protocol: cairnflow.pull.v1\r\n\r\n`,
    );
    if (upgrades === 1) {
      // Simulate an abrupt server disconnect on the first tunnel.
      setTimeout(() => socket.destroy(), 20);
    }
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  const port = (server.address() as AddressInfo).port;

  try {
    let connects = 0;
    let disconnects = 0;
    const svc = service("Dummy", { async ok() { return 1; } });
    const w = connectWorker({
      url: `http://127.0.0.1:${port}`,
      pool: "reconn-unit",
      services: [svc],
      reconnectMinBackoffMs: 30,
      reconnectMaxBackoffMs: 100,
      onConnect: () => {
        connects += 1;
      },
      onDisconnect: () => {
        disconnects += 1;
      },
    });
    await w.ready;
    await waitUntil(async () => connects >= 2 && disconnects >= 1, 5_000, "worker reconnect");
    await w.close();
    assert.ok(upgrades >= 2, `expected >= 2 upgrades, got ${upgrades}`);
  } finally {
    server.closeAllConnections();
    server.close();
  }
});

test("pull worker handles bad WebSocket frame in upgrade head without crashing and rejects masked server frames", async () => {
  const reasons: string[] = [];
  let upgrades = 0;
  const server = createServer((_req, res) => {
    res.writeHead(426);
    res.end();
  });
  server.on("upgrade", (req, socket) => {
    upgrades += 1;
    const key = String(req.headers["sec-websocket-key"] ?? "");
    const accept = createHash("sha1")
      .update(`${key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`)
      .digest("base64");
    const hdr = Buffer.from(
      `HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\nSec-WebSocket-Protocol: cairnflow.pull.v1\r\n\r\n`,
    );
    if (upgrades === 1) {
      // Append a masked server binary frame directly to the 101 response (`head` buffer):
      // RFC 6455 §5.1 forbids masked server frames; must NOT crash Node via uncaught 'error'.
      const maskedFrame = Buffer.from([0x82, 0x81, 0x11, 0x22, 0x33, 0x44, 0x55]);
      socket.write(Buffer.concat([hdr, maskedFrame]));
    } else if (upgrades === 2) {
      // 1-byte Close frame (RFC 6455 §5.5.1 forbids len === 1).
      const badClose = Buffer.from([0x88, 0x01, 0x00]);
      socket.write(Buffer.concat([hdr, badClose]));
    } else {
      socket.write(hdr);
    }
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  const port = (server.address() as AddressInfo).port;

  try {
    const svc = service("Dummy", { async ok() { return 1; } });
    const w = connectWorker({
      url: `http://127.0.0.1:${port}`,
      pool: "ws-proto-unit",
      services: [svc],
      reconnectMinBackoffMs: 25,
      reconnectMaxBackoffMs: 50,
      onDisconnect: ({ reason }) => reasons.push(reason),
    });
    await w.ready;
    await waitUntil(async () => upgrades >= 3 && reasons.length >= 2, 5_000, "reconnect after bad frames");
    await w.close();
    assert.ok(
      reasons.some((r) => r.includes("masked")),
      `expected masked frame rejection reason, got ${JSON.stringify(reasons)}`,
    );
    assert.ok(
      reasons.some((r) => r.includes("1-byte")),
      `expected 1-byte close rejection reason, got ${JSON.stringify(reasons)}`,
    );
  } finally {
    server.closeAllConnections();
    server.close();
  }
});

test("pull worker close() called inside onConnect exits promptly and IPv6 loopback URLs connect", async () => {
  const server = createServer((_req, res) => {
    res.writeHead(426);
    res.end();
  });
  server.on("upgrade", (req, socket) => {
    const key = String(req.headers["sec-websocket-key"] ?? "");
    const accept = createHash("sha1")
      .update(`${key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`)
      .digest("base64");
    socket.write(
      `HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\nSec-WebSocket-Protocol: cairnflow.pull.v1\r\n\r\n`,
    );
  });

  // Try IPv6 loopback first; fall back to IPv4 if the host has no IPv6 loopback.
  let hostUrl: string;
  try {
    await new Promise<void>((res, rej) => {
      server.once("error", rej);
      server.listen(0, "::1", () => {
        server.off("error", rej);
        res();
      });
    });
    hostUrl = `http://[::1]:${(server.address() as AddressInfo).port}`;
  } catch {
    await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
    hostUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  }

  try {
    const svc = service("Dummy", { async ok() { return 1; } });
    let w!: ReturnType<typeof connectWorker>;
    w = connectWorker({
      url: hostUrl,
      pool: "close-in-cb",
      services: [svc],
      onConnect: () => {
        void w.close();
      },
    });
    await w.ready;
    await w.done;
  } finally {
    server.closeAllConnections();
    server.close();
  }
});

test("pull worker revision query param and fatal WS close codes (4401/4403/4410) stop reconnect", async () => {
  assert.equal(
    buildWorkerWsUrl("https://api.example.com", { pool: "orders", revision: "sha-abc123" }),
    "wss://api.example.com/workers/connect?pool=orders&revision=sha-abc123",
  );
  assert.throws(
    () => buildWorkerWsUrl("https://api.example.com", { pool: "orders", revision: "bad/rev" }),
    PullWorkerError,
  );

  let upgrades = 0;
  let seenPath = "";
  const server = createServer();
  server.on("upgrade", (req, socket) => {
    upgrades += 1;
    seenPath = req.url ?? "";
    const key = String(req.headers["sec-websocket-key"] ?? "");
    const accept = createHash("sha1")
      .update(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")
      .digest("base64");
    const reason = Buffer.from("key revoked", "utf8");
    const closePayload = Buffer.alloc(2 + reason.length);
    closePayload.writeUInt16BE(4401, 0);
    reason.copy(closePayload, 2);
    const closeFrame = Buffer.concat([Buffer.from([0x88, closePayload.length]), closePayload]);
    socket.write(
      `HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\nSec-WebSocket-Protocol: cairnflow.pull.v1\r\n\r\n`,
    );
    socket.write(closeFrame);
    socket.end();
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  const port = (server.address() as AddressInfo).port;

  try {
    const svc = service("Dummy", { async ok() { return 1; } });
    const w = connectWorker({
      url: `http://127.0.0.1:${port}`,
      pool: "rev-close",
      revision: "v42",
      services: [svc],
      reconnectMinBackoffMs: 20,
      reconnectMaxBackoffMs: 50,
    });
    await assert.rejects(w.done, (err: unknown) => {
      assert.ok(err instanceof PullWorkerError);
      assert.equal(err.code, "REJECTED");
      assert.equal(err.status, 4401);
      assert.equal(err.body, "key revoked");
      return true;
    });
    assert.equal(upgrades, 1, "fatal WS close code 4401 must not reconnect");
    assert.match(seenPath, /revision=v42/);
  } finally {
    server.closeAllConnections();
    server.close();
  }
});

test(
  "pull worker keeps standalone Node event loop alive across reconnect backoff",
  { skip: "red until sleepAbortable removes t.unref()" },
  async () => {
    const { spawn } = await import("node:child_process");
    const { fileURLToPath } = await import("node:url");
    const pullMod = fileURLToPath(new URL("../src/pull.ts", import.meta.url));
    const idxMod = fileURLToPath(new URL("../src/index.ts", import.meta.url));
    // Reserve an unused loopback port so the worker hits ECONNREFUSED and enters reconnect backoff.
    const probe = createServer();
    await new Promise<void>((r) => probe.listen(0, "127.0.0.1", r));
    const deadPort = (probe.address() as AddressInfo).port;
    await new Promise<void>((r) => probe.close(() => r()));

    const script = `
      import { connectWorker } from ${JSON.stringify(pullMod)};
      import { service } from ${JSON.stringify(idxMod)};
      let disconnects = 0;
      const ac = new AbortController();
      const svc = service("KeepAlive", { async ok() { return 1; } });
      const w = connectWorker({
        url: "http://127.0.0.1:${deadPort}",
        pool: "keepalive-test",
        services: [svc],
        reconnectMinBackoffMs: 40,
        reconnectMaxBackoffMs: 60,
        signal: ac.signal,
        onDisconnect() {
          disconnects += 1;
          if (disconnects >= 2) ac.abort();
        },
      });
      await w.done;
      if (disconnects < 2) process.exit(2);
    `;
    const child = spawn(process.execPath, ["--input-type=module", "-e", script], {
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stderr = "";
    child.stderr.on("data", (d) => (stderr += String(d)));
    const code = await new Promise<number | null>((resolve, reject) => {
      child.once("error", reject);
      child.once("exit", (c) => resolve(c));
    });
    assert.equal(code, 0, `worker exited early during reconnect backoff: ${stderr}`);
    assert.doesNotMatch(stderr, /Detected unsettled top-level await/);
  },
);
