// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

/**
 * Drop-in Web Fetch BFF proxy for {@link cairnChatTransport} — subpath
 * `@cairnflow/sdk/proxy`. Zero `node:*` imports and zero external dependencies:
 * works as a Next.js App Router route (`export const GET = proxy; export const POST = proxy;`),
 * Hono/Remix handler, Cloudflare Worker, Deno, Bun, or Node server.
 *
 * What it handles for you:
 * - Strict route allowlist scoped to one `service`, `handler` (`send`), `stream` (`ui`),
 *   and optional `scope` — browsers cannot call any other service, handler, or scope.
 * - Keeps the Cairnflow API key on the server and strips browser `Cookie`/`Authorization`.
 * - Sends `x-cairn-forward: leader` and fails over across multi-node `urls` via `Transport`.
 * - Streams SSE with zero event buffering and sanitizes `event: moved` `"leader"` fields
 *   to `null` so internal cluster addresses never leak to browsers.
 * - Tracks `invocationId → chatId` from `send`/`active`/`messages` responses (with an
 *   optional stateless `resolveChatId` hook for multi-replica / serverless deployments) so
 *   `authorize(req, ctx)` can enforce per-chat ownership.
 */

import { Transport, type TransportSeed } from "./transport.ts";

/** Allowed Cairnflow chat routes exposed by {@link createChatProxy}. */
export type ChatProxyRoute =
  | "send"
  | "active"
  | "messages"
  | "approve"
  | "promise"
  | "stream"
  | "cancel"
  | "attach";

/** Parsed route context passed to `authorize` and `limitKey`. */
export type ChatProxyContext =
  | { readonly route: "send" | "active" | "messages"; readonly chatId: string }
  | { readonly route: "approve" | "promise"; readonly chatId: string; readonly approvalId: string }
  | { readonly route: "stream" | "cancel" | "attach"; readonly invocationId: string; readonly chatId?: string };

/** Return `true` to allow, `false` for `403`, or a custom `Response` (e.g. `401`). */
export type ChatProxyAuthorizeResult = boolean | Response;

export type ChatProxyOptions = TransportSeed & {
  /** Cairnflow API key (`cf_…`, an Invoke-only key is enough). Never sent to browsers. */
  readonly apiKey?: string;
  /** Virtual object name allowed through the proxy (e.g. `"Chat"`). */
  readonly service: string;
  /** Handler receiving chat messages (default `"send"`). */
  readonly handler?: string;
  /** Ephemeral UI stream name allowed through the proxy (default `"ui"`). */
  readonly stream?: string;
  /** Scope required for object and promise routes, when your chat object is scoped. */
  readonly scope?: string;
  /**
   * Optional mount prefix (e.g. `"/api/chat-proxy"`). When set, requests outside
   * `basePath` get `404`; when omitted, allowed routes are matched on the path suffix.
   */
  readonly basePath?: string;
  /**
   * Authorize every request before forwarding to Cairnflow.
   *
   * On `stream`, `cancel`, and `attach`, `ctx.chatId` is filled automatically from the
   * proxy's bounded in-memory map (populated from `send`, `active`, and `messages`
   * responses) or from `resolveChatId` when running on serverless / multiple replicas.
   */
  readonly authorize?: (
    request: Request,
    ctx: ChatProxyContext,
  ) => ChatProxyAuthorizeResult | Promise<ChatProxyAuthorizeResult>;
  /**
   * Optional stateless lookup for `invocationId → chatId` when a `stream`, `cancel`,
   * or `attach` request lands on a different server instance than `send`.
   */
  readonly resolveChatId?: (
    invocationId: string,
    request: Request,
  ) => string | null | undefined | Promise<string | null | undefined>;
  /** Optional per-request flow-control `x-cairn-limit-key` header value. */
  readonly limitKey?: (
    request: Request,
    ctx: ChatProxyContext,
  ) => string | null | undefined | Promise<string | null | undefined>;
  /** Extra headers added to every upstream request to Cairnflow. */
  readonly headers?: Readonly<Record<string, string>>;
  /**
   * Rewrite `"leader":"..."` to `"leader":null` in SSE `moved` events so internal
   * cluster hostnames are never exposed to browsers (default `true`).
   */
  readonly sanitizeLeader?: boolean;
  /**
   * Allow `?mode=hard` on `/invocations/{id}/cancel` (default `false`: always forces
   * cooperative `?mode=signal` so browsers cannot trigger hard cancels).
   */
  readonly allowHardCancel?: boolean;
  /**
   * Follow `503` `leader` redirects directly from the proxy (default `false`: uses
   * `x-cairn-forward: leader` + multi-node `urls` failover so host-to-Docker setups
   * never attempt to dial container-internal hostnames).
   */
  readonly followLeader?: boolean;
  /** Maximum cached `invocationId → chatId` entries kept in memory (default `10_000`). */
  readonly maxTrackedInvocations?: number;
  /** Upstream request attempt cap forwarded to `Transport` (default `8`). */
  readonly maxAttempts?: number;
  /** Upstream request time cap in ms forwarded to `Transport` (default `30_000`). */
  readonly maxElapsedMs?: number;
  /** Replacement `fetch` (tests, custom runtimes). */
  readonly fetch?: typeof fetch;
};

/** Standard Web Fetch handler (`export const GET = proxy; export const POST = proxy;`). */
export type ChatProxyHandler = (request: Request) => Promise<Response>;

type MatchedRoute =
  | { readonly ctx: ChatProxyContext; readonly upstreamPath: string; readonly isStream: boolean };

function jsonResponse(status: number, body: Record<string, unknown>): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  });
}

function decodeSegment(seg: string): string | null {
  try {
    const d = decodeURIComponent(seg);
    return d.length === 0 || d.includes("/") || d.includes("\\") ? null : d;
  } catch {
    return null;
  }
}

function stripBasePath(pathname: string, basePath: string | undefined): string | null {
  if (basePath === undefined) return pathname;
  const base = basePath.replace(/\/+$/, "");
  if (base === "") return pathname;
  if (pathname === base) return "/";
  if (!pathname.startsWith(`${base}/`)) return null;
  return pathname.slice(base.length);
}

/**
 * Extracts the Cairnflow route tail from `pathname` when `basePath` is omitted,
 * or validates exact subpath when `basePath` is set.
 */
function routeTail(pathname: string, basePath: string | undefined, scope: string | undefined): string | null {
  const stripped = stripBasePath(pathname, basePath);
  if (stripped === null) return null;
  if (basePath !== undefined) return stripped;
  if (scope !== undefined) {
    const scopePrefix = `/scope/${encodeURIComponent(scope)}/`;
    const idx = stripped.lastIndexOf(scopePrefix);
    if (idx >= 0) return stripped.slice(idx);
  }
  const invIdx = stripped.lastIndexOf("/invocations/");
  if (invIdx >= 0) return stripped.slice(invIdx);
  // Reject any `/scope/...` when the proxy is unscoped.
  if (scope === undefined && /(?:^|\/)scope\//.test(stripped)) return null;
  const invokeIdx = stripped.lastIndexOf("/invoke/");
  if (invokeIdx >= 0) return stripped.slice(invokeIdx);
  const promIdx = stripped.lastIndexOf("/promises/");
  if (promIdx >= 0) return stripped.slice(promIdx);
  return null;
}

function nonNegativeIntParam(raw: string | null): string | null {
  if (raw === null) return null;
  return /^\d+$/.test(raw) ? raw : null;
}

function matchRoute(
  method: string,
  url: URL,
  opts: {
    service: string;
    handler: string;
    stream: string;
    scope: string | undefined;
    basePath: string | undefined;
    allowHardCancel: boolean;
  },
): MatchedRoute | "not_found" | "forbidden" {
  const stripped = stripBasePath(url.pathname, opts.basePath);
  if (stripped === null) return "not_found";
  const tail = routeTail(url.pathname, opts.basePath, opts.scope);
  if (tail === null) return "forbidden";

  const scopePrefix = opts.scope === undefined ? "" : `/scope/${encodeURIComponent(opts.scope)}`;
  const svcEnc = encodeURIComponent(opts.service);

  // 1. Invocation routes (never scoped in path).
  if (tail.startsWith("/invocations/")) {
    const parts = tail.slice("/invocations/".length).split("/");
    const id = parts[0] !== undefined ? decodeSegment(parts[0]) : null;
    if (id === null) return "forbidden";
    const idEnc = encodeURIComponent(id);
    if (method === "GET" && parts.length === 3 && parts[1] === "streams") {
      const st = decodeSegment(parts[2]!);
      if (st !== opts.stream) return "forbidden";
      const from = nonNegativeIntParam(url.searchParams.get("from"));
      const q = from === null ? "" : `?from=${from}`;
      return {
        ctx: { route: "stream", invocationId: id },
        upstreamPath: `/invocations/${idEnc}/streams/${encodeURIComponent(opts.stream)}${q}`,
        isStream: true,
      };
    }
    if (method === "POST" && parts.length === 2 && parts[1] === "cancel") {
      const requested = url.searchParams.get("mode");
      const hard = opts.allowHardCancel && requested === "hard";
      const q = hard ? "" : "?mode=signal";
      return {
        ctx: { route: "cancel", invocationId: id },
        upstreamPath: `/invocations/${idEnc}/cancel${q}`,
        isStream: false,
      };
    }
    if (method === "POST" && parts.length === 2 && parts[1] === "attach") {
      const waitMs = nonNegativeIntParam(url.searchParams.get("wait_ms"));
      const q = waitMs === null ? "" : `?wait_ms=${waitMs}`;
      return {
        ctx: { route: "attach", invocationId: id },
        upstreamPath: `/invocations/${idEnc}/attach${q}`,
        isStream: false,
      };
    }
    return "forbidden";
  }

  // 2. Object / promise routes: enforce scope prefix strictly.
  let rest = tail;
  if (opts.scope !== undefined) {
    if (!rest.startsWith(`${scopePrefix}/`)) return "forbidden";
    rest = rest.slice(scopePrefix.length);
  } else if (rest.startsWith("/scope/")) {
    return "forbidden";
  }

  if (method === "POST" && rest.startsWith("/invoke/")) {
    const parts = rest.slice("/invoke/".length).split("/");
    const svc = parts[0] !== undefined ? decodeSegment(parts[0]) : null;
    if (svc !== opts.service) return "forbidden";
    const key = url.searchParams.get("key");
    if (key === null || key.length === 0) return "forbidden";
    const keyEnc = encodeURIComponent(key);

    if (parts.length === 3 && decodeSegment(parts[1]!) === opts.handler && parts[2] === "send") {
      return {
        ctx: { route: "send", chatId: key },
        upstreamPath: `${scopePrefix}/invoke/${svcEnc}/${encodeURIComponent(opts.handler)}/send?key=${keyEnc}`,
        isStream: false,
      };
    }
    if (parts.length === 2 && parts[1] === "active") {
      return {
        ctx: { route: "active", chatId: key },
        upstreamPath: `${scopePrefix}/invoke/${svcEnc}/active?key=${keyEnc}`,
        isStream: false,
      };
    }
    if (parts.length === 2 && parts[1] === "messages") {
      return {
        ctx: { route: "messages", chatId: key },
        upstreamPath: `${scopePrefix}/invoke/${svcEnc}/messages?key=${keyEnc}`,
        isStream: false,
      };
    }
    return "forbidden";
  }

  if (rest.startsWith("/promises/")) {
    const parts = rest.slice("/promises/".length).split("/");
    const svc = parts[0] !== undefined ? decodeSegment(parts[0]) : null;
    const chatId = parts[1] !== undefined ? decodeSegment(parts[1]) : null;
    const approvalId = parts[2] !== undefined ? decodeSegment(parts[2]) : null;
    if (svc !== opts.service || chatId === null || approvalId === null) return "forbidden";
    const base = `${scopePrefix}/promises/${svcEnc}/${encodeURIComponent(chatId)}/${encodeURIComponent(approvalId)}`;
    if (method === "POST" && parts.length === 4 && parts[3] === "resolve") {
      return {
        ctx: { route: "approve", chatId, approvalId },
        upstreamPath: `${base}/resolve`,
        isStream: false,
      };
    }
    if (method === "GET" && parts.length === 3) {
      return {
        ctx: { route: "promise", chatId, approvalId },
        upstreamPath: base,
        isStream: false,
      };
    }
    return "forbidden";
  }

  return "forbidden";
}

/**
 * Zero-buffering line-by-line SSE transform that rewrites `"leader":"..."` to
 * `"leader":null` inside `event: moved` blocks while flushing every completed line
 * immediately so token streaming latency is unaffected.
 */
function sanitizeSseLeader(body: ReadableStream<Uint8Array>): ReadableStream<Uint8Array> {
  const dec = new TextDecoder();
  const enc = new TextEncoder();
  let buf = "";
  let inMoved = false;

  const rewriteLine = (line: string): string => {
    const clean = line.endsWith("\r") ? line.slice(0, -1) : line;
    const eol = line.endsWith("\r") ? "\r\n" : "\n";
    if (clean === "") {
      inMoved = false;
      return `${clean}${eol}`;
    }
    if (clean.startsWith("event:")) {
      inMoved = clean.slice("event:".length).trim() === "moved";
      return `${clean}${eol}`;
    }
    if (inMoved && clean.startsWith("data:")) {
      const raw = clean.slice("data:".length).trim();
      try {
        const parsed: unknown = JSON.parse(raw);
        if (parsed !== null && typeof parsed === "object" && "leader" in parsed) {
          return `data: ${JSON.stringify({ ...(parsed as Record<string, unknown>), leader: null })}${eol}`;
        }
      } catch {
        // Not JSON; pass through unchanged.
      }
    }
    return `${clean}${eol}`;
  };

  return body.pipeThrough(
    new TransformStream<Uint8Array, Uint8Array>({
      transform(chunk, controller) {
        buf += dec.decode(chunk, { stream: true });
        let nl: number;
        let out = "";
        while ((nl = buf.indexOf("\n")) >= 0) {
          const line = buf.slice(0, nl);
          buf = buf.slice(nl + 1);
          out += rewriteLine(line);
        }
        if (out.length > 0) controller.enqueue(enc.encode(out));
      },
      flush(controller) {
        buf += dec.decode();
        if (buf.length > 0) {
          controller.enqueue(enc.encode(rewriteLine(buf).replace(/\r?\n$/, "")));
          buf = "";
        }
      },
    }),
  );
}

function sanitizeJsonLeader(raw: string): string {
  try {
    const parsed: unknown = JSON.parse(raw);
    if (parsed !== null && typeof parsed === "object" && !Array.isArray(parsed) && "leader" in parsed) {
      return JSON.stringify({ ...(parsed as Record<string, unknown>), leader: null });
    }
  } catch {
    // Not JSON; pass through unchanged.
  }
  return raw;
}

const FORWARDED_REQ_HEADERS = ["idempotency-key", "accept", "last-event-id", "content-type"] as const;
const FORWARDED_RES_HEADERS = ["content-type", "x-cairn-invocation-id", "retry-after"] as const;

/**
 * Creates a standard Web Fetch handler that safely proxies {@link cairnChatTransport}
 * requests to one or more Cairnflow cluster nodes.
 */
export function createChatProxy(opts: ChatProxyOptions): ChatProxyHandler {
  const service = opts.service;
  const handler = opts.handler ?? "send";
  const stream = opts.stream ?? "ui";
  const sanitizeLeader = opts.sanitizeLeader ?? true;
  const allowHardCancel = opts.allowHardCancel === true;
  const maxTracked = Math.max(0, opts.maxTrackedInvocations ?? 10_000);

  const seed: TransportSeed =
    opts.url !== undefined
      ? opts.urls !== undefined
        ? { url: opts.url, urls: opts.urls }
        : { url: opts.url }
      : { urls: opts.urls! };

  const baseHeaders: Record<string, string> = {
    "x-cairn-forward": "leader",
    ...opts.headers,
  };
  if (opts.apiKey !== undefined) baseHeaders["authorization"] = `Bearer ${opts.apiKey}`;

  const transport = new Transport({
    ...seed,
    headers: baseHeaders,
    followLeader: opts.followLeader ?? false,
    ...(opts.maxAttempts === undefined ? {} : { maxAttempts: opts.maxAttempts }),
    ...(opts.maxElapsedMs === undefined ? {} : { maxElapsedMs: opts.maxElapsedMs }),
    ...(opts.fetch === undefined ? {} : { fetch: opts.fetch }),
  });

  /** Bounded FIFO map of `invocationId → { chatId, isActive }` seen by this proxy instance. */
  const tracked = new Map<string, { readonly chatId: string; readonly isActive: boolean }>();
  const remember = (id: unknown, chatId: string, isActive = false): void => {
    if (maxTracked === 0 || typeof id !== "string" || id.length === 0) return;
    if (tracked.has(id)) tracked.delete(id);
    tracked.set(id, { chatId, isActive });
    if (tracked.size > maxTracked) {
      const oldest = tracked.keys().next().value;
      if (oldest !== undefined) tracked.delete(oldest);
    }
  };

  return async (request: Request): Promise<Response> => {
    const method = request.method.toUpperCase();
    if (method !== "GET" && method !== "POST") {
      return jsonResponse(405, { error: "method not allowed" });
    }
    const url = new URL(request.url);
    const matched = matchRoute(method, url, {
      service,
      handler,
      stream,
      scope: opts.scope,
      basePath: opts.basePath,
      allowHardCancel,
    });
    if (matched === "not_found") return jsonResponse(404, { error: "not found" });
    if (matched === "forbidden") return jsonResponse(403, { error: "route not allowed" });

    let ctx: ChatProxyContext = matched.ctx;
    let trackedEntry: { readonly chatId: string; readonly isActive: boolean } | undefined;
    let resolvedChatId: string | undefined;
    if (ctx.route === "stream" || ctx.route === "cancel" || ctx.route === "attach") {
      trackedEntry = tracked.get(ctx.invocationId);
      let chatId = trackedEntry?.chatId;
      if (chatId === undefined && opts.resolveChatId !== undefined) {
        const resolved = await opts.resolveChatId(ctx.invocationId, request);
        if (typeof resolved === "string" && resolved.length > 0) {
          chatId = resolved;
          resolvedChatId = resolved;
        }
      }
      if (chatId !== undefined) ctx = { ...ctx, chatId };
    }

    if (opts.authorize !== undefined) {
      const decision = await opts.authorize(request, ctx);
      if (decision instanceof Response) return decision;
      if (decision !== true) return jsonResponse(403, { error: "forbidden" });
    }
    if (
      resolvedChatId !== undefined &&
      (ctx.route === "stream" || ctx.route === "cancel" || ctx.route === "attach")
    ) {
      remember(ctx.invocationId, resolvedChatId);
    }

    const reqHeaders: Record<string, string> = {};
    for (const h of FORWARDED_REQ_HEADERS) {
      const v = request.headers.get(h);
      if (v !== null) reqHeaders[h] = v;
    }
    if (opts.limitKey !== undefined) {
      const lk = await opts.limitKey(request, ctx);
      if (typeof lk === "string" && lk.length > 0) reqHeaders["x-cairn-limit-key"] = lk;
    }

    const body = method === "GET" ? undefined : await request.text();
    let res: Response;
    try {
      res = (
        await transport.request(matched.upstreamPath, {
          method,
          headers: reqHeaders,
          ...(body === undefined ? {} : { body }),
          ...(request.signal ? { signal: request.signal } : {}),
        })
      ).res;
    } catch (e) {
      if (request.signal?.aborted) throw e;
      return jsonResponse(502, { error: "upstream unavailable" });
    }

    const resHeaders = new Headers();
    for (const h of FORWARDED_RES_HEADERS) {
      const v = res.headers.get(h);
      if (v !== null) resHeaders.set(h, v);
    }

    // Stream SSE directly through without buffering.
    const isSse =
      matched.isStream && (res.headers.get("content-type") ?? "").toLowerCase().includes("text/event-stream");
    if (isSse && res.body !== null) {
      resHeaders.set("cache-control", "no-cache, no-transform");
      resHeaders.set("x-accel-buffering", "no");
      const streamBody = sanitizeLeader ? sanitizeSseLeader(res.body) : res.body;
      return new Response(streamBody, { status: res.status, headers: resHeaders });
    }

    // Non-SSE response: record invocation IDs for future `stream`/`cancel`/`attach` authorization
    // and sanitize `leader` on `503` JSON bodies when `sanitizeLeader` is enabled.
    const needsBodyInspect =
      ctx.route === "send" ||
      ctx.route === "active" ||
      ctx.route === "messages" ||
      (ctx.route === "attach" && trackedEntry?.isActive === true) ||
      (sanitizeLeader && res.status === 503);

    if (needsBodyInspect) {
      const headerId = res.headers.get("x-cairn-invocation-id");
      const raw = await res.text();
      if (ctx.route === "send" || ctx.route === "active" || ctx.route === "messages") {
        const isActiveRoute = ctx.route === "active";
        if (headerId !== null) remember(headerId, ctx.chatId, isActiveRoute);
        try {
          const parsed = JSON.parse(raw) as { id?: unknown; status?: unknown; output?: unknown };
          if (typeof parsed.id === "string") remember(parsed.id, ctx.chatId, isActiveRoute);
          if (isActiveRoute && parsed.status === "completed" && typeof parsed.output === "string") {
            const activeId: unknown = JSON.parse(parsed.output);
            if (typeof activeId === "string") remember(activeId, ctx.chatId, false);
          }
        } catch {
          // Non-JSON error body; forward as-is.
        }
      } else if (ctx.route === "attach" && trackedEntry?.isActive === true) {
        try {
          const parsed = JSON.parse(raw) as { status?: unknown; output?: unknown };
          if (parsed.status === "completed" && typeof parsed.output === "string") {
            const activeId: unknown = JSON.parse(parsed.output);
            if (typeof activeId === "string") remember(activeId, trackedEntry.chatId, false);
          }
        } catch {
          // Non-JSON error body; forward as-is.
        }
      }
      const out = sanitizeLeader && res.status === 503 ? sanitizeJsonLeader(raw) : raw;
      return new Response(out, { status: res.status, headers: resHeaders });
    }

    return new Response(res.body, { status: res.status, headers: resHeaders });
  };
}
