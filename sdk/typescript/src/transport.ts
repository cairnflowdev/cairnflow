// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

/**
 * One transport layer for every ingress client: `connect()`
 * (`client.ts`), `readStream`, `cairnChatTransport` (`vercel.ts`). No `node:*`
 * import: runs on Node ≥ 22, browsers and the edge — it only needs `fetch`.
 *
 * The cluster's error contract (`docs/admin-api.md`, the error contract section):
 *
 * - `503` with `leader` ⇒ ask again at that leader — **one hop per attempt**,
 *   only when it has the same scheme as the original `url` (a Bearer key does not
 *   go to `http://` from an `https://`), can be turned off with `followLeader: false`;
 * - `503` without `leader` (the cluster is electing, a range is changing) ⇒ capped
 *   exponential backoff, then ask the original node again;
 * - `429` **without** `id` (`range_overloaded`, `sse_limit`: nothing created yet) ⇒
 *   wait `Retry-After` and resend; `429` with `id` (`throttled`: already durable) ⇒
 *   return it to the caller — resending is its job (usually an attach by id);
 * - a network error at a followed node ⇒ back off and return to the original node
 *   (the leader may have died, or the cluster's internal address is unreachable from
 *   the browser), and **do not follow** that node **again** in this call: the
 *   original node keeps pointing at the old leader until its lease expires, so
 *   following again burns every attempt within a few milliseconds;
 * - a cap on attempts **and** a cap on time; past the cap, return the last response
 *   or throw the last network error.
 *
 * A request that creates an invocation must carry an `Idempotency-Key` so that a
 * resend points at that same invocation (CG-1) — the transport does not add one;
 * `connect()` does.
 */

export type TransportSeed =
  | {
      /** Ingress port of any node (`http://host:port`, `host:port`, or a relative proxy path like `/api/cairn`). */
      readonly url: string;
      /** Optional extra cluster node URLs to fail over to when `url` is unreachable. */
      readonly urls?: readonly string[];
    }
  | {
      /** Ingress port of any node (`http://host:port`, `host:port`, or a relative proxy path like `/api/cairn`). */
      readonly url?: string;
      /** Cluster node URLs to try in order on connection failure; remembers the last healthy node. */
      readonly urls: readonly string[];
    };

export type TransportOptions = TransportSeed & {
  /** Headers added to every request — e.g. `authorization: Bearer <key>`. */
  readonly headers?: Readonly<Record<string, string>>;
  /**
   * Follow the `leader` of a `503`. Defaults to `false` when the base URL is a
   * relative path (e.g. `/api/cairn`, meaning a same-origin proxy) and `true` otherwise.
   */
  readonly followLeader?: boolean;
  /** Cap on the attempts of one request (default 8). */
  readonly maxAttempts?: number;
  /** Time cap of one request, including the waits (default 30 000 ms). */
  readonly maxElapsedMs?: number;
  /**
   * Network error at the original node itself: retry (default `true`) or throw at
   * once. The Vercel transport throws at once — if the browser cannot reach the
   * original node, waiting does not help.
   */
  readonly retryNetwork?: boolean;
  /** Replacement `fetch` (tests, environments without a global `fetch`). */
  readonly fetch?: typeof fetch;
};

/** One send: the last response and the node that answered it. */
export interface Sent {
  readonly res: Response;
  readonly node: string;
  /**
   * An earlier send of the **same** request failed with a network error and was
   * resent — that one may have reached the server: a `409 already_invoked` may
   * then be the caller's own.
   */
  readonly resent: boolean;
}

/** Whether `url` is a same-origin relative path (`/api/cairn` or `""` for `/`). */
export function isRelativeUrl(url: string): boolean {
  return url === "" || url.startsWith("/");
}

/**
 * Normalizes a node address or relative proxy path:
 * - `/api/cairn/` ⇒ `/api/cairn`, `/` ⇒ `""` (kept relative, never prefixed with `http://`)
 * - `http(s)://host:port/` ⇒ `http(s)://host:port`
 * - `host:port` ⇒ `http://host:port`
 */
export function normalizeUrl(node: string): string {
  const n = node.replace(/\/+$/, "");
  if (n === "" || node.startsWith("/")) return n;
  return /^https?:\/\//.test(n) ? n : `http://${n}`;
}

/** Waits `ms`, stops early (throws `signal.reason`) when `signal` aborts. */
export function sleepAbortable(ms: number, signal?: AbortSignal | null): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) return reject(signal.reason);
    const onAbort = () => {
      clearTimeout(t);
      reject(signal?.reason);
    };
    // Remove the listener once the sleep is over: the shared signal of a long-lived
    // client does not accumulate a listener per backoff.
    const t = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

const scheme = (url: string): string => {
  const i = url.indexOf(":");
  return i < 0 ? "" : url.slice(0, i);
};

/**
 * Validates a `leader` URL returned by a `503` or SSE `moved` event before forwarding
 * credentials. Requires `http:`/`https:` matching `origin`'s scheme, a non-empty host,
 * no userinfo, no query/fragment, and no non-empty path prefix. Returns canonical
 * `scheme://host[:port]` or `null` if unsafe or malformed.
 */
export function safeLeaderUrl(origin: string, candidate: string): string | null {
  if (isRelativeUrl(origin)) return null;
  const trimmed = candidate.trim();
  if (!trimmed || isRelativeUrl(trimmed)) return null;
  try {
    const orig = new URL(origin);
    if (orig.protocol !== "http:" && orig.protocol !== "https:") return null;
    let raw = trimmed;
    if (!raw.includes("://")) {
      // Bare `host:port` is accepted only on `http:` origins (never downgrading `https:`)
      // and must not carry path, query, fragment, or userinfo characters.
      if (orig.protocol !== "http:" || /[/?#@]/.test(raw)) return null;
      raw = `http://${raw}`;
    }
    const cand = new URL(raw);
    if (cand.protocol !== orig.protocol) return null;
    if (!cand.hostname) return null;
    if (cand.username !== "" || cand.password !== "") return null;
    if (cand.search !== "" || cand.hash !== "") return null;
    if (cand.pathname !== "" && cand.pathname !== "/") return null;
    return cand.origin;
  } catch {
    return null;
  }
}

/** Exponential backoff for attempt `n` (from 1): 100 ms, 200 ms, … capped at 2 s. */
export const backoffMs = (n: number): number => Math.min(2000, 100 * 2 ** Math.max(0, n - 1));

export class Transport {
  readonly url: string;
  readonly urls: readonly string[];
  readonly headers: Readonly<Record<string, string>>;
  private readonly followLeader: boolean;
  private readonly maxAttempts: number;
  private readonly maxElapsedMs: number;
  private readonly retryNetwork: boolean;
  private readonly doFetch: typeof fetch;
  private seedIndex = 0;

  constructor(opts: TransportOptions) {
    const raw: string[] = [];
    if (opts.url !== undefined) raw.push(opts.url);
    if (opts.urls !== undefined) raw.push(...opts.urls);
    const seeds = [...new Set(raw.map(normalizeUrl))];
    if (seeds.length === 0) throw new TypeError("Transport requires a url or a non-empty urls list");
    this.urls = seeds;
    this.url = seeds[0]!;
    this.headers = opts.headers ?? {};
    this.followLeader = opts.followLeader ?? !isRelativeUrl(this.url);
    this.maxAttempts = Math.max(1, opts.maxAttempts ?? 8);
    this.maxElapsedMs = opts.maxElapsedMs ?? 30_000;
    this.retryNetwork = opts.retryNetwork ?? true;
    this.doFetch = opts.fetch ?? ((...a) => fetch(...a));
  }

  /**
   * Sends `path` (with query) under the error contract at the top of the file.
   * `node`: start at this node instead of the current healthy seed (a stream reader
   * keeps the leader between reconnects).
   */
  async request(path: string, init: RequestInit = {}, node?: string): Promise<Sent> {
    const started = Date.now();
    const signal = init.signal ?? undefined;
    const headers = { ...this.headers, ...(init.headers as Record<string, string> | undefined) };
    let seedIdx = this.seedIndex;
    let at = node === undefined ? this.urls[seedIdx]! : normalizeUrl(node);
    let followed = false;
    /** Followed leaders (or seeds during this round) that did not answer. */
    const dead = new Set<string>();
    const deadSeeds = new Set<string>();
    let resent = false;
    const nextSeed = (): string | null => {
      for (let step = 1; step < this.urls.length; step++) {
        const idx = (seedIdx + step) % this.urls.length;
        const cand = this.urls[idx]!;
        if (!deadSeeds.has(cand)) {
          seedIdx = idx;
          return cand;
        }
      }
      return null;
    };
    for (let attempt = 1; ; attempt++) {
      const last = attempt >= this.maxAttempts || Date.now() - started >= this.maxElapsedMs;
      let res: Response;
      try {
        res = await this.doFetch(`${at}${path}`, { ...init, headers });
      } catch (e) {
        if (signal?.aborted) throw e;
        if (followed || !this.urls.includes(at)) {
          // A followed leader (even if also listed in `this.urls`) did not answer:
          // mark it dead for this call, back off, and return to the current seed —
          // it learns the new leader when the old lease expires.
          dead.add(at);
          at = this.urls[seedIdx]!;
          followed = false;
          if (last) throw e;
          await this.wait(backoffMs(attempt), started, signal);
          continue;
        }
        if (this.urls.length > 1) {
          dead.add(at);
          deadSeeds.add(at);
          const cur = this.urls.indexOf(at);
          if (cur >= 0) seedIdx = cur;
          const alt = nextSeed();
          if (alt !== null && !last) {
            resent = true;
            at = alt;
            followed = false;
            continue;
          }
          if (!this.retryNetwork || last) throw e;
          deadSeeds.clear();
          seedIdx = (seedIdx + 1) % this.urls.length;
          at = this.urls[seedIdx]!;
          followed = false;
          resent = true;
          await this.wait(backoffMs(attempt), started, signal);
          continue;
        }
        if (!this.retryNetwork || last) throw e;
        resent = true;
        await this.wait(backoffMs(attempt), started, signal);
        continue;
      }
      const atSeed = this.urls.indexOf(at);
      if (atSeed >= 0 && res.status !== 503) this.seedIndex = atSeed;
      if (res.status === 503) {
        const leader = await peekField(res, "leader");
        const leaderUrl =
          typeof leader === "string" && leader.length > 0
            ? safeLeaderUrl(this.urls[seedIdx]!, leader)
            : null;
        if (
          this.followLeader &&
          !followed &&
          leaderUrl !== null &&
          !isRelativeUrl(at) &&
          leaderUrl !== at &&
          !dead.has(leaderUrl) &&
          !last
        ) {
          await res.body?.cancel();
          at = leaderUrl;
          followed = true;
          continue;
        }
        if (last) return { res, node: at, resent };
        await res.body?.cancel();
        await this.wait(backoffMs(attempt), started, signal);
        if (this.urls.length > 1) {
          for (let step = 1; step <= this.urls.length; step++) {
            const idx = (seedIdx + step) % this.urls.length;
            if (!dead.has(this.urls[idx]!)) {
              seedIdx = idx;
              break;
            }
          }
        }
        at = this.urls[seedIdx]!;
        followed = false;
        continue;
      }
      if (
        res.status === 429 &&
        (await peekField(res, "id")) === undefined &&
        (await peekField(res, "code")) !== "queue_bytes_limit" &&
        !last
      ) {
        const after = Number(res.headers.get("retry-after") ?? "1");
        await res.body?.cancel();
        await this.wait(Math.max(0, Number.isFinite(after) ? after : 1) * 1000, started, signal);
        continue;
      }
      if (res.status === 504 && hasIdempotencyKey(headers) && !last) {
        await res.body?.cancel();
        resent = true;
        await this.wait(backoffMs(attempt), started, signal);
        at = this.urls[seedIdx]!;
        followed = false;
        continue;
      }
      return { res, node: at, resent };
    }
  }

  /** Waits `ms`, no longer than what is left of the time cap. */
  private async wait(ms: number, started: number, signal?: AbortSignal | null): Promise<void> {
    const left = this.maxElapsedMs - (Date.now() - started);
    await sleepAbortable(Math.max(0, Math.min(ms, left)), signal);
  }
}

/** Whether `headers` carries a non-empty `Idempotency-Key` (case-insensitive). */
function hasIdempotencyKey(headers: Readonly<Record<string, string>>): boolean {
  for (const [k, v] of Object.entries(headers)) {
    if (k.toLowerCase() === "idempotency-key" && v.trim().length > 0) return true;
  }
  return false;
}

/** A field of the JSON body (read from a `clone()`), `undefined` if absent. */
async function peekField(res: Response, name: string): Promise<unknown> {
  try {
    const v: unknown = await res.clone().json();
    return v !== null && typeof v === "object" ? (v as Record<string, unknown>)[name] : undefined;
  } catch {
    return undefined;
  }
}
