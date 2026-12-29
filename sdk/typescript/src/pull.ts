// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

/**
 * Pull-mode worker transport (RFC 0009): HTTP/2-over-WebSocket (`cairnflow.pull.v1`).
 *
 * Allows services running behind NAT, a corporate firewall, or on `localhost` to serve
 * Cairnflow invocations by opening an outbound WebSocket connection to
 * `GET /workers/connect?pool=<name>` without exposing an inbound port.
 *
 * Uses only Node.js built-ins (`node:crypto`, `node:http`, `node:https`, `node:http2`,
 * `node:stream`) — zero runtime dependencies.
 */

import { createHash, randomBytes } from "node:crypto";
import { request as httpRequest, type IncomingMessage } from "node:http";
import { createServer as createHttp2Server, type ServerHttp2Session } from "node:http2";
import { request as httpsRequest } from "node:https";
import type { Socket } from "node:net";
import { Duplex } from "node:stream";
import { EndpointCore, type ProtocolMode, warnUnverified } from "./endpoint.ts";
import { attachH2, type ServeOptions, UsedTokens } from "./serve.ts";

/** WebSocket subprotocol negotiated with Cairnflow's `GET /workers/connect`. */
export const PULL_SUBPROTOCOL = "cairnflow.pull.v1";

/** RFC 6455 §4.2.2 GUID for `Sec-WebSocket-Accept`. */
const WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

/** Maximum binary payload per outbound WebSocket frame (matches server frame bounds). */
const WS_WRITE_CHUNK = 64 << 10;

/** Maximum inbound WebSocket frame payload size (256 KiB, matches server). */
const WS_MAX_FRAME_SIZE = 256 << 10;

/** Maximum inbound fragmented WebSocket message size (1 MiB, matches server). */
const WS_MAX_MESSAGE_SIZE = 1 << 20;

/** Minimum session lifetime before resetting exponential reconnect backoff. */
const HEALTHY_SESSION_MIN_MS = 5_000;

/** Periodic HTTP/2 PING interval and timeout to detect half-open TCP drops. */
const H2_PING_INTERVAL_MS = 20_000;
const H2_PING_TIMEOUT_MS = 10_000;

const POOL_RE = /^[A-Za-z0-9._-]{1,128}$/;

export type PullWorkerErrorCode = "INVALID_CONFIG" | "REJECTED";

/** Fatal pull-worker configuration or server rejection error (not retried). */
export class PullWorkerError extends Error {
  readonly code: PullWorkerErrorCode;
  readonly status?: number;
  readonly body?: string;

  constructor(code: PullWorkerErrorCode, message: string, status?: number, body?: string) {
    super(message);
    this.name = "PullWorkerError";
    this.code = code;
    if (status !== undefined) this.status = status;
    if (body !== undefined) this.body = body;
  }
}

export interface PullWorkerOptions extends Omit<ServeOptions, "port" | "hostname"> {
  /** Base URL of the Cairnflow runtime (`http://`, `https://`, `ws://`, or `wss://`). */
  readonly url: string;
  /** Worker pool name (`pull://<pool>`): 1..=128 ASCII chars in `[A-Za-z0-9._-]`. */
  readonly pool: string;
  /** API key sent as `Authorization: Bearer <apiKey>` (required when server auth is on). */
  readonly apiKey?: string;
  /** Optional tenant query parameter (for cluster-admin keys acting on a specific tenant). */
  readonly tenant?: string;
  /**
   * Optional explicit deployment revision tag sent as `?revision=...` on `/workers/connect`.
   * Defaults to `process.env.CAIRNFLOW_WORKER_REVISION` when set, allowing code-only rolling
   * deploys to isolate in-flight invocations from older revisions.
   */
  readonly revision?: string;
  /**
   * Whether connecting a new manifest revision automatically advances the tenant's catalog
   * pointers. Default `true`.
   */
  readonly activate?: boolean;
  /** Maximum concurrent HTTP/2 streams (in-flight turns) on this worker. Default `100`. */
  readonly maxConcurrency?: number;
  /** Initial reconnect delay after a transient disconnect. Default `250` ms. */
  readonly reconnectMinBackoffMs?: number;
  /** Maximum reconnect delay cap. Default `15_000` ms. */
  readonly reconnectMaxBackoffMs?: number;
  /** Graceful HTTP/2 `GOAWAY` drain timeout on `close()` / abort. Default `30_000` ms. */
  readonly drainTimeoutMs?: number;
  /** Timeout for establishing the outbound TCP/TLS + WebSocket upgrade. Default `20_000` ms. */
  readonly connectTimeoutMs?: number;
  /** Optional AbortSignal that triggers graceful drain and shutdown. */
  readonly signal?: AbortSignal;
  /** Called each time the worker establishes a WebSocket tunnel. */
  readonly onConnect?: (info: { url: string; attempt: number }) => void;
  /** Called when a tunnel closes or fails to connect before reconnecting. */
  readonly onDisconnect?: (info: { reason: string; retryMs?: number }) => void;
}

export interface PullWorker {
  /** Resolves once the first WebSocket tunnel connects, or rejects on fatal rejection/config error. */
  readonly ready: Promise<void>;
  /** Resolves when the worker stops cleanly after `close()` or `signal` abort, or rejects on fatal error. */
  readonly done: Promise<void>;
  /** Sends HTTP/2 `GOAWAY`, waits up to `drainTimeoutMs` for in-flight turns, and closes the tunnel. */
  close(): Promise<void>;
}

/** Validates and builds the `ws://` or `wss://` URL for `GET /workers/connect`. */
export function buildWorkerWsUrl(
  serverUrl: string,
  opts: Pick<PullWorkerOptions, "pool" | "activate" | "tenant" | "revision">,
): string {
  if (!POOL_RE.test(opts.pool)) {
    throw new PullWorkerError(
      "INVALID_CONFIG",
      "pool name must be 1..=128 ASCII characters in [A-Za-z0-9._-]",
    );
  }
  const revision = opts.revision?.trim();
  if (revision !== undefined && revision !== "" && !POOL_RE.test(revision)) {
    throw new PullWorkerError(
      "INVALID_CONFIG",
      "revision must be 1..=128 ASCII characters in [A-Za-z0-9._-]",
    );
  }
  let parsed: URL;
  try {
    parsed = new URL(serverUrl.trim());
  } catch (e) {
    throw new PullWorkerError(
      "INVALID_CONFIG",
      `invalid server url: ${e instanceof Error ? e.message : String(e)}`,
    );
  }
  if (parsed.search !== "" || parsed.hash !== "") {
    throw new PullWorkerError(
      "INVALID_CONFIG",
      "url must not contain a query string or fragment",
    );
  }
  if (parsed.protocol === "https:" || parsed.protocol === "wss:") {
    parsed.protocol = "wss:";
  } else if (parsed.protocol === "http:" || parsed.protocol === "ws:") {
    parsed.protocol = "ws:";
  } else {
    throw new PullWorkerError(
      "INVALID_CONFIG",
      `url scheme must be http, https, ws, or wss (got ${parsed.protocol})`,
    );
  }
  const trimmedPath = parsed.pathname.replace(/\/+$/, "");
  parsed.pathname = trimmedPath.endsWith("/workers/connect")
    ? trimmedPath
    : trimmedPath === ""
      ? "/workers/connect"
      : `${trimmedPath}/workers/connect`;
  parsed.searchParams.set("pool", opts.pool);
  if (opts.activate === false) parsed.searchParams.set("activate", "false");
  if (opts.tenant !== undefined && opts.tenant !== "") {
    parsed.searchParams.set("tenant", opts.tenant);
  }
  if (revision !== undefined && revision !== "") {
    parsed.searchParams.set("revision", revision);
  }
  return parsed.toString();
}

/** Encodes a single masked RFC 6455 client-to-server frame. */
function encodeClientFrame(opcode: number, payload: Uint8Array): Buffer {
  const len = payload.length;
  const mask = randomBytes(4);
  let headerLen = 2 + 4;
  if (len >= 126 && len <= 0xffff) headerLen += 2;
  else if (len > 0xffff) headerLen += 8;

  const frame = Buffer.allocUnsafe(headerLen + len);
  frame[0] = 0x80 | (opcode & 0x0f); // FIN=1 + opcode
  let offset = 2;
  if (len < 126) {
    frame[1] = 0x80 | len;
  } else if (len <= 0xffff) {
    frame[1] = 0x80 | 126;
    frame.writeUInt16BE(len, 2);
    offset = 4;
  } else {
    frame[1] = 0x80 | 127;
    frame.writeBigUInt64BE(BigInt(len), 2);
    offset = 10;
  }
  frame[offset] = mask[0]!;
  frame[offset + 1] = mask[1]!;
  frame[offset + 2] = mask[2]!;
  frame[offset + 3] = mask[3]!;
  offset += 4;
  for (let i = 0; i < len; i++) {
    frame[offset + i] = payload[i]! ^ mask[i & 3]!;
  }
  return frame;
}

/**
 * Adapts a raw upgraded RFC 6455 client WebSocket (`Socket`) into a byte-oriented `Duplex`
 * stream carrying raw HTTP/2 bytes inside WebSocket Binary frames (RFC 0009 §3.2).
 */
class ClientWsByteStream extends Duplex {
  private readonly socket: Socket;
  private chunks: Buffer[] = [];
  private buffered = 0;
  private initialHead: Buffer | null;
  private started = false;
  private preStartClosed = false;
  private preStartError: Error | null = null;
  private fragKind: "none" | "binary" | "text" = "none";
  private fragBytes = 0;
  private closeSent = false;
  private ended = false;
  private readPaused = false;
  private writePaused = false;
  /** Close code & reason parsed from the server's RFC 6455 Close frame (opcode 0x8). */
  closeCode?: number;
  closeReason?: string;

  constructor(socket: Socket, head: Buffer) {
    super();
    this.socket = socket;
    this.initialHead = head.length > 0 ? head : null;
    socket.setNoDelay(true);
    // Pause the underlying socket until the caller has attached `error`/`close` listeners
    // and invoked `start()`, preventing `process.nextTick` uncaught `'error'` crashes or
    // missed `'close'` events when `head` contains a bad frame or immediate Close/FIN.
    socket.pause();

    socket.on("end", () => {
      if (!this.started) {
        this.preStartClosed = true;
        return;
      }
      this.finishReadable();
    });
    socket.on("close", () => {
      if (!this.started) {
        this.preStartClosed = true;
        return;
      }
      this.finishReadable();
      if (!this.destroyed) this.destroy();
    });
    socket.on("error", (err: Error) => {
      if (!this.started) {
        this.preStartError = err;
        return;
      }
      if (!this.destroyed) this.destroy(err);
    });
  }

  /** Begins reading WebSocket frames from the underlying socket (call after wiring listeners). */
  start(): void {
    if (this.started) return;
    this.started = true;
    this.socket.on("data", (chunk: Buffer) => this.onSocketData(chunk));
    const head = this.initialHead;
    this.initialHead = null;
    if (head !== null && head.length > 0) {
      this.onSocketData(head);
    }
    if (this.preStartError !== null) {
      const err = this.preStartError;
      this.preStartError = null;
      if (!this.destroyed) this.destroy(err);
      return;
    }
    if (this.preStartClosed || this.socket.destroyed) {
      this.finishReadable();
      if (!this.destroyed) this.destroy();
      return;
    }
    if (!this.readPaused && !this.writePaused && !this.destroyed) {
      this.socket.resume();
    }
  }

  private finishReadable(): void {
    if (!this.ended) {
      this.ended = true;
      this.push(null);
    }
  }

  private sendClose(code = 1000): void {
    if (this.closeSent || this.socket.destroyed || !this.socket.writable) return;
    this.closeSent = true;
    const body = Buffer.allocUnsafe(2);
    body.writeUInt16BE(code, 0);
    this.socket.write(encodeClientFrame(0x8, body));
  }

  private failProtocol(code: number, msg: string): void {
    this.sendClose(code);
    this.socket.end();
    if (!this.destroyed) this.destroy(new Error(msg));
  }

  private byteAt(index: number): number {
    let rem = index;
    for (const c of this.chunks) {
      if (rem < c.length) return c[rem]!;
      rem -= c.length;
    }
    return 0;
  }

  private takeBytes(count: number): Buffer {
    if (this.chunks.length === 1) {
      const only = this.chunks[0]!;
      const out = only.subarray(0, count);
      if (count === only.length) {
        this.chunks = [];
      } else {
        this.chunks[0] = only.subarray(count);
      }
      this.buffered -= count;
      return out;
    }
    const merged = Buffer.concat(this.chunks, this.buffered);
    const out = merged.subarray(0, count);
    this.chunks = count === merged.length ? [] : [merged.subarray(count)];
    this.buffered -= count;
    return out;
  }

  private onSocketData(chunk: Buffer): void {
    if (this.ended || this.destroyed) return;
    if (chunk.length > 0) {
      this.chunks.push(chunk);
      this.buffered += chunk.length;
    }

    for (;;) {
      if (this.ended || this.destroyed) return;
      if (this.buffered < 2) return;
      const b0 = this.byteAt(0);
      const b1 = this.byteAt(1);
      const fin = (b0 & 0x80) !== 0;
      const rsv = b0 & 0x70;
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      if (rsv !== 0) {
        this.failProtocol(1002, "unexpected RSV bits in WebSocket frame");
        return;
      }
      if (masked) {
        // RFC 6455 §5.1: a server MUST NOT mask frames sent to a client.
        this.failProtocol(1002, "server sent masked WebSocket frame");
        return;
      }

      let len = b1 & 0x7f;
      let offset = 2;
      if (len === 126) {
        if (this.buffered < 4) return;
        len = (this.byteAt(2) << 8) | this.byteAt(3);
        offset = 4;
      } else if (len === 127) {
        if (this.buffered < 10) return;
        const hdr = Buffer.allocUnsafe(8);
        for (let i = 0; i < 8; i++) hdr[i] = this.byteAt(2 + i);
        const big = hdr.readBigUInt64BE(0);
        if (big > BigInt(WS_MAX_FRAME_SIZE)) {
          this.failProtocol(1009, "WebSocket frame exceeds max frame size");
          return;
        }
        len = Number(big);
        offset = 10;
      }
      if (len > WS_MAX_FRAME_SIZE) {
        this.failProtocol(1009, "WebSocket frame exceeds max frame size");
        return;
      }
      const total = offset + len;
      if (this.buffered < total) return;

      const frame = this.takeBytes(total);
      const payload = Buffer.from(frame.subarray(offset, total));

      // Control frames (0x8..0xF) must not be fragmented and have payload ≤ 125 bytes.
      if (opcode >= 0x8) {
        if (!fin || len > 125) {
          this.failProtocol(1002, "invalid WebSocket control frame");
          return;
        }
        if (opcode === 0x8) {
          // RFC 6455 §5.5.1: Close body is either empty or ≥ 2 bytes (2-byte BE status code + UTF-8 reason).
          if (len === 1) {
            this.failProtocol(1002, "invalid 1-byte WebSocket close frame");
            return;
          }
          if (len >= 2) {
            this.closeCode = payload.readUInt16BE(0);
            this.closeReason = payload.subarray(2).toString("utf8");
          }
          this.sendClose(1000);
          this.finishReadable();
          this.socket.end();
          return;
        }
        if (opcode === 0x9) {
          // Ping -> Pong (backpressure-aware so a Ping flood cannot grow write buffers unboundedly).
          if (!this.closeSent && !this.socket.destroyed && this.socket.writable) {
            if (!this.socket.write(encodeClientFrame(0xa, payload)) && !this.writePaused) {
              this.writePaused = true;
              this.socket.pause();
              this.socket.once("drain", () => {
                this.writePaused = false;
                if (!this.readPaused && !this.socket.destroyed) this.socket.resume();
              });
            }
          }
          continue;
        }
        if (opcode === 0xa) {
          // Pong
          continue;
        }
        this.failProtocol(1002, `unknown WebSocket control opcode ${opcode}`);
        return;
      }

      // Data frames: Binary (0x2), Text (0x1 — ignored per RFC 0009), Continuation (0x0).
      if (opcode === 0x2) {
        if (this.fragKind !== "none") {
          this.failProtocol(1002, "unexpected binary frame during fragmented message");
          return;
        }
        if (payload.length > 0 && !this.push(payload)) {
          this.readPaused = true;
          this.socket.pause();
        }
        if (!fin) {
          this.fragKind = "binary";
          this.fragBytes = payload.length;
        }
      } else if (opcode === 0x1) {
        if (this.fragKind !== "none") {
          this.failProtocol(1002, "unexpected text frame during fragmented message");
          return;
        }
        if (!fin) {
          this.fragKind = "text";
          this.fragBytes = payload.length;
        }
      } else if (opcode === 0x0) {
        if (this.fragKind === "none") {
          this.failProtocol(1002, "unexpected continuation frame");
          return;
        }
        this.fragBytes += payload.length;
        if (this.fragBytes > WS_MAX_MESSAGE_SIZE) {
          this.failProtocol(1009, "fragmented WebSocket message exceeds max size");
          return;
        }
        if (this.fragKind === "binary" && payload.length > 0 && !this.push(payload)) {
          this.readPaused = true;
          this.socket.pause();
        }
        if (fin) {
          this.fragKind = "none";
          this.fragBytes = 0;
        }
      } else {
        this.failProtocol(1002, `unknown WebSocket data opcode ${opcode}`);
        return;
      }
    }
  }

  override _read(): void {
    this.readPaused = false;
    if (this.started && !this.writePaused && !this.socket.destroyed) this.socket.resume();
  }

  override _write(chunk: Buffer | Uint8Array, _encoding: BufferEncoding, cb: (err?: Error | null) => void): void {
    if (this.closeSent || this.socket.destroyed || !this.socket.writable) {
      cb(new Error("WebSocket tunnel is closed"));
      return;
    }
    const bytes = chunk instanceof Uint8Array ? chunk : Buffer.from(chunk);
    let offset = 0;
    let done = false;
    const finish = (err?: Error | null): void => {
      if (done) return;
      done = true;
      this.socket.off("drain", writeNext);
      this.socket.off("close", onClosed);
      this.socket.off("error", onError);
      cb(err);
    };
    const onClosed = (): void => finish(new Error("WebSocket tunnel closed while draining"));
    const onError = (err: Error): void => finish(err);
    const writeNext = (): void => {
      if (done) return;
      if (this.closeSent || this.socket.destroyed || !this.socket.writable) {
        finish(new Error("WebSocket tunnel is closed"));
        return;
      }
      while (offset < bytes.length) {
        const end = Math.min(offset + WS_WRITE_CHUNK, bytes.length);
        const frame = encodeClientFrame(0x2, bytes.subarray(offset, end));
        offset = end;
        if (!this.socket.write(frame)) {
          this.socket.once("drain", writeNext);
          this.socket.once("close", onClosed);
          this.socket.once("error", onError);
          return;
        }
      }
      finish();
    };
    writeNext();
  }

  override _final(cb: (err?: Error | null) => void): void {
    this.sendClose(1000);
    if (!this.socket.destroyed) this.socket.end();
    cb();
  }

  override _destroy(err: Error | null, cb: (err?: Error | null) => void): void {
    this.chunks = [];
    this.buffered = 0;
    this.initialHead = null;
    if (!err) this.sendClose(1000);
    if (!this.socket.destroyed) this.socket.destroy();
    cb(err);
  }
}

interface WsConnectTransientError {
  readonly fatal: false;
  readonly reason: string;
}

type WsConnectResult =
  | { readonly ok: true; readonly stream: ClientWsByteStream }
  | { readonly ok: false; readonly fatal: true; readonly error: PullWorkerError }
  | ({ readonly ok: false } & WsConnectTransientError);

function readHttpBody(res: IncomingMessage, limit = 64 << 10): Promise<string> {
  return new Promise((resolve) => {
    const chunks: Buffer[] = [];
    let total = 0;
    let done = false;
    const settle = (): void => {
      if (done) return;
      done = true;
      resolve(Buffer.concat(chunks).toString("utf8"));
    };
    res.on("data", (c: Buffer) => {
      if (total < limit) {
        const take = c.subarray(0, limit - total);
        chunks.push(take);
        total += take.length;
      }
    });
    res.on("end", settle);
    res.on("error", settle);
    res.on("close", settle);
  });
}

/** Performs the HTTP/1.1 WebSocket upgrade handshake for `cairnflow.pull.v1`. */
function dialWebSocket(
  wsUrl: string,
  opts: {
    apiKey?: string;
    maxConcurrency: number;
    connectTimeoutMs: number;
    signal: AbortSignal;
  },
): Promise<WsConnectResult> {
  return new Promise((resolve) => {
    if (opts.signal.aborted) {
      resolve({ ok: false, fatal: false, reason: "aborted" });
      return;
    }

    const u = new URL(wsUrl);
    const isTls = u.protocol === "wss:";
    const key = randomBytes(16).toString("base64");
    const expectedAccept = createHash("sha1")
      .update(key + WS_GUID)
      .digest("base64");

    const headers: Record<string, string> = {
      connection: "Upgrade",
      upgrade: "websocket",
      "sec-websocket-version": "13",
      "sec-websocket-key": key,
      "sec-websocket-protocol": PULL_SUBPROTOCOL,
      "x-cairn-max-concurrency": String(opts.maxConcurrency),
    };
    if (opts.apiKey !== undefined && opts.apiKey !== "") {
      headers.authorization = `Bearer ${opts.apiKey}`;
    }

    let settled = false;
    const finish = (res: WsConnectResult): void => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      opts.signal.removeEventListener("abort", onAbort);
      resolve(res);
    };

    const reqFn = isTls ? httpsRequest : httpRequest;
    const req = reqFn({
      protocol: isTls ? "https:" : "http:",
      // `URL.hostname` keeps `[...]` around IPv6 literals, which Node's `net.connect` rejects.
      hostname: u.hostname.replace(/^\[|\]$/g, ""),
      port: u.port !== "" ? Number(u.port) : isTls ? 443 : 80,
      path: `${u.pathname}${u.search}`,
      method: "GET",
      headers,
    });

    const onAbort = (): void => {
      req.destroy();
      finish({ ok: false, fatal: false, reason: "aborted" });
    };
    opts.signal.addEventListener("abort", onAbort, { once: true });

    const timer = setTimeout(() => {
      req.destroy();
      finish({ ok: false, fatal: false, reason: "pull worker WebSocket connect timed out" });
    }, opts.connectTimeoutMs);
    timer.unref?.();

    req.on("upgrade", (res: IncomingMessage, socket: Socket, head: Buffer) => {
      if (settled) {
        socket.destroy();
        return;
      }
      const accept = String(res.headers["sec-websocket-accept"] ?? "").trim();
      if (accept !== expectedAccept) {
        socket.destroy();
        finish({
          ok: false,
          fatal: true,
          error: new PullWorkerError(
            "REJECTED",
            "server returned invalid Sec-WebSocket-Accept",
            res.statusCode ?? 101,
          ),
        });
        return;
      }
      const proto = String(res.headers["sec-websocket-protocol"] ?? "").trim();
      if (proto !== PULL_SUBPROTOCOL) {
        socket.destroy();
        finish({
          ok: false,
          fatal: true,
          error: new PullWorkerError(
            "REJECTED",
            `server did not negotiate subprotocol ${PULL_SUBPROTOCOL} (got ${proto || "none"})`,
            res.statusCode ?? 101,
          ),
        });
        return;
      }
      finish({ ok: true, stream: new ClientWsByteStream(socket, head) });
    });

    req.on("response", (res: IncomingMessage) => {
      const status = res.statusCode ?? 0;
      void readHttpBody(res).then((body) => {
        if (status === 400 || status === 401 || status === 403 || status === 404) {
          finish({
            ok: false,
            fatal: true,
            error: new PullWorkerError(
              "REJECTED",
              `server rejected pull worker with HTTP ${status}: ${body}`,
              status,
              body,
            ),
          });
        } else {
          finish({
            ok: false,
            fatal: false,
            reason: `HTTP ${status}: ${body.slice(0, 200)}`,
          });
        }
      });
    });

    req.on("error", (err: Error) => {
      finish({ ok: false, fatal: false, reason: err.message });
    });

    req.end();
  });
}

function reconnectDelayMs(attempt: number, minMs: number, maxMs: number): number {
  const shift = Math.min(Math.max(attempt - 1, 0), 16);
  const exp = Math.min(minMs * 2 ** shift, maxMs);
  const jitter = Math.floor(Math.random() * Math.max(1, Math.floor(exp / 2)));
  return Math.min(exp + jitter, maxMs);
}

function sleepAbortable(ms: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted || ms <= 0) return Promise.resolve();
  return new Promise((resolve) => {
    const onAbort = (): void => {
      clearTimeout(t);
      resolve();
    };
    const t = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    t.unref?.();
    signal.addEventListener("abort", onAbort, { once: true });
  });
}

function finiteInt(value: number | undefined, fallback: number, min: number): number {
  const v = value !== undefined && Number.isFinite(value) ? Math.floor(value) : fallback;
  return Math.max(min, v);
}

/**
 * Connects services outbound to a Cairnflow runtime over HTTP/2-over-WebSocket
 * (`GET /workers/connect?pool=<pool>`, RFC 0009).
 *
 * Automatically reconnects on transient disconnects with exponential backoff and drains
 * in-flight turns via HTTP/2 `GOAWAY` when `close()` is called or `opts.signal` aborts.
 */
export function connectWorker(opts: PullWorkerOptions): PullWorker {
  const envRev = process.env.CAIRNFLOW_WORKER_REVISION?.trim();
  const effectiveRevision = opts.revision ?? (envRev && envRev.length > 0 ? envRev : undefined);
  const wsUrl = buildWorkerWsUrl(opts.url, { ...opts, ...(effectiveRevision !== undefined ? { revision: effectiveRevision } : {}) });
  const mode: ProtocolMode = opts.protocolMode ?? "BIDI_STREAM";
  const maxConcurrency = finiteInt(opts.maxConcurrency, 100, 1);
  const minBackoffMs = finiteInt(opts.reconnectMinBackoffMs, 250, 10);
  const maxBackoffMs = finiteInt(opts.reconnectMaxBackoffMs, 15_000, minBackoffMs);
  const drainTimeoutMs = finiteInt(opts.drainTimeoutMs, 30_000, 100);
  const connectTimeoutMs = finiteInt(opts.connectTimeoutMs, 20_000, 500);

  const core = new EndpointCore(
    opts.services,
    mode,
    opts.maxProtocolVersion,
    opts.identityKeys,
    opts.compression ?? true,
    opts.replayCache,
    opts.valueCacheBytes,
    opts.identityHosts,
    opts.segmentOrigins,
    { maxValueBytes: opts.maxValueBytes, maxTurnValueBytes: opts.maxTurnValueBytes },
  );
  if (core.verifier === undefined) warnUnverified("connectWorker()");
  const usedTokens = new UsedTokens();

  const stop = new AbortController();
  const onExternalAbort = (): void => stop.abort();
  if (opts.signal !== undefined) {
    if (opts.signal.aborted) stop.abort();
    else opts.signal.addEventListener("abort", onExternalAbort, { once: true });
  }

  let readySettled = false;
  let resolveReady!: () => void;
  let rejectReady!: (err: unknown) => void;
  const ready = new Promise<void>((res, rej) => {
    resolveReady = res;
    rejectReady = rej;
  });
  // Avoid unhandledRejection if caller only awaits `done` or `close()`.
  ready.catch(() => {});

  const markReady = (): void => {
    if (!readySettled) {
      readySettled = true;
      resolveReady();
    }
  };
  const failReady = (err: unknown): void => {
    if (!readySettled) {
      readySettled = true;
      rejectReady(err);
    }
  };

  const done = (async (): Promise<void> => {
    let attempt = 0;

    try {
      while (!stop.signal.aborted) {
        const dialed = await dialWebSocket(wsUrl, {
          ...(opts.apiKey !== undefined ? { apiKey: opts.apiKey } : {}),
          maxConcurrency,
          connectTimeoutMs,
          signal: stop.signal,
        });

        if (!dialed.ok) {
          if (dialed.fatal) {
            failReady(dialed.error);
            throw dialed.error;
          }
          if (stop.signal.aborted) {
            markReady();
            return;
          }
          attempt += 1;
          const retryMs = reconnectDelayMs(attempt, minBackoffMs, maxBackoffMs);
          opts.onDisconnect?.({ reason: dialed.reason, retryMs });
          await sleepAbortable(retryMs, stop.signal);
          continue;
        }

        const wsStream = dialed.stream;
        const connectedAt = Date.now();
        try {
          opts.onConnect?.({ url: wsUrl, attempt });
        } catch (err) {
          wsStream.destroy();
          failReady(err);
          throw err;
        }
        markReady();

        if (stop.signal.aborted) {
          wsStream.destroy();
          opts.onDisconnect?.({ reason: "aborted" });
          return;
        }

        const h2 = createHttp2Server({
          settings: { maxConcurrentStreams: maxConcurrency },
        });
        attachH2(h2, core, mode, usedTokens);

        let activeSession: ServerHttp2Session | undefined;
        let pingTimer: ReturnType<typeof setInterval> | undefined;
        let drainTimer: ReturnType<typeof setTimeout> | undefined;
        let flushTimer: ReturnType<typeof setTimeout> | undefined;
        let openStreams = 0;
        let draining = false;

        const armFlushGrace = (ms = 150): void => {
          if (flushTimer !== undefined) return;
          flushTimer = setTimeout(() => {
            if (activeSession !== undefined && !activeSession.destroyed) activeSession.destroy();
            if (!wsStream.destroyed) wsStream.destroy();
          }, ms);
          flushTimer.unref?.();
        };

        const endWsBounded = (): void => {
          if (wsStream.destroyed) return;
          const onFinish = (): void => armFlushGrace(150);
          if (wsStream.writableFinished) {
            armFlushGrace(150);
          } else {
            wsStream.once("finish", onFinish);
            wsStream.end();
          }
        };

        const armGraceAfterWritableFlushed = (): void => {
          if (wsStream.destroyed) return;
          if (!wsStream.writableNeedDrain && wsStream.writableLength === 0) {
            armFlushGrace(150);
          } else {
            const onFlushed = (): void => armFlushGrace(150);
            wsStream.once("drain", onFlushed);
            wsStream.once("finish", onFlushed);
          }
        };

        const finishDrain = (): void => {
          if (activeSession !== undefined && !activeSession.destroyed) {
            if (!activeSession.closed) {
              activeSession.close(() => endWsBounded());
            } else {
              endWsBounded();
            }
            // Wait until any buffered response frames drain to the socket before arming
            // the short peer-FIN grace timer; also keep `drainTimeoutMs` as a hard ceiling.
            armGraceAfterWritableFlushed();
            if (drainTimer === undefined) {
              drainTimer = setTimeout(() => {
                if (activeSession !== undefined && !activeSession.destroyed) activeSession.destroy();
                if (!wsStream.destroyed) wsStream.destroy();
              }, drainTimeoutMs);
              drainTimer.unref?.();
            }
          } else {
            endWsBounded();
            armFlushGrace(150);
          }
        };

        h2.on("stream", (stream) => {
          openStreams += 1;
          stream.once("close", () => {
            openStreams = Math.max(0, openStreams - 1);
            if (draining && openStreams === 0) finishDrain();
          });
        });

        const sessionEnded = new Promise<string>((resolve) => {
          let resolved = false;
          const endWith = (reason: string): void => {
            if (resolved) return;
            resolved = true;
            if (pingTimer !== undefined) {
              clearInterval(pingTimer);
              pingTimer = undefined;
            }
            if (drainTimer !== undefined) {
              clearTimeout(drainTimer);
              drainTimer = undefined;
            }
            if (flushTimer !== undefined) {
              clearTimeout(flushTimer);
              flushTimer = undefined;
            }
            resolve(reason);
          };

          h2.on("session", (sess: ServerHttp2Session) => {
            activeSession = sess;
            sess.on("error", (err: Error) => endWith(err.message));
            sess.on("close", () => endWith("session closed"));

            pingTimer = setInterval(() => {
              if (sess.closed || sess.destroyed) return;
              const timeout = setTimeout(() => {
                if (!sess.destroyed) sess.destroy(new Error("HTTP/2 PING timeout"));
              }, H2_PING_TIMEOUT_MS);
              timeout.unref?.();
              try {
                sess.ping((err) => {
                  clearTimeout(timeout);
                  if (err && !sess.destroyed) sess.destroy(err);
                });
              } catch {
                clearTimeout(timeout);
              }
            }, H2_PING_INTERVAL_MS);
            pingTimer.unref?.();
          });

          h2.on("sessionError", (err: Error) => endWith(err.message));
          wsStream.on("close", () => endWith("tunnel closed"));
          wsStream.on("error", (err: Error) => endWith(err.message));
        });

        const onStop = (): void => {
          draining = true;
          // Send HTTP/2 GOAWAY and allow in-flight streams to complete up to `drainTimeoutMs`.
          if (activeSession !== undefined && !activeSession.closed && !activeSession.destroyed) {
            if (openStreams === 0) {
              finishDrain();
            } else {
              activeSession.close(() => endWsBounded());
              if (drainTimer === undefined) {
                drainTimer = setTimeout(() => {
                  if (activeSession !== undefined && !activeSession.destroyed) activeSession.destroy();
                  if (!wsStream.destroyed) wsStream.destroy();
                }, drainTimeoutMs);
                drainTimer.unref?.();
              }
            }
          } else {
            endWsBounded();
            armFlushGrace(150);
          }
        };

        if (stop.signal.aborted) {
          onStop();
        } else {
          stop.signal.addEventListener("abort", onStop, { once: true });
        }

        // Start reading WebSocket frames only now that `close`/`error` listeners are attached.
        wsStream.start();
        if (!wsStream.destroyed) {
          // Feed the WebSocket-backed byte stream directly into Node's HTTP/2 server.
          h2.emit("connection", wsStream);
        }

        const reason = await sessionEnded;
        stop.signal.removeEventListener("abort", onStop);
        if (activeSession !== undefined && !activeSession.destroyed) activeSession.destroy();
        if (!wsStream.destroyed) wsStream.destroy();
        h2.close();

        // Fatal application close codes (RFC 0009 §7): stop reconnecting immediately.
        const closeCode = wsStream.closeCode;
        if (closeCode === 4401 || closeCode === 4403 || closeCode === 4410) {
          const closeReason = wsStream.closeReason ?? reason;
          const err = new PullWorkerError(
            "REJECTED",
            `server closed pull worker with code ${closeCode}: ${closeReason}`,
            closeCode,
            closeReason,
          );
          opts.onDisconnect?.({ reason: err.message });
          failReady(err);
          throw err;
        }

        if (stop.signal.aborted) {
          opts.onDisconnect?.({ reason });
          return;
        }

        attempt = Date.now() - connectedAt >= HEALTHY_SESSION_MIN_MS ? 1 : attempt + 1;
        const retryMs = reconnectDelayMs(attempt, minBackoffMs, maxBackoffMs);
        opts.onDisconnect?.({ reason, retryMs });
        await sleepAbortable(retryMs, stop.signal);
      }
      markReady();
    } finally {
      opts.signal?.removeEventListener("abort", onExternalAbort);
    }
  })();
  // Avoid unhandledRejection if caller only awaits `ready` or `close()`.
  done.catch(() => {});

  return {
    ready,
    done,
    async close(): Promise<void> {
      stop.abort();
      await done.catch(() => {});
    },
  };
}
