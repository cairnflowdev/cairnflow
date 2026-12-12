// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

/**
 * Browser-safe Vercel AI SDK v7 `ChatTransport` for Cairnflow — zero `node:*`
 * imports, exported from `@cairnflow/sdk/client` (and re-exported from the root
 * `@cairnflow/sdk` barrel for compatibility).
 *
 * - `sendMessages` sends to the virtual object's `send` handler via `/send`, then
 *   reads that invocation's `ui` stream with {@link readStream}.
 * - `reconnectToStream` reads again by the remembered invocation id, or asks the
 *   object's `active` handler after a page reload.
 * - `cancel(chatId)` sends cooperative cancellation (`POST /invocations/{id}/cancel?mode=signal`).
 *   By default (`cancelOnAbort: false`), aborting `abortSignal` (which React's
 *   `useChat` does on unmount, route navigation, and StrictMode double-mount) only
 *   detaches the browser SSE stream and leaves the durable run executing on the server.
 * - `messages(chatId)` reads the saved UI history; `approve(chatId, approvalId, answer)`
 *   resolves a pending tool approval promise.
 */

import { readStream, StreamError } from "./client.ts";
import { isRelativeUrl, normalizeUrl, Transport } from "./transport.ts";

/** A part of the model stream or a UI chunk — only `type` is needed. */
export type StreamPart = { readonly type: string } & Record<string, unknown>;

/** The approver's answer — the body of `POST /promises/{svc}/{key}/{approvalId}/resolve`. */
export interface Approval {
  readonly approved: boolean;
  readonly reason?: string;
}

/** The `/send` body {@link cairnChatTransport} sends to the `send` handler. */
export interface ChatRequest {
  readonly chatId: string;
  readonly trigger?: "submit-message" | "regenerate-message";
  /** Id of the message to regenerate (`regenerate-message`). */
  readonly messageId?: string;
  /** The user's new message (by default the transport only sends the last message). */
  readonly message?: { readonly id: string };
  /**
   * Id of the message right before {@link message} on the client side (`null`: none) —
   * `chatObject` refuses messages from a page holding an old history.
   * Absent (old transport) ⇒ not checked.
   */
  readonly after?: string | null;
  /** The whole history, when the transport turns on `sendHistory`. */
  readonly messages?: readonly { readonly id: string }[];
  readonly body?: unknown;
}

/**
 * Stable machine code of the stale-history error: the `errorText` of the `error` chunk
 * `send` emits to the UI always starts with `"STALE_HISTORY:"`. The UI compares with
 * `errorText.startsWith(STALE_HISTORY_CODE)` instead of comparing wording (wording may change).
 */
export const STALE_HISTORY_CODE = "STALE_HISTORY";

/**
 * The full `errorText` `send` emits to the UI when the page holds an old history:
 * `"STALE_HISTORY: chat history is out of date; reload the chat and send again"`.
 * Starts with {@link STALE_HISTORY_CODE} and a `:`.
 */
export const STALE_HISTORY = "STALE_HISTORY: chat history is out of date; reload the chat and send again";

export interface CairnChatTransportOptions {
  /**
   * Where cairnflow is reached — a same-origin proxy path such as `/api/cairn` in a
   * browser, or a node URL (`http://host:port`) when running server-side.
   */
  readonly baseUrl: string;
  /** Virtual object receiving messages, keyed by `chatId` — usually a `chatObject`. */
  readonly service: string;
  /** Handler receiving messages (default `send`). */
  readonly handler?: string;
  /** Scope (tenant) of the object, if any: `/scope/{scope}/…`. */
  readonly scope?: string;
  /** Extra headers — e.g. `authorization: Bearer <invoke key>`. */
  readonly headers?: Record<string, string>;
  /** Ephemeral stream to read (default `ui`). */
  readonly stream?: string;
  /**
   * Send the whole history (`messages`) instead of only the last message (`message`).
   * Default off: `chatObject` builds the history from state (that read already
   * recorded one copy in the journal), and the `/send` body is entry 0 — sending the
   * whole history adds a second copy every turn. When on, the object uses the client's
   * history instead of state.
   */
  readonly sendHistory?: boolean;
  /**
   * Follow `leader` redirects from `503` responses and SSE `moved` events.
   * Defaults to `false` when `baseUrl` is a relative proxy path (`/…`) and `true` otherwise.
   * Set to `false` behind a BFF proxy even when passing an absolute same-origin URL
   * (e.g. `http://localhost:3000/api/chat-proxy`) so browsers never try to connect
   * directly to internal cluster hostnames.
   */
  readonly followLeader?: boolean;
  /**
   * Whether aborting `abortSignal` (for example from `useChat`'s unmount cleanup) sends
   * `POST /invocations/{id}/cancel?mode=signal` to cancel the server invocation.
   *
   * Defaults to `false`: aborting only closes the browser SSE stream so durable runs keep
   * executing in the background when the user navigates away. Call `transport.cancel(chatId)`
   * from an explicit Stop button to cancel the server run.
   */
  readonly cancelOnAbort?: boolean;
  /** Replacement `fetch` (tests, custom runtimes). */
  readonly fetch?: typeof fetch;
}

/**
 * The chunks the transport returns to `AbstractChat`. The element type is `any` rather
 * than {@link StreamPart}: `ai`'s `ChatTransport` requires
 * `ReadableStream<UIMessageChunk>`, a union a loose structural type cannot be assigned
 * to, and this SDK does not import `ai`'s types.
 */
type UIChunkStream = ReadableStream<any>;

/** `start`/`finish` emitted by the transport — records of the same type on the stream are dropped. */
const OWN_CHUNKS = new Set(["start", "finish"]);

/** The AI SDK v7 `ChatTransport` — see the top of the file. */
export function cairnChatTransport(o: CairnChatTransportOptions) {
  const base = normalizeUrl(o.baseUrl);
  const followLeader = o.followLeader ?? !isRelativeUrl(base);
  const cancelOnAbort = o.cancelOnAbort === true;
  const scopePath = o.scope === undefined ? "" : `/scope/${encodeURIComponent(o.scope)}`;
  const svc = encodeURIComponent(o.service);
  const name = o.stream ?? "ui";
  const headers = o.headers ?? {};
  /** `chatId` → the latest invocation id in this page and whether its stream already ended. */
  const ids = new Map<string, { readonly id: string; done: boolean }>();

  const chunks = (chatId: string, id: string, outer?: AbortSignal): UIChunkStream => {
    // A consumer cancel (`reader.cancel()`) also closes the SSE at once —
    // otherwise the connection and the node's `TenantSlot` live until the next record.
    const stop = new AbortController();
    const signal = outer === undefined ? stop.signal : AbortSignal.any([outer, stop.signal]);
    return new ReadableStream<StreamPart>({
      cancel() {
        stop.abort();
      },
      async start(c) {
        c.enqueue({ type: "start", messageId: id, messageMetadata: { cairnInvocationId: id } });
        // The step in progress when the stream was `reset` (leader change, ephemeral stream
        // lost) or when its attempt was `superseded` (the SDK died mid-generation): the
        // next run regenerates the whole step. `stepAt` identifies the `start-step`.
        let inStep = false;
        let stepAt: { step?: number | undefined; attempt?: number | undefined } = {};
        let dropStart = false;
        const reset = (c: ReadableStreamDefaultController<StreamPart>) => {
          c.enqueue({ type: "reset-step" });
          inStep = false;
          dropStart = true;
        };
        try {
          for await (const e of readStream(base, id, name, {
            headers,
            followLeader,
            ...(o.fetch === undefined ? {} : { fetch: o.fetch }),
            ...(signal === undefined ? {} : { signal }),
          })) {
            if (e.kind === "record") {
              const p = e.data as StreamPart | undefined;
              if (p === undefined || p === null || typeof p.type !== "string" || OWN_CHUNKS.has(p.type)) {
                continue;
              }
              const restart = dropStart;
              dropStart = false;
              if (p.type === "start-step") {
                inStep = true;
                stepAt = { step: e.step, attempt: e.attempt };
                if (restart) continue; // the previous run's `step-start` is still in the UI.
              } else if (p.type === "finish-step") {
                inStep = false;
              }
              c.enqueue(p);
            } else if (e.kind === "reset" && inStep) {
              reset(c);
            } else if (e.kind === "superseded" && inStep && e.step === stepAt.step && e.attempt === stepAt.attempt) {
              reset(c);
            }
          }
          const entry = ids.get(chatId);
          if (entry !== undefined && entry.id === id) entry.done = true;
          c.enqueue({ type: "finish" });
          c.close();
        } catch (err) {
          // The ephemeral stream was lost with the process (the runtime died) and the new
          // process emits nothing more — the turn already finished, only replay is left: the
          // UI has everything that turn emitted before dying; the full history is in `messages`.
          if (err instanceof StreamError && err.status === 410) {
            const entry = ids.get(chatId);
            if (entry !== undefined && entry.id === id) entry.done = true;
            c.enqueue({ type: "finish" });
            c.close();
            return;
          }
          if (stop.signal.aborted) return; // the consumer cancelled
          c.error(err);
        }
      },
    });
  };

  /**
   * POST under the cluster's error contract (`docs/admin-api.md`, the error contract
   * section): `503` + `leader` ⇒ retry exactly once at that leader (unless `followLeader`
   * is `false`); `503` without `leader` (electing, the range is changing) ⇒ back off, then
   * ask the original node again. A call creating an invocation must carry an
   * `Idempotency-Key` so a resend points at that same invocation.
   */
  const transport = new Transport({
    url: base,
    followLeader,
    maxAttempts: 7,
    retryNetwork: false,
    ...(o.fetch === undefined ? {} : { fetch: o.fetch }),
  });
  const post = async (path: string, init: RequestInit): Promise<Response> =>
    (await transport.request(path, { method: "POST", ...init })).res;

  /** Calls a SHARED handler of the object, returns the JSON-decoded output. */
  const ask = async (handler: string, chatId: string, signal?: AbortSignal): Promise<unknown> => {
    const res = await post(
      `${scopePath}/invoke/${svc}/${encodeURIComponent(handler)}?key=${encodeURIComponent(chatId)}`,
      {
        headers: { "content-type": "application/json", ...headers },
        body: "null",
        ...(signal === undefined ? {} : { signal }),
      },
    );
    if (!res.ok && res.status !== 429) {
      throw new Error(`cairnflow ${o.service}.${handler}: HTTP ${res.status}: ${await res.text()}`);
    }
    let body = (await res.json()) as { status?: string; id?: string; output?: string };
    // `202 waiting` / `429 throttled` with an id: the turn did not finish within the
    // `/invoke` wait cap (cold endpoint) — wait for it via attach, do not treat it as
    // "nothing" (an empty `messages()` ⇒ the next message hits `STALE_HISTORY`).
    for (let tries = 0; body.status !== "completed" && typeof body.id === "string"; tries++) {
      if (tries >= 10) throw new Error(`cairnflow ${o.service}.${handler}: invocation ${body.id} did not finish`);
      const a = await post(`/invocations/${encodeURIComponent(body.id)}/attach?wait_ms=25000`, {
        headers,
        ...(signal === undefined ? {} : { signal }),
      });
      if (!a.ok && a.status !== 429 && a.status !== 202) {
        throw new Error(`cairnflow ${o.service}.${handler}: HTTP ${a.status}: ${await a.text()}`);
      }
      body = { id: body.id, ...((await a.json()) as typeof body) };
    }
    if (body.status !== undefined && body.status !== "completed") {
      throw new Error(`cairnflow ${o.service}.${handler}: invocation ${body.status}`);
    }
    return body.output === undefined ? null : JSON.parse(body.output);
  };

  const attachAbortCancel = (id: string, signal: AbortSignal | undefined): void => {
    if (!cancelOnAbort || signal === undefined) return;
    const fire = () => {
      void post(`/invocations/${encodeURIComponent(id)}/cancel?mode=signal`, { headers }).catch(() => {});
    };
    if (signal.aborted) {
      fire();
      return;
    }
    signal.addEventListener("abort", fire, { once: true });
  };

  return {
    /** Always reads again from the start of the stream: the first `start` chunk resets the message on screen. */
    resumeStreamIsReplay: true as const,
    async sendMessages(m: {
      chatId: string;
      messages: unknown[];
      abortSignal: AbortSignal | undefined;
      trigger: "submit-message" | "regenerate-message";
      messageId: string | undefined;
      body?: object | undefined;
    }): Promise<UIChunkStream> {
      const path = `${scopePath}/invoke/${svc}/${encodeURIComponent(o.handler ?? "send")}/send?key=${encodeURIComponent(m.chatId)}`;
      const last = m.messages.at(-1);
      const trigger = m.trigger ?? "submit-message";
      const req: Record<string, unknown> = { chatId: m.chatId, trigger };
      if (m.messageId !== undefined) req["messageId"] = m.messageId;
      if (m.body !== undefined) req["body"] = m.body;
      if (o.sendHistory === true) req["messages"] = m.messages;
      else if (trigger === "submit-message" && last !== undefined) {
        req["message"] = last;
        // So the object refuses messages from a page holding an old history.
        req["after"] = (m.messages.at(-2) as { id?: string } | undefined)?.id ?? null;
      }
      const res = await post(path, {
        // A resend (following the leader) points at the same invocation, no second turn.
        headers: { "content-type": "application/json", "idempotency-key": globalThis.crypto.randomUUID(), ...headers },
        body: JSON.stringify(req),
        ...(m.abortSignal === undefined ? {} : { signal: m.abortSignal }),
      });
      if (!res.ok) throw new Error(`cairnflow /send: HTTP ${res.status}: ${await res.text()}`);
      const id =
        res.headers.get("x-cairn-invocation-id") ?? ((await res.json()) as { id?: string }).id;
      if (typeof id !== "string") throw new Error("cairnflow /send did not return an invocation id");
      ids.set(m.chatId, { id, done: false });
      attachAbortCancel(id, m.abortSignal);
      return chunks(m.chatId, id, m.abortSignal);
    },
    async reconnectToStream(m: {
      chatId: string;
      abortSignal?: AbortSignal | undefined;
    }): Promise<UIChunkStream | null> {
      let id = ids.get(m.chatId)?.id;
      if (id === undefined) {
        // Page reload: ask the object whether a turn is running.
        const active = await ask("active", m.chatId, m.abortSignal);
        if (typeof active !== "string") return null;
        id = active;
        ids.set(m.chatId, { id, done: false });
      }
      attachAbortCancel(id, m.abortSignal);
      return chunks(m.chatId, id, m.abortSignal);
    },
    /** The saved history (`UIMessage[]`) — the initial `messages` of `useChat` after a page reload. */
    async messages(chatId: string): Promise<unknown[]> {
      const v = await ask("messages", chatId);
      return Array.isArray(v) ? v : [];
    },
    /**
     * Explicitly cancels the active server invocation of `chatId` (cooperative `signal`
     * mode by default, so the running model step stops and preserves partial text).
     * Returns `true` when an active invocation was cancelled, `false` when none was running.
     */
    async cancel(chatId: string, opts: { readonly mode?: "signal" | "hard" } = {}): Promise<boolean> {
      const query = (opts.mode ?? "signal") === "signal" ? "?mode=signal" : "";
      const entry = ids.get(chatId);
      const cached = entry !== undefined && !entry.done ? entry.id : undefined;
      if (cached !== undefined) {
        const res = await post(`/invocations/${encodeURIComponent(cached)}/cancel${query}`, { headers });
        if (res.ok) {
          const body = (await res.json().catch(() => ({}))) as { cancelled?: boolean };
          if (body.cancelled !== false) return true;
          if (ids.get(chatId)?.id === cached) ids.get(chatId)!.done = true;
        } else if (res.status === 404) {
          if (ids.get(chatId)?.id === cached) ids.delete(chatId);
        } else {
          throw new Error(`cairnflow cancel ${cached}: HTTP ${res.status}: ${await res.text()}`);
        }
      }
      const active = await ask("active", chatId);
      if (typeof active !== "string" || active === cached) return false;
      ids.set(chatId, { id: active, done: false });
      const res = await post(`/invocations/${encodeURIComponent(active)}/cancel${query}`, { headers });
      if (!res.ok) throw new Error(`cairnflow cancel ${active}: HTTP ${res.status}: ${await res.text()}`);
      const body = (await res.json().catch(() => ({}))) as { cancelled?: boolean };
      if (body.cancelled === false && ids.get(chatId)?.id === active) ids.get(chatId)!.done = true;
      return body.cancelled !== false;
    },
    /** Answers a `tool-approval-request`: resolves the object's `approvalId` promise. */
    async approve(chatId: string, approvalId: string, answer: Approval): Promise<void> {
      const path = `${scopePath}/promises/${svc}/${encodeURIComponent(chatId)}/${encodeURIComponent(approvalId)}/resolve`;
      const res = await post(path, {
        headers: { "content-type": "application/json", ...headers },
        body: JSON.stringify(answer),
      });
      if (!res.ok) throw new Error(`cairnflow approve ${approvalId}: HTTP ${res.status}: ${await res.text()}`);
      // `completed: false` ⇒ the promise already had a result: our own resend is
      // fine, a different decision (another tab) is reported.
      if (((await res.json().catch(() => ({}))) as { completed?: boolean }).completed !== false) return;
      const view = await (await transport.request(path.replace(/\/resolve$/, ""), { headers })).res.json().catch(() => ({}));
      const stored = (view as { value?: string }).value;
      let prior: Approval | undefined;
      try {
        prior = stored === undefined ? undefined : (JSON.parse(stored) as Approval);
      } catch {
        prior = undefined;
      }
      if (prior?.approved !== answer.approved || (prior?.reason ?? undefined) !== (answer.reason ?? undefined)) {
        throw new Error(`cairnflow approve ${approvalId}: already answered with a different decision`);
      }
    },
  };
}
