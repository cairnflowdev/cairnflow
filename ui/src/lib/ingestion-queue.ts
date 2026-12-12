// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
// Formatting helpers for durable ingestion queues (distinct from `queue.ts`, which
// covers virtual-object / flow-control `vqueue` tables).
import type { components } from "@/data/api.gen";

export type IngestionQueue = components["schemas"]["Queue"];

/** Human-readable byte count for `backlogBytes` / `maxBacklogBytes`. */
export function formatQueueBytes(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes <= 0) return "0 B";
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let value = bytes;
  let i = 0;
  while (value >= 1024 && i < units.length - 1) {
    value /= 1024;
    i++;
  }
  const fixed = value >= 100 || i === 0 ? value.toFixed(0) : value.toFixed(1);
  return `${fixed} ${units[i]}`;
}

/** Concise pacing summary: rate, batch size, debounce, singleton, and optional max-in-flight cap. */
export function describePacing(
  q: Pick<IngestionQueue, "ratePerSec" | "rateUnit" | "batchSize" | "maxInFlight"> &
    Partial<Pick<IngestionQueue, "debounceMs" | "singletonMode">>,
): string {
  const parts: string[] = [];
  if (q.ratePerSec > 0) {
    const unit = q.rateUnit === "messages" ? "msg/s" : "inv/s";
    parts.push(`${q.ratePerSec} ${unit}`);
  } else {
    parts.push("unlimited");
  }
  if (q.batchSize > 1) {
    parts.push(`batch ${q.batchSize}`);
  }
  if (q.debounceMs && q.debounceMs > 0) {
    parts.push(
      q.debounceMs % 1000 === 0 ? `debounce ${q.debounceMs / 1000}s` : `debounce ${q.debounceMs}ms`,
    );
  }
  if (q.singletonMode) {
    parts.push(`singleton ${q.singletonMode}`);
  }
  if (q.maxInFlight > 0) {
    parts.push(`max ${q.maxInFlight} in-flight`);
  }
  return parts.join(" · ");
}

/** Stable React row key distinguishing unscoped and scoped queues of the same name. */
export function queueRowKey(q: Pick<IngestionQueue, "id" | "name" | "scope">): string {
  return q.id || (q.scope ? `${q.scope}/${q.name}` : q.name);
}

/** Built-in pacing presets for the Queue create/edit form. */
export const QUEUE_PRESETS = {
  llm: {
    ratePerSec: "10",
    burst: "20",
    rateUnit: "invocations" as const,
    batchSize: "1",
    batchWindowMs: "0",
    debounceMs: "0",
    debounceMaxWaitMs: "0",
  },
  batch: {
    ratePerSec: "20",
    burst: "40",
    rateUnit: "invocations" as const,
    batchSize: "100",
    batchWindowMs: "2000",
    debounceMs: "0",
    debounceMaxWaitMs: "0",
  },
  webhook: {
    ratePerSec: "50",
    burst: "100",
    rateUnit: "invocations" as const,
    batchSize: "1",
    batchWindowMs: "0",
    debounceMs: "0",
    debounceMaxWaitMs: "0",
  },
  debounce: {
    ratePerSec: "0",
    burst: "0",
    rateUnit: "invocations" as const,
    batchSize: "1",
    batchWindowMs: "0",
    debounceMs: "2000",
    debounceMaxWaitMs: "10000",
  },
} as const;

/** Parses `Name: Value` or `Name=Value` lines into a header record; throws on malformed lines. */
export function parseHeaderLines(raw: string): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [i, line] of raw.split(/\r?\n/).entries()) {
    const t = line.trim();
    if (!t) continue;
    const colon = t.indexOf(":");
    const eq = t.indexOf("=");
    const sep = colon >= 0 && (eq < 0 || colon < eq) ? colon : eq;
    if (sep <= 0) throw new Error(`Line ${i + 1}: expected "Header-Name: value"`);
    const k = t.slice(0, sep).trim();
    const v = t.slice(sep + 1).trim();
    if (!k) throw new Error(`Line ${i + 1}: empty header name`);
    out[k] = v;
  }
  return out;
}

/** Generates a live TypeScript SDK snippet for enqueueing into a queue. */
export function buildEnqueueSdkSnippet(opts: {
  name: string;
  scope?: string;
  messages: unknown[];
  idempotencyKey?: string;
}): string {
  const handle = opts.scope
    ? `c.queue(${JSON.stringify(opts.name)}, { scope: ${JSON.stringify(opts.scope)} })`
    : `c.queue(${JSON.stringify(opts.name)})`;
  const payload = JSON.stringify(opts.messages, null, 2);
  const extra = opts.idempotencyKey
    ? `, { idempotencyKey: ${JSON.stringify(opts.idempotencyKey)} }`
    : "";
  return [
    `import { connect } from "@cairnflow/sdk/client";`,
    ``,
    `const c = connect({ url: process.env.CAIRN_URL!, apiKey: process.env.CAIRN_KEY! });`,
    `const ack = await ${handle}.enqueue(${payload}${extra});`,
  ].join("\n");
}

/** Generates a live cURL command for enqueueing into a queue. */
export function buildEnqueueCurlSnippet(opts: {
  name: string;
  scope?: string;
  messages: unknown[];
  idempotencyKey?: string;
}): string {
  const path = opts.scope
    ? `/scope/${encodeURIComponent(opts.scope)}/queues/${encodeURIComponent(opts.name)}/messages`
    : `/queues/${encodeURIComponent(opts.name)}/messages`;
  const body = JSON.stringify({ messages: opts.messages });
  const lines = [
    `curl -X POST "$CAIRN_URL${path}" \\`,
    `  -H "Authorization: Bearer $CAIRN_KEY" \\`,
    `  -H "Content-Type: application/json" \\`,
  ];
  if (opts.idempotencyKey) {
    const safeIdemp = opts.idempotencyKey.replace(/[\\"$`]/g, "\\$&");
    lines.push(`  -H "Idempotency-Key: ${safeIdemp}" \\`);
  }
  lines.push(`  -d '${body.replace(/'/g, "'\\''")}'`);
  return lines.join("\n");
}
