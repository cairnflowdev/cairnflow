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

/** Concise pacing summary: rate, batch size, and optional max-in-flight cap. */
export function describePacing(
  q: Pick<IngestionQueue, "ratePerSec" | "rateUnit" | "batchSize" | "maxInFlight">,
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
  if (q.maxInFlight > 0) {
    parts.push(`max ${q.maxInFlight} in-flight`);
  }
  return parts.join(" · ");
}

/** Stable React row key distinguishing unscoped and scoped queues of the same name. */
export function queueRowKey(q: Pick<IngestionQueue, "id" | "name" | "scope">): string {
  return q.id || (q.scope ? `${q.scope}/${q.name}` : q.name);
}
