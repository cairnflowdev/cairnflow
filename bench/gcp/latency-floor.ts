// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
/**
 * Raw Google Cloud Storage XML API latency floor from the benchmark VM.
 *
 * Mirrors the Fly.io + Tigris latency-floor measurement in `docs/benchmarks.md`:
 * 50 sequential iterations over an HTTP keep-alive connection for 4 KiB and 64 KiB
 * PUT and GET, printing p50 / p95 / p99 in milliseconds.
 *
 * Authentication:
 *   1. `GCS_ACCESS_TOKEN` if set;
 *   2. GCE instance metadata server (automatic on GCE VMs);
 *   3. `gcloud auth print-access-token` fallback.
 *
 * Usage:
 *   node bench/gcp/latency-floor.ts gs://<bucket>/<prefix>
 *   GCS_FLOOR_ITERS=100 node bench/gcp/latency-floor.ts gs://<bucket>/floor
 */

import { execFileSync } from "node:child_process";
import { randomBytes } from "node:crypto";

const uri = process.argv[2] ?? process.env.GCS_FLOOR_URI;
if (!uri || !uri.startsWith("gs://")) {
  console.error("usage: node bench/gcp/latency-floor.ts gs://<bucket>[/<prefix>]");
  process.exit(2);
}

const rest = uri.slice("gs://".length);
const slash = rest.indexOf("/");
const bucket = slash === -1 ? rest : rest.slice(0, slash);
const prefix = (slash === -1 ? "" : rest.slice(slash + 1)).replace(/^\/+|\/+$/g, "");
const iters = Number(process.env.GCS_FLOOR_ITERS ?? "50");
const baseUrl = (process.env.GOOGLE_BASE_URL ?? "https://storage.googleapis.com").replace(/\/+$/, "");

async function getAccessToken(): Promise<string> {
  if (process.env.GCS_ACCESS_TOKEN) return process.env.GCS_ACCESS_TOKEN.trim();
  try {
    const r = await fetch(
      "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token",
      { headers: { "Metadata-Flavor": "Google" }, signal: AbortSignal.timeout(1500) },
    );
    if (r.ok) {
      const body = (await r.json()) as { access_token?: string };
      if (body.access_token) return body.access_token;
    }
  } catch {
    // Not on GCE or metadata unavailable; fall through to gcloud CLI.
  }
  return execFileSync("gcloud", ["auth", "print-access-token"], { encoding: "utf8" }).trim();
}

function quantile(sorted: readonly number[], q: number): number {
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil(sorted.length * q) - 1));
  return sorted[idx]!;
}

function summarize(samples: number[]) {
  const s = [...samples].sort((a, b) => a - b);
  return {
    n: s.length,
    p50Ms: Number(quantile(s, 0.5).toFixed(1)),
    p95Ms: Number(quantile(s, 0.95).toFixed(1)),
    p99Ms: Number(quantile(s, 0.99).toFixed(1)),
    minMs: Number(s[0]!.toFixed(1)),
    maxMs: Number(s[s.length - 1]!.toFixed(1)),
  };
}

async function measureSize(token: string, kib: number, runPrefix: string) {
  const payload = randomBytes(kib * 1024);
  const urlFor = (name: string) => {
    const key = `${runPrefix}/${name}`;
    return `${baseUrl}/${encodeURIComponent(bucket)}/${key.split("/").map(encodeURIComponent).join("/")}`;
  };
  const headers = {
    Authorization: `Bearer ${token}`,
    "Content-Type": "application/octet-stream",
  };
  const created: string[] = [];

  // Warm up TLS + HTTP keep-alive connection.
  const warmUrl = urlFor(`warm-${kib}k.bin`);
  const warmPut = await fetch(warmUrl, { method: "PUT", headers, body: payload });
  if (!warmPut.ok) throw new Error(`warmup PUT ${warmUrl}: ${warmPut.status} ${await warmPut.text()}`);
  await warmPut.arrayBuffer();
  created.push(warmUrl);
  const warmGet = await fetch(warmUrl, { method: "GET", headers: { Authorization: `Bearer ${token}` } });
  if (!warmGet.ok) throw new Error(`warmup GET ${warmUrl}: ${warmGet.status} ${await warmGet.text()}`);
  await warmGet.arrayBuffer();

  const puts: number[] = [];
  const gets: number[] = [];

  // Use a distinct object name per iteration: GCS enforces a 1 mutation/sec limit per
  // individual object name, whereas Cairnflow WAL stripes and SSTs are immutable keys.
  for (let i = 0; i < iters; i++) {
    const url = urlFor(`probe-${kib}k-${String(i).padStart(4, "0")}.bin`);
    const t0 = performance.now();
    const pr = await fetch(url, { method: "PUT", headers, body: payload });
    if (!pr.ok) throw new Error(`PUT #${i}: ${pr.status} ${await pr.text()}`);
    await pr.arrayBuffer();
    puts.push(performance.now() - t0);
    created.push(url);

    const t1 = performance.now();
    const gr = await fetch(url, { method: "GET", headers: { Authorization: `Bearer ${token}` } });
    if (!gr.ok) throw new Error(`GET #${i}: ${gr.status} ${await gr.text()}`);
    const buf = await gr.arrayBuffer();
    if (buf.byteLength !== payload.byteLength) {
      throw new Error(`GET #${i} size mismatch: ${buf.byteLength} != ${payload.byteLength}`);
    }
    gets.push(performance.now() - t1);
  }

  // Clean up probe objects in parallel batches.
  for (let i = 0; i < created.length; i += 16) {
    await Promise.all(
      created
        .slice(i, i + 16)
        .map((u) => fetch(u, { method: "DELETE", headers: { Authorization: `Bearer ${token}` } }).catch(() => {})),
    );
  }

  return { kib, put: summarize(puts), get: summarize(gets) };
}

const token = await getAccessToken();
const runId = `floor-${Date.now()}-${process.pid}`;
const runPrefix = prefix ? `${prefix}/${runId}` : runId;

console.log(`GCS latency floor: ${baseUrl}/${bucket}/${runPrefix} (${iters} iterations, HTTP keep-alive)`);
const results = [];
for (const kib of [4, 64]) {
  const r = await measureSize(token, kib, runPrefix);
  results.push(r);
  console.log(
    `  ${String(kib).padStart(2)} KiB  PUT p50 ${r.put.p50Ms} ms (p95 ${r.put.p95Ms}, p99 ${r.put.p99Ms})  |  ` +
      `GET p50 ${r.get.p50Ms} ms (p95 ${r.get.p95Ms}, p99 ${r.get.p99Ms})`,
  );
}
console.log(`JSON: ${JSON.stringify({ uri, baseUrl, iters, results })}`);
