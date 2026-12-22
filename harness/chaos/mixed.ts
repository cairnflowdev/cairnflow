// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1

/**
 * **Mixed-binary cluster:** the previous binary (N−1) and this
 * binary (N) run in one cluster during a rolling upgrade, through split/merge.
 *
 * Not a test file: it runs through `scripts/mixed-binary.sh` (which builds the old binary with
 * `git worktree` + `cargo build`), on SeaweedFS (`localhost:18333`), in the
 * nightly run — the most expensive test, not part of `check.sh`.
 *
 * ```sh
 * MIXED_OLD_BINARY=target/mixed-old/debug/cairnflow MIXED_NEW_BINARY=target/debug/cairnflow \
 *   MIXED_STORE_URI=s3://walbench/mixed-$RANDOM node harness/chaos/mixed.ts
 * ```
 *
 * Scenario (every phase under continuous load, `MIXED_RATE`/s cross-partition calls):
 *
 * 1. **Two old nodes.** Set a rule with the old binary (rule book `/1`), register a
 *    deployment, one split + one merge.
 * 2. **Add a new node.** It is the first new node, so it runs the cluster-level migration:
 *    `cluster-version` rises to its `knows`, the rule book to `/2`. Must see:
 *    - `GET /admin/cluster-version` (new node): `version` = the last data step of the
 *      registry (trailing gate steps, `tier: "gate"`, do not run at startup), not locked,
 *      three sessions with `knows` {old, old, new};
 *    - the old node **stops loudly**, it does not overwrite: `POST /rules` on the old node
 *      returns an error saying the header is newer and to upgrade the binary; the rule book
 *      stays at `/2`, the rule is still there;
 *    - an old-binary process **freshly started** on that bucket refuses to start
 *      (non-zero exit, a `NewerFormat` error) instead of running;
 *    - one split + one merge in the mixed cluster.
 * 3. **Gradual upgrade:** `SIGTERM` each old node, start the new binary in its place, wait until
 *    every range has a leader. Then one more split + merge, and every session declares the same
 *    `knows`.
 * 3b. **Enable the quiet-renewal gate** (when
 *    `MIXED_CTL_BINARY` is set): `cairn-ctl cluster enable-quiet-lease --apply` on the
 *    all-new-binary cluster, after which a freshly started old-binary process must refuse
 *    (`min_binary`) — if the old binary does not know that gate step.
 * 3c. **Enable new gates** (when `MIXED_CTL_BINARY` is set): in phase 2 (old nodes still
 *    present) enabling a gate newer than `oldKnows` must **refuse** and write nothing; here
 *    (all new binaries) every gate step in `(oldKnows, knows]` turns on (highest prerequisite-free
 *    gate first so `min_binary` rises once and pays `BOOT_WAIT` once, then remaining gates in
 *    ascending order), and a freshly started old binary must refuse.
 *    Then one split + merge (the reopened range picks up the newly enabled gates) under load with
 *    unkeyed `ctx.call`s. The load carries a `placement: "spread"` call through every phase: its
 *    callee counts **distinct** invocations per `seq` — two ids for one call is a duplicated
 *    callee (old and new binaries processing the same journal under two rules), which is what
 *    `calls/placement` prevents.
 *
 * An old binary that only lacks **gate steps** (no missing data step — for example
 * `scripts/mixed-binary.base` right before `calls/prefix`) makes phase 2 skip the two
 * data-step checks (old node stops loudly before the new rule book, freshly started old binary
 * is refused): there is nothing new for it to stop on.
 * 3d. **Call lineage:** `MixedHop` calls carry tags through every phase. The old binary
 *    (before call lineage existed) reads outbox rows / `StartCall` messages with the lineage
 *    trailer written by the new binary — the 0-lost-0-wrong verdict covers it. At the end
 *    (all new binaries): `POST /query` sees the `MixedHop` callee with a `root_id`
 *    and the tag `mixed=hop`.
 * 4. **Verdict:** every acked invocation ends `completed` with the right content
 *    (**0 lost, 0 wrong**); the range table returns to its resting state; no split/merge
 *    response outside the contract.
 */

import { spawn, type ChildProcess } from "node:child_process";
import { createWriteStream, existsSync, mkdirSync } from "node:fs";
import { join } from "node:path";
import { type Context, serve, service, type ServiceContext } from "../../sdk/typescript/src/index.ts";
import { type RangeRow, rangesOf, tableProblem } from "../../sdk/typescript/test/ranges.ts";

const OLD = process.env.MIXED_OLD_BINARY ?? "";
const NEW = process.env.MIXED_NEW_BINARY ?? "";
/// The new binary's `cairn-ctl` — phase 3b is skipped when absent.
const CTL = process.env.MIXED_CTL_BINARY ?? "";
const STORE = process.env.MIXED_STORE_URI;
const PARTITIONS = process.env.MIXED_PARTITIONS ?? "4";
const RATE = Number(process.env.MIXED_RATE ?? "10");
const PHASE_S = Number(process.env.MIXED_PHASE_S ?? "20");
const LEASE_TTL_MS = process.env.MIXED_LEASE_TTL_MS ?? "1500";
/// Log of each node process: `<MIXED_LOG_DIR>/<name>.log`.
const LOG_DIR = process.env.MIXED_LOG_DIR ?? "target/mixed";
mkdirSync(LOG_DIR, { recursive: true });

if (STORE?.startsWith("s3://") && !process.env.AWS_ENDPOINT) {
  Object.assign(process.env, {
    AWS_ENDPOINT: "http://localhost:18333",
    AWS_ACCESS_KEY_ID: "dev-only-access-key",
    AWS_SECRET_ACCESS_KEY: "dev-only-not-a-secret",
    AWS_REGION: "us-east-1",
    AWS_ALLOW_HTTP: "true",
    AWS_VIRTUAL_HOSTED_STYLE_REQUEST: "false",
  });
}
for (const [what, v] of [["MIXED_STORE_URI", STORE], ["MIXED_OLD_BINARY", OLD], ["MIXED_NEW_BINARY", NEW]] as const) {
  if (!v || (what !== "MIXED_STORE_URI" && !existsSync(v))) {
    console.error(`missing ${what} (${v ?? ""}) — run through scripts/mixed-binary.sh`);
    process.exit(2);
  }
}

const ARGS = [
  "--main-store", STORE!,
  "--cluster",
  "--partitions", PARTITIONS,
  "--tick-interval-ms", "100",
  "--lease-ttl-ms", LEASE_TTL_MS,
  "--reader-poll-ms", "200",
  "--deploy-refresh-ms", "500",
  "--port", "0",
  "--no-auth",
];

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const now = () => new Date().toISOString();
const problems: string[] = [];
const fail = (p: string) => {
  console.error(`  ✗ ${p}`);
  problems.push(p);
};

// ───────────────────────────────────────────── service under load

const runCounts = new Map<string, number>();
const workIds = new Map<number, Set<string>>();
const mixedService = service("MixedService", {
  async work(ctx: ServiceContext, input: { tag: string; seq: number }) {
    const wids = workIds.get(input.seq) ?? new Set<string>();
    wids.add(ctx.invocationId);
    workIds.set(input.seq, wids);
    const stamped = await ctx.run("stamp", async () => {
      runCounts.set(input.tag, (runCounts.get(input.tag) ?? 0) + 1);
      return `stamp-${input.seq}`;
    });
    // Cross-partition call: the target is a virtual object keyed by `seq`.
    const echoed = await ctx.call<{ echo: number }>("MixedEcho", "ping", { seq: input.seq }, { key: `k-${input.seq}` });
    // An unkeyed call: after the batching gate (phase 3c) its outbox row is v6. Carries tags (field
    // 14): an old runtime ignores them; a new runtime writes the tags and the call-tree root into
    // the trailer of the outbox row / `StartCall` message — an old binary must read both (stopping
    // at the last field it knows).
    const hopped = await ctx.call<{ hop: number }>("MixedHop", "hop", { seq: input.seq }, { tags: { mixed: "hop" } });
    // A deliberately spread call: an old binary ignores the field, a new binary
    // only spreads when the caller carries the `calls/placement` mark — the two rules must never
    // meet on the same journal.
    const spread = await ctx.call<{ spread: number }>("MixedSpread", "spread", { seq: input.seq }, { placement: "spread" });
    return { seq: input.seq, stamped, echo: echoed.echo, hop: hopped.hop, spread: spread.spread };
  },
});
/** Invocation ids of the `spread` callee per `seq` — more than one is a duplicated callee. */
const spreadIds = new Map<number, Set<string>>();
const mixedSpread = service("MixedSpread", {
  async spread(ctx: ServiceContext, input: { seq: number }) {
    const ids = spreadIds.get(input.seq) ?? new Set<string>();
    ids.add(ctx.invocationId);
    spreadIds.set(input.seq, ids);
    return { spread: input.seq };
  },
});
const mixedHop = service("MixedHop", {
  async hop(_ctx: ServiceContext, input: { seq: number }) {
    return { hop: input.seq };
  },
});
const mixedEcho = service(
  "MixedEcho",
  {
    async ping(_ctx: Context, input: { seq: number }) {
      return { echo: input.seq };
    },
  },
  { type: "VIRTUAL_OBJECT", handlerTypes: { ping: "EXCLUSIVE" } },
);

// ───────────────────────────────────────────── node

type Kind = "old" | "new";
type Node = { proc: ChildProcess; url: string; alive: boolean; kind: Kind; name: string; log: string[] };
const nodes: Node[] = [];

function spawnProc(kind: Kind, name: string): { proc: ChildProcess; log: string[]; url: Promise<string> } {
  const proc = spawn(kind === "old" ? OLD : NEW, ARGS.concat(["--node-id", name]), { stdio: "pipe" });
  const file = createWriteStream(join(LOG_DIR, `${name}.log`));
  const log: string[] = [];
  const url = new Promise<string>((resolve, reject) => {
    let buf = "";
    const t = setTimeout(() => reject(new Error(`${name} did not report a port:\n${buf.slice(-2000)}`)), 30_000);
    const take = (c: Buffer) => {
      const s = c.toString();
      buf += s;
      file.write(s);
      log.push(s);
      if (log.length > 400) log.splice(0, log.length - 400);
      const m = /http:\/\/[\d.]+:(\d+)/.exec(buf);
      if (m) {
        clearTimeout(t);
        resolve(m[0]!);
      }
    };
    proc.stdout!.on("data", take);
    proc.stderr!.on("data", take);
    proc.on("exit", (code) => {
      clearTimeout(t);
      reject(new Error(`${name} exited (${code}):\n${buf.slice(-2000)}`));
    });
  });
  return { proc, log, url };
}

async function startNode(kind: Kind, name: string): Promise<Node> {
  const { proc, log, url } = spawnProc(kind, name);
  const node: Node = { proc, url: await url, alive: true, kind, name, log };
  proc.on("exit", (code, signal) => {
    if (node.alive && !stopping) {
      fail(`${name} (${kind}) exited on its own (${code ?? signal}):\n${log.join("").slice(-1500)}`);
    }
    node.alive = false;
  });
  console.log(`  [${now()}] ${name} (${kind}) up: ${node.url}`);
  return node;
}

async function stopGracefully(n: Node) {
  n.alive = false;
  const exited = new Promise((r) => n.proc.once("exit", r));
  n.proc.kill("SIGTERM");
  await Promise.race([exited, sleep(30_000)]);
  n.proc.kill("SIGKILL");
  console.log(`  [${now()}] ${n.name} (${n.kind}) shut down cleanly`);
}

let stopping = false;

/** A cluster-aware fetch — like `chaos.ts`: follows the `leader` of a 503. */
async function cfetch(path: string, init?: RequestInit, timeoutMs = 30_000, prefer?: Kind): Promise<Response> {
  const deadline = Date.now() + timeoutMs;
  const pick = () =>
    (prefer && nodes.find((n) => n.alive && n.kind === prefer)?.url) ?? nodes.find((n) => n.alive)?.url ?? nodes[0]!.url;
  let base = pick();
  for (;;) {
    try {
      const r = await fetch(base + path, init);
      if (r.status === 503) {
        const peek = (await r.clone().json().catch(() => undefined)) as { leader?: string } | undefined;
        if (Date.now() > deadline) return r;
        if (peek?.leader) base = peek.leader.replace(/\/$/, "");
        else {
          await sleep(200);
          base = pick();
        }
        continue;
      }
      if (r.status === 404 && path.startsWith("/invoke/") && Date.now() < deadline) {
        await sleep(200);
        continue;
      }
      return r;
    } catch (e) {
      if (Date.now() > deadline) throw e;
      base = pick();
      await sleep(200);
    }
  }
}

async function allLed(what: string, timeoutMs = 60_000) {
  const deadline = Date.now() + timeoutMs;
  let last = "";
  while (Date.now() < deadline) {
    const rows = await rangesOf((p, i) => cfetch(p, i)).catch(() => [] as RangeRow[]);
    const p = rows.length ? tableProblem(rows) : "could not read the table";
    if (p === null) return;
    last = p;
    await sleep(250);
  }
  fail(`${what}: the range table did not return to its resting state within ${timeoutMs / 1000}s — ${last}`);
}

/** One split, then merge the child pair back. Errors other than 409/503 are responses outside the contract. */
async function splitThenMerge(what: string) {
  for (let attempt = 0; attempt < 20; attempt++) {
    const rows = await rangesOf((p, i) => cfetch(p, i));
    const parent = rows.find((r) => !r.intent && r.leader);
    if (!parent) {
      await sleep(500);
      continue;
    }
    const r = await cfetch(`/ranges/${parent.range}/split`, { method: "POST" });
    const text = await r.text();
    if (r.status === 409 || r.status === 503) {
      console.log(`  ${what}: split ${parent.range} deferred (${r.status} ${text.slice(0, 120)})`);
      await sleep(1000);
      continue;
    }
    if (!r.ok) return fail(`${what}: split ${parent.range} → ${r.status} ${text.slice(0, 300)}`);
    const after = ((JSON.parse(text) as { ranges?: RangeRow[] }).ranges ?? []).filter(
      (x) => x.start >= parent.start && x.end <= parent.end && x.range !== parent.range,
    );
    if (after.length !== 2) return fail(`${what}: split ${parent.range} did not yield exactly two children: ${text.slice(0, 300)}`);
    console.log(`  [${now()}] ${what}: split ${parent.range} → ${after[0]!.range}, ${after[1]!.range} ✓`);
    for (let m = 0; m < 40; m++) {
      await allLed(`${what} (before merge)`, 30_000);
      const g = await cfetch(`/ranges/merge?left=${after[0]!.range}&right=${after[1]!.range}`, { method: "POST" });
      const gt = await g.text();
      if (g.ok) {
        console.log(`  [${now()}] ${what}: merge ${after[0]!.range}+${after[1]!.range} ✓`);
        return;
      }
      // A `404` from a node whose routing table has not yet seen the two fresh children:
      // retry, but log it — still the same after 40 attempts is an error.
      if (g.status !== 409 && g.status !== 503 && g.status !== 404) {
        return fail(`${what}: merge → ${g.status} ${gt.slice(0, 300)}`);
      }
      console.log(`  ${what}: merge deferred (${g.status} ${gt.slice(0, 120)})`);
      await sleep(1000);
    }
    return fail(`${what}: merge not done after 40 attempts`);
  }
  fail(`${what}: could not split any range after 20 attempts`);
}

/** The two checks of a new **data** step (phase 2): the old node stops loudly before
 *  the new rule book, and a freshly started old binary is refused. */
async function dataUpgradeChecks() {
  // The old node meets rule book `/2`: stops loudly, does not overwrite.
  const oldNode = nodes.find((n) => n.kind === "old" && n.alive)!;
  const put = await fetch(`${oldNode.url}/rules`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ pattern: "mixed", concurrency: 1 }),
  });
  const putText = await put.text();
  if (put.ok || !putText.includes("cairnflow-rules/") || !putText.includes("upgrade this binary")) {
    fail(`an old node writing a rule to rule book /2 must stop loudly: ${put.status} ${putText.slice(0, 300)}`);
  } else {
    console.log(`  the old node refused to write the rule: ${put.status} ${putText.slice(0, 160)}`);
  }
  const rules = (await (await cfetch("/rules", undefined, 30_000, "new")).json()) as any;
  const mixedRule = (rules.rules ?? []).find((r: any) => r.pattern === "mixed");
  if (mixedRule?.concurrency !== "64") fail(`the old binary's rule changed or vanished after the migration: ${JSON.stringify(rules)}`);
  // A freshly started old-binary process: refused.
  {
    const late = spawnProc("old", "old-late");
    const outcome = await late.url.then(
      (u) => `started (${u})`,
      (e: Error) => e.message,
    );
    late.proc.kill("SIGKILL");
    if (!/NewerFormat|upgrade this binary|cluster-version/.test(outcome)) {
      fail(`an old binary starting on an upgraded cluster must refuse: ${outcome.slice(0, 600)}`);
    } else {
      console.log(`  freshly started old binary refused ✓`);
    }
  }
}

/** Gate steps with `cairn-ctl cluster <cmd> --apply` and their `/admin/cluster-version` field. */
const QUIET_LEASE = 3;
const CALL_PLACEMENT = 5;
const GATE_SPECS: Array<{ step: number; name: string; cmd: string; field: string; requires?: number[] }> = [
  { step: 5, name: "calls/placement", cmd: "enable-call-prefix", field: "callPlacement" },
  { step: 6, name: "streams/table", cmd: "enable-streams", field: "streams" },
  { step: 7, name: "schedules/table", cmd: "enable-schedules", field: "schedules" },
  { step: 8, name: "auth/keys-v2", cmd: "enable-key-roles", field: "keyRoles" },
  { step: 9, name: "tenants/state", cmd: "enable-tenant-state", field: "tenantState" },
  { step: 10, name: "audit/table", cmd: "enable-audit", field: "audit" },
  { step: 11, name: "tenants/purge", cmd: "enable-tenant-purge", field: "tenantPurge" },
  { step: 12, name: "values/segmented", cmd: "enable-values", field: "values" },
  { step: 13, name: "queues/table", cmd: "enable-queues", field: "queues" },
  { step: 14, name: "queues/dlq", cmd: "enable-queues-dlq", field: "queuesDlq" },
  { step: 15, name: "queues/coalesce", cmd: "enable-queues-coalesce", field: "queuesCoalesce", requires: [13] },
  { step: 16, name: "outputs/bulk", cmd: "enable-outputs-bulk", field: "outputsBulk" },
  { step: 17, name: "index/running", cmd: "enable-running-index", field: "runningIndex" },
  { step: 18, name: "sst/lz4", cmd: "enable-sst-lz4", field: "sstLz4" },
];

async function runCtl(args: string[]): Promise<{ code: number | null; out: string }> {
  const ctl = spawn(CTL, ["--main-store", STORE!, ...args], { env: process.env, stdio: ["ignore", "pipe", "pipe"] });
  let out = "";
  ctl.stdout?.on("data", (d) => (out += d));
  ctl.stderr?.on("data", (d) => (out += d));
  const code = await new Promise<number | null>((res) => ctl.on("exit", res));
  return { code, out };
}

/** A freshly started old-binary process must refuse (`min_binary`). */
async function oldBinaryRefused(name: string, what: string) {
  const late = spawnProc("old", name);
  const outcome = await late.url.then(
    (u) => `started (${u})`,
    (e: Error) => e.message,
  );
  late.proc.kill("SIGKILL");
  if (!/min_binary|NewerFormat|upgrade this binary/.test(outcome)) {
    fail(`an old binary starting ${what} must refuse: ${outcome.slice(0, 600)}`);
  } else {
    console.log(`  old binary refused ${what} ✓`);
  }
}

async function clusterVersion(): Promise<any> {
  const r = await cfetch("/admin/cluster-version", undefined, 30_000, "new");
  if (!r.ok) throw new Error(`/admin/cluster-version → ${r.status} ${await r.text()}`);
  return r.json();
}

// ───────────────────────────────────────────── scenario

async function main() {
  console.log(`mixed cluster: old=${OLD}\n               new=${NEW}\n               store=${STORE} (${process.env.AWS_ENDPOINT})`);
  const sdk = await serve({ services: [mixedService, mixedEcho, mixedHop, mixedSpread], port: 0 });

  // ── Phase 1: two old nodes.
  console.log(`\n── phase 1: two old nodes`);
  nodes.push(await startNode("old", "old-0"), await startNode("old", "old-1"));
  await allLed("phase 1 startup");
  const rule = await cfetch("/rules", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ pattern: "mixed", concurrency: 64, description: "set by the old binary" }),
  });
  if (!rule.ok) fail(`old binary setting a rule: ${rule.status} ${await rule.text()}`);
  const reg = await cfetch("/deployments", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ uri: sdk.url }),
  });
  if (!reg.ok) throw new Error(`deployment registration failed: ${reg.status} ${await reg.text()}`);

  const acked = new Map<string, { seq: number; tag: string }>();
  let sent = 0;
  let ackFailures = 0;
  let loadOn = true;
  const load = (async () => {
    while (loadOn) {
      const seq = sent++;
      const tag = `mixed-${seq}`;
      try {
        // Carry an `Idempotency-Key` so `cfetch` retries on 503 / socket close during graceful
        // shutdown or range splits deduplicate to the same `MixedService/work` invocation instead
        // of spawning a second caller (which would legitimately spawn a second `MixedSpread`).
        const r = await cfetch(
          `/invoke/MixedService/work`,
          {
            method: "POST",
            headers: { "idempotency-key": tag },
            body: JSON.stringify({ tag, seq }),
          },
          20_000,
        );
        if (r.ok || r.status === 202) {
          const body = (await r.json()) as { id?: string };
          if (body.id) acked.set(body.id, { seq, tag });
        } else ackFailures++;
      } catch {
        ackFailures++;
      }
      await sleep(1000 / RATE);
    }
  })();
  await sleep(PHASE_S * 1000);
  await splitThenMerge("phase 1 (old)");

  // ── Phase 2: add a new node — the one that runs the migration.
  console.log(`\n── phase 2: add a new node (runs the migration)`);
  nodes.push(await startNode("new", "new-2"));
  const cv = await clusterVersion();
  const knows = cv.binary?.knows;
  console.log(`  cluster-version: ${JSON.stringify(cv)}`);
  if (!(knows >= 1)) fail(`the new binary must carry at least one migration step: ${JSON.stringify(cv)}`);
  const ledger = (cv.binary?.ledger ?? []) as Array<{ to: number; tier: string; name?: string }>;
  const dataSteps = ledger.filter((m) => m.tier !== "gate");
  const knownGateSteps = new Set(GATE_SPECS.map((g) => g.step));
  const unlistedGates = ledger.filter((m) => m.tier === "gate" && m.to >= CALL_PLACEMENT && !knownGateSteps.has(m.to));
  if (unlistedGates.length > 0) {
    fail(`mixed.ts GATE_SPECS is missing gate step(s) from binary ledger: ${JSON.stringify(unlistedGates)}`);
  }
  const version = dataSteps.length ? Math.max(...dataSteps.map((m) => m.to)) : 0;
  if (cv.version !== version || cv.upgrading !== null) fail(`the cluster has not reached ${version}: ${JSON.stringify(cv)}`);
  const kn = (cv.nodes ?? []).map((n: any) => n.knows).sort();
  // The old binary has the same migration registry as the new one (only the code differs — e.g. the
  // lenient-read layout of call lineage): there is no step to differ on, so the `knows`-based
  // checks below do not apply; the 0-lost-0-wrong verdict still does.
  const sameLedger = kn.length === 3 && kn.every((k: number) => k === knows);
  if (sameLedger) {
    console.log(`  old binary has the same migration registry (knows=${knows}) — skipping the knows-based checks`);
  } else if (kn.length !== 3 || kn.filter((k: number) => k === knows).length !== 1) {
    fail(`must see three sessions, exactly one declaring knows=${knows}: ${JSON.stringify(cv.nodes)}`);
  }
  const oldKnows = Math.min(...kn.filter((k: number | null) => k !== knows).map((k: number | null) => k ?? 0));
  // The old binary lacks a **data** step (not only gate steps) ⇒ there is something new for it to
  // stop loudly on.
  const dataUpgrade = version > oldKnows;
  console.log(`  old binary knows=${oldKnows}, new knows=${knows}: ${dataUpgrade ? "new data step" : "gate steps differ only"}`);
  const newGates = GATE_SPECS.filter((g) => g.step > oldKnows && g.step <= knows);
  if (CTL && existsSync(CTL) && !sameLedger && newGates.length > 0) {
    // A gate the old binary does not know cannot be turned on while any old session remains.
    // Pick the first new gate (> oldKnows): when oldKnows < CALL_PLACEMENT this is
    // `enable-call-prefix`; for newer baselines (e.g. knows=15 -> 18) it tests the newly added
    // gates (`outputs/bulk`, `index/running`, `sst/lz4`).
    const probe = newGates[0]!;
    const { code, out } = await runCtl(["cluster", probe.cmd, "--apply"]);
    const after = await clusterVersion();
    if (
      code !== 3 ||
      after[probe.field] !== cv[probe.field] ||
      after[probe.field] === true ||
      after.minBinary !== cv.minBinary
    ) {
      fail(`${probe.cmd} while old nodes remain must refuse and write nothing: exit ${code}, ${JSON.stringify(after)}\n${out.slice(0, 600)}`);
    } else {
      console.log(`  ${probe.cmd} refused while old nodes remain ✓`);
    }
  }
  if (dataUpgrade) await dataUpgradeChecks();
  await sleep(PHASE_S * 1000);
  await splitThenMerge("phase 2 (mixed)");

  // ── Phase 3: upgrade the old nodes one by one.
  console.log(`\n── phase 3: gradual upgrade`);
  for (const [i, n] of nodes.entries()) {
    if (n.kind !== "old") continue;
    await stopGracefully(n);
    nodes[i] = await startNode("new", `new-${i}`);
    await allLed(`after upgrading ${n.name}`);
    await sleep((PHASE_S * 1000) / 2);
  }
  await splitThenMerge("phase 3 (new)");
  const cv3 = await clusterVersion();
  const live = (cv3.nodes ?? []) as Array<{ node: string; knows: number | null }>;
  const stale = live.filter((n) => n.knows !== knows);
  // Sessions of old nodes that shut down cleanly are `closed`, no longer in the live list.
  if (stale.length) fail(`sessions still declare a knows other than ${knows}: ${JSON.stringify(live)}`);

  // ── Phase 3b: enable the quiet-renewal gate, the old binary no longer starts.
  if (CTL && existsSync(CTL)) {
    console.log(`\n── phase 3b: cairn-ctl cluster enable-quiet-lease`);
    const { code, out } = await runCtl(["cluster", "enable-quiet-lease", "--apply"]);
    if (code !== 0) fail(`enable-quiet-lease exited ${code}: ${out.slice(0, 600)}`);
    else console.log(`  ${out.trim().split("\n")[0]}`);
    if (oldKnows < QUIET_LEASE) await oldBinaryRefused("old-after-gate", "after enabling the quiet-renewal gate");
    await sleep((PHASE_S * 1000) / 2);
    await allLed("after enabling the gate");

    // ── Phase 3c: enable all gates newer than the old binary (or call-prefix if already known).
    // Lead with the highest prerequisite-free gate so `min_binary` rises once and pays
    // `BOOT_WAIT` once, then enable the rest in ascending step order so prerequisites (e.g.
    // `queues/table` step 13 before `queues/coalesce` step 15) are always satisfied.
    let gatesToEnable: typeof GATE_SPECS;
    if (newGates.length > 0) {
      const pendingSteps = new Set(newGates.map((g) => g.step));
      const lead = [...newGates]
        .reverse()
        .find((g) => !(g.requires ?? []).some((req) => pendingSteps.has(req)));
      gatesToEnable = lead ? [lead, ...newGates.filter((g) => g.step !== lead.step)] : [...newGates];
    } else {
      gatesToEnable = [GATE_SPECS[0]!];
    }
    for (const g of gatesToEnable) {
      console.log(`\n── phase 3c: cairn-ctl cluster ${g.cmd}`);
      const on = await runCtl(["cluster", g.cmd, "--apply"]);
      if (on.code !== 0) fail(`${g.cmd} exited ${on.code}: ${on.out.slice(0, 600)}`);
      else console.log(`  ${on.out.trim().split("\n")[0]}`);
      const cvp = await clusterVersion();
      if (cvp[g.field] !== true || cvp.minBinary < g.step) {
        fail(`gate ${g.name} (${g.cmd}) not on: ${JSON.stringify(cvp)}`);
      }
      if (g.step === CALL_PLACEMENT && cvp.callPrefix !== true) {
        fail(`batching gate callPrefix not on: ${JSON.stringify(cvp)}`);
      }
    }
    if (newGates.length > 0) {
      const last = newGates[newGates.length - 1]!;
      await oldBinaryRefused("old-after-gates", `after enabling gate ${last.name}`);
    }
    await splitThenMerge("phase 3c (gates enabled)");
    await sleep((PHASE_S * 1000) / 2);
    await allLed("after enabling gates");
  }

  // ── Verdict.
  loadOn = false;
  await load;
  console.log(`\nload done: ${sent} sent, ${acked.size} acked, ${ackFailures} not acked`);
  let lost = 0;
  let wrong = 0;
  for (const [id, want] of acked) {
    const deadline = Date.now() + 120_000;
    let verdict: "ok" | "wrong" | "lost" = "lost";
    let last = "(not read yet)";
    do {
      const r = await cfetch(`/invocations/${id}`).catch(() => undefined);
      if (r?.ok) {
        const body = (await r.json()) as { status: string; output?: string };
        last = JSON.stringify(body);
        if (body.status === "completed") {
          const out = JSON.parse(body.output ?? "{}") as { seq?: number; echo?: number; hop?: number; spread?: number };
          verdict =
            out.seq === want.seq &&
            out.echo === want.seq &&
            out.hop === want.seq &&
            out.spread === want.seq &&
            (runCounts.get(want.tag) ?? 0) >= 1
              ? "ok"
              : "wrong";
          break;
        }
        if (body.status === "failed" || body.status === "paused") {
          verdict = "wrong";
          break;
        }
      }
      await sleep(250);
    } while (Date.now() < deadline);
    if (verdict === "lost") {
      lost++;
      console.error(`  LOST: ${id} (seq=${want.seq}) — ${last}`);
      const j = await cfetch(`/invocations/${id}/journal`).then((r) => r.text()).catch((e) => `${e}`);
      console.error(`    journal: ${j.slice(0, 3000)}`);
    } else if (verdict === "wrong") {
      wrong++;
      console.error(`  WRONG: ${id} (seq=${want.seq}) — ${last}`);
    }
  }
  console.log(`verdict: ${acked.size} acked → ${lost} lost, ${wrong} wrong`);
  if (lost || wrong) fail(`${lost} lost, ${wrong} wrong`);
  const dupWork = [...workIds].filter(([, ids]) => ids.size > 1);
  if (dupWork.length) {
    fail(`duplicated MixedService/work caller (${dupWork.length} seq): ${JSON.stringify(dupWork.slice(0, 5).map(([seq, ids]) => [seq, [...ids]]))}`);
  }
  const dup = [...spreadIds].filter(([, ids]) => ids.size > 1);
  if (dup.length) {
    fail(`duplicated spread callee (${dup.length} seq): ${JSON.stringify(dup.slice(0, 5).map(([seq, ids]) => [seq, [...ids]]))}`);
  } else {
    console.log(`  spread callee: ${spreadIds.size} seq, exactly one invocation per seq ✓`);
  }
  if (acked.size === 0) fail("no invocation was acked — green for the wrong reason");
  await allLed("end of run");
  // Lineage on the all-new-binary cluster: callees have a root and tags. A new binary
  // that does not have `root_id` yet is skipped.
  {
    const sql =
      "SELECT count(*) AS n FROM sys_invocation WHERE service = 'MixedHop' " +
      "AND root_id IS NOT NULL AND tags LIKE '%\"mixed\":\"hop\"%'";
    const r = await cfetch("/query", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ sql }),
    }).catch(() => undefined);
    const body = r ? await r.text() : "(no answer)";
    if (r?.ok) {
      const n = Number((JSON.parse(body) as { rows: number[][] }).rows[0]?.[0] ?? 0);
      if (n > 0) console.log(`  lineage: ${n} MixedHop callees with root_id and tag mixed=hop ✓`);
      else fail(`lineage: no MixedHop callee has root_id + tag (${body.slice(0, 300)})`);
    } else if (body.includes("root_id")) {
      console.log("  lineage: the new binary does not have root_id yet — skipping");
    } else {
      fail(`lineage: /query error ${r?.status}: ${body.slice(0, 300)}`);
    }
  }

  stopping = true;
  for (const n of nodes) n.proc.kill("SIGKILL");
  await sdk.close();
  if (problems.length) {
    console.error(`\n❌ MIXED CLUSTER FAILED (${problems.length}):\n${problems.map((p) => ` - ${p.split("\n")[0]}`).join("\n")}`);
    process.exit(1);
  }
  console.log("\n✅ mixed cluster: 0 lost, 0 wrong; the old binary stops loudly on the upgraded bucket");
  process.exit(0);
}

main().catch((e) => {
  console.error(e);
  stopping = true;
  for (const n of nodes) n.proc.kill("SIGKILL");
  process.exit(1);
});
