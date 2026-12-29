#!/usr/bin/env bash
# Copyright (c) The Cairnflow Authors
# SPDX-License-Identifier: BUSL-1.1
#
# Smoke test of a release artifact, as a user gets it: the quickstart of README.md
# and docs/quickstart.md, run mechanically against a directory of binaries (an
# extracted release archive, or target/debug) or a container image. It is the
# check of step 7 of RELEASING.md ("Check the draft").
#
#   scripts/release-smoke.sh --bin-dir target/debug
#   scripts/release-smoke.sh --bin-dir ~/cairnflow-v0.1.0-beta.0-x86_64-unknown-linux-musl
#   scripts/release-smoke.sh --image ghcr.io/cairnflowdev/cairnflow:v0.1.0-beta.0
#
# 1. `npm pack` of sdk/typescript (or `--sdk-tgz FILE`), installed into an
#    application **outside the repository**. It serves the quickstart's order
#    service; every side effect that really ran is one line in a log file.
# 2. The runtime starts with auth on and a fresh bootstrap key: the image with its
#    own defaults (one node, file:///var/lib/cairnflow, on a named volume), the
#    binary on a temporary --data-dir.
# 3. `cairn register` and `cairn invoke` — through `docker exec` for the image —
#    and the result is the one the quickstart prints.
# 4. What matters most: an invocation is parked in ctx.sleep, the node dies by
#    SIGKILL (the container: `docker kill`), comes back on the same data and
#    finishes it: the side effect ran exactly once, and not before the crash.
# 5. `--image` only: uid 10001, `cairn-query-worker` next to `cairnflow`, the
#    license files under /usr/share/doc/cairnflow/, and the real console (a
#    placeholder page is a FAIL: the image builds the console). Both ways, the
#    three CLIs report one version.
#
# Needs Node >= 22.6, npm and curl (`node` reads the JSON: no jq); docker for
# `--image`. `SMOKE_KEEP=1` keeps the temporary directory.
# Prints SMOKE OK, or SMOKE FAIL with the reason and the tails of the logs.
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SDK="$REPO/sdk/typescript"

usage() {
  cat <<'USAGE'
release-smoke.sh — the quickstart, run against a release artifact

  scripts/release-smoke.sh --bin-dir DIR     an extracted release archive, or target/debug
  scripts/release-smoke.sh --image IMAGE     a built or pulled container image

  --sdk-tgz FILE   the npm package to install (default: npm pack of sdk/typescript)
USAGE
}

ok() { echo "ok   $*"; }
note() { echo "note $*"; }

WORK=""
fail() {
  echo "SMOKE FAIL: $*" >&2
  if [ -n "$WORK" ]; then
    for f in node.log node-restart.log sdk.log pull.log; do
      if [ -f "$WORK/$f" ]; then
        echo "--- $f (last 20 lines) ---" >&2
        tail -n 20 "$WORK/$f" >&2
      fi
    done
  fi
  exit 1
}

# ── arguments

BIN_DIR=""
IMAGE=""
SDK_TGZ=""
while [ $# -gt 0 ]; do
  case "$1" in
    --bin-dir) [ $# -ge 2 ] || fail "--bin-dir needs a directory"; BIN_DIR="$2"; shift 2 ;;
    --image) [ $# -ge 2 ] || fail "--image needs an image"; IMAGE="$2"; shift 2 ;;
    --sdk-tgz) [ $# -ge 2 ] || fail "--sdk-tgz needs a file"; SDK_TGZ="$2"; shift 2 ;;
    -h | --help) usage; exit 0 ;;
    *) usage >&2; fail "unknown argument: $1" ;;
  esac
done
if [ -z "$BIN_DIR" ] && [ -z "$IMAGE" ]; then usage >&2; fail "give --bin-dir DIR or --image IMAGE"; fi
if [ -n "$BIN_DIR" ] && [ -n "$IMAGE" ]; then fail "give --bin-dir or --image, not both"; fi
if [ -n "$IMAGE" ]; then
  command -v docker >/dev/null 2>&1 || fail "no docker on PATH"
  docker info >/dev/null 2>&1 || fail "cannot reach the docker daemon (is this user allowed to open the docker socket?)"
  docker image inspect "$IMAGE" >/dev/null 2>&1 || fail "image not found locally: $IMAGE (docker pull it first)"
else
  # Resolved to an absolute path (a failure empties BIN_DIR: keep what was given for the message).
  GIVEN_BIN_DIR="$BIN_DIR"
  BIN_DIR="$(cd "$GIVEN_BIN_DIR" 2>/dev/null && pwd)" || fail "--bin-dir: not a directory: $GIVEN_BIN_DIR"
  for b in cairnflow cairn-query-worker cairn cairn-ctl; do
    [ -x "$BIN_DIR/$b" ] || fail "missing $BIN_DIR/$b (a release archive holds four binaries)"
  done
fi
for t in node npm curl; do
  command -v "$t" >/dev/null 2>&1 || fail "no $t on PATH"
done
node -e 'const [a, b] = process.versions.node.split(".").map(Number); process.exit(a > 22 || (a === 22 && b >= 6) ? 0 : 1)' \
  || fail "Node >= 22.6 is needed by the SDK"

WORK="$(mktemp -d "${TMPDIR:-/tmp}/cairnflow-release-smoke.XXXXXX")"
PIDS=""
CTR="cairnflow-release-smoke-$$"
VOL="$CTR-data"
cleanup() {
  for p in $PIDS; do kill -9 "$p" 2>/dev/null || true; done
  if [ -n "$IMAGE" ]; then
    docker rm -f "$CTR" >/dev/null 2>&1 || true
    docker volume rm "$VOL" >/dev/null 2>&1 || true
  fi
  if [ "${SMOKE_KEEP:-0}" = 1 ]; then echo "kept $WORK"; else rm -rf "$WORK"; fi
}
trap cleanup EXIT

# ── helpers

# A free TCP port on the loopback interface (a small race: bound right after).
free_port() {
  node -e 'const s = require("node:net").createServer(); s.listen(0, "127.0.0.1", () => { console.log(s.address().port); s.close(); })'
}

# Evaluates a JavaScript expression over `v`, the JSON document on stdin.
jval() {
  node -e 'let s = ""; process.stdin.on("data", c => s += c).on("end", () => { const v = JSON.parse(s); process.stdout.write(String(eval(process.argv[1]))) })' "$1"
}

# `field FILE EXPRESSION`: the expression's value, or a failure naming the file.
field() {
  local out
  out="$(jval "$2" <"$1")" || fail "$1 does not hold the JSON the quickstart expects: $(head -c 300 "$1")"
  printf '%s\n' "$out"
}

# How many times the side effect ran for the object `$1`.
charged() {
  if [ -f "$WORK/charges.log" ]; then grep -c "^$1:" "$WORK/charges.log" || true; else echo 0; fi
}

# ── 1. the npm package, as `npm publish` would ship it

if [ -n "$SDK_TGZ" ]; then
  TGZ="$WORK/$(basename "$SDK_TGZ")"
  cp "$SDK_TGZ" "$TGZ"
else
  (cd "$SDK" && npm pack --pack-destination "$WORK" >/dev/null 2>&1) || fail "npm pack failed in sdk/typescript (npm ci first)"
  TGZ="$(ls "$WORK"/*.tgz)"
fi
ok "npm pack: $(basename "$TGZ")"

# ── 2. the application, outside the repository: the quickstart's order service.
# The sleep is longer than in the quickstart so the kill of step 4 lands inside it.

mkdir -p "$WORK/app"
cat >"$WORK/app/package.json" <<EOF
{ "name": "cairnflow-release-smoke", "private": true, "type": "module",
  "dependencies": { "@cairnflow/sdk": "file:$TGZ" } }
EOF
(cd "$WORK/app" && npm install --no-audit --no-fund --offline) >/dev/null 2>&1 || fail "npm install of the tarball failed"
cat >"$WORK/app/service.mjs" <<'EOF'
import { appendFileSync } from "node:fs";
import { serve, service } from "@cairnflow/sdk";

// One line per side effect that really ran: the count proves "exactly once".
const log = process.env.SMOKE_CHARGES;

const orders = service("OrderService", {
  async submit(ctx, input) {
    const soFar = (await ctx.get("total")) ?? 0;
    await ctx.sleep(input.waitMs ?? 1000, "wait for confirmation"); // durable: wakes up in the right place after a crash
    const receipt = await ctx.run("charge", () => chargeCard(ctx.key, input.amount)); // runs exactly once
    ctx.set("total", soFar + input.amount);
    return { receipt, total: soFar + input.amount, order: ctx.key };
  },
}, { type: "VIRTUAL_OBJECT" });

function chargeCard(key, amount) {
  appendFileSync(log, `${key}:${amount}\n`);
  return `receipt-${amount}`;
}

serve({ services: [orders], hostname: process.env.SMOKE_HOST ?? "127.0.0.1", port: Number(process.env.SMOKE_PORT) });
EOF

SDK_PORT="$(free_port)"
# With the runtime in a container, the service listens on every interface and the
# container reaches it as host.docker.internal (`--add-host … host-gateway`).
if [ -n "$IMAGE" ]; then SDK_HOST=0.0.0.0; SDK_URL="http://host.docker.internal:$SDK_PORT"; else SDK_HOST=127.0.0.1; SDK_URL="http://127.0.0.1:$SDK_PORT"; fi
SMOKE_HOST="$SDK_HOST" SMOKE_PORT="$SDK_PORT" SMOKE_CHARGES="$WORK/charges.log" \
  node "$WORK/app/service.mjs" >"$WORK/sdk.log" 2>&1 &
SDK_PID=$!
PIDS="$PIDS $SDK_PID"
disown "$SDK_PID" 2>/dev/null || true # no "Killed" line from the cleanup
for ((i = 0; i < 120; i++)); do
  [ "$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 "http://127.0.0.1:$SDK_PORT/")" != 000 ] && break
  kill -0 "$SDK_PID" 2>/dev/null || fail "the SDK service exited at startup"
  sleep 0.25
done
kill -0 "$SDK_PID" 2>/dev/null || fail "the SDK service exited at startup"
ok "SDK service on $SDK_URL"

# ── 3. the runtime: auth on, a fresh bootstrap key (>= 32 bytes)

KEY="cf_smoke_$(node -e 'process.stdout.write(require("node:crypto").randomBytes(24).toString("hex"))')"
NODE_PID=""
NODE_URL=""
NODE_PORT=""

cairn() {
  if [ -n "$IMAGE" ]; then
    docker exec -e "CAIRNFLOW_TOKEN=$KEY" "$CTR" cairn "$@"
  else
    CAIRNFLOW_SERVER="$NODE_URL" CAIRNFLOW_TOKEN="$KEY" "$BIN_DIR/cairn" "$@"
  fi
}

# The version a CLI prints after its own name (`cairnflow 0.1.0 (data=…, knows=…)`).
version_of() {
  if [ -n "$IMAGE" ]; then docker exec "$CTR" "$1" --version | sed "s/^$1 //"; else "$BIN_DIR/$1" --version | sed "s/^$1 //"; fi
}

wait_node() {
  for ((i = 0; i < 240; i++)); do
    [ "$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 "$NODE_URL/health")" = 200 ] && return 0
    if [ -n "$IMAGE" ]; then
      [ "$(docker inspect -f '{{.State.Running}}' "$CTR")" = true ] || fail "the container exited: $(docker logs --tail 20 "$CTR" 2>&1)"
    else
      kill -0 "$NODE_PID" 2>/dev/null || fail "cairnflow exited at startup"
    fi
    sleep 0.25
  done
  fail "GET $NODE_URL/health did not answer 200"
}

# `start_node LOG`: the binary prints the port it picked (`--port 0`: the internal
# port too, so nothing else on the machine is in the way); the image publishes
# its 8080 on a port picked here. The second call (after the kill of step 4)
# starts the same container again.
start_node() {
  if [ -n "$IMAGE" ]; then
    if docker container inspect "$CTR" >/dev/null 2>&1; then
      docker start "$CTR" >/dev/null || fail "docker start $CTR"
    else
      docker volume create "$VOL" >/dev/null || fail "docker volume create"
      # 127.0.0.1 only: the node is on the host's loopback, nowhere else.
      docker run -d --name "$CTR" -p "127.0.0.1:$NODE_PORT:8080" \
        --add-host=host.docker.internal:host-gateway \
        -e "CAIRNFLOW_ADMIN_KEY=$KEY" -v "$VOL:/var/lib/cairnflow" "$IMAGE" >/dev/null || fail "docker run $IMAGE"
    fi
    NODE_URL="http://127.0.0.1:$NODE_PORT"
    wait_node
    return 0
  fi
  CAIRNFLOW_ADMIN_KEY="$KEY" "$BIN_DIR/cairnflow" --data-dir "$WORK/data" --port 0 >"$1" 2>&1 &
  NODE_PID=$!
  PIDS="$PIDS $NODE_PID"
  disown "$NODE_PID" 2>/dev/null || true # no "Killed" line when it is killed
  NODE_URL=""
  for ((i = 0; i < 240; i++)); do
    NODE_URL="$(grep 'cairnflow listening on' "$1" 2>/dev/null | grep -o -E 'http://[0-9.]+:[0-9]+' | head -n 1 || true)"
    [ -n "$NODE_URL" ] && break
    kill -0 "$NODE_PID" 2>/dev/null || fail "cairnflow exited at startup"
    sleep 0.25
  done
  [ -n "$NODE_URL" ] || fail "cairnflow did not print the address it listens on"
  wait_node
}

kill_node() {
  if [ -n "$IMAGE" ]; then
    docker kill "$CTR" >/dev/null || fail "docker kill $CTR"
  else
    kill -9 "$NODE_PID"
    wait "$NODE_PID" 2>/dev/null || true
  fi
}

if [ -n "$IMAGE" ]; then NODE_PORT="$(free_port)"; fi
start_node "$WORK/node.log"
ok "node up: $NODE_URL (auth on)"

# ── 3a. the artifact itself

V="$(version_of cairnflow)"
for b in cairn cairn-ctl; do
  [ "$(version_of "$b")" = "$V" ] || fail "$b and cairnflow are not the same build: '$V' vs '$(version_of "$b")'"
done
ok "version: $V"
if [ -n "$IMAGE" ]; then
  [ "$(docker exec "$CTR" id -u)" = 10001 ] || fail "the image runs as uid $(docker exec "$CTR" id -u), not 10001"
  docker exec "$CTR" test -x /usr/local/bin/cairn-query-worker || fail "cairn-query-worker is not next to cairnflow"
  for f in LICENSE LICENSING.md NOTICE; do
    docker exec "$CTR" test -f "/usr/share/doc/cairnflow/$f" || fail "/usr/share/doc/cairnflow/$f is missing"
  done
  if docker exec "$CTR" test -f /usr/share/doc/cairnflow/THIRD_PARTY_LICENSES; then
    ok "image: uid 10001, four binaries, LICENSE LICENSING.md NOTICE THIRD_PARTY_LICENSES"
  else
    note "no THIRD_PARTY_LICENSES under /usr/share/doc/cairnflow: a local build without dist-licenses/ — the release image must ship it"
    ok "image: uid 10001, four binaries, LICENSE LICENSING.md NOTICE"
  fi
fi

# The console: the fallback page is served to `Accept: text/html` only.
PAGE="$(curl -s --max-time 10 -H 'accept: text/html' "$NODE_URL/ui/")" || fail "GET $NODE_URL/ui/ failed"
case "$PAGE" in
  *"<html"*) ;;
  *) fail "GET /ui/ did not return a page" ;;
esac
case "$PAGE" in
  *"console is not built"*)
    if [ -n "$IMAGE" ]; then fail "the image serves the placeholder page: the console was not built into it"; fi
    note "the console is the placeholder page (a development build without ui/dist)"
    ;;
  *) ok "console: GET /ui/ answers" ;;
esac

# ── 3b. register and call, as in the quickstart

cairn register "$SDK_URL" --json >"$WORK/register.json" || fail "cairn register $SDK_URL"
[ "$(field "$WORK/register.json" 'v.services.join(",")')" = OrderService ] || fail "register does not list OrderService"
ok "cairn register $SDK_URL"

cairn invoke OrderService submit --key smoke-1 --input '{"amount":100}' --json >"$WORK/invoke.json" || fail "cairn invoke"
[ "$(field "$WORK/invoke.json" 'v.status')" = completed ] || fail "the first invocation is not completed: $(cat "$WORK/invoke.json")"
[ "$(field "$WORK/invoke.json" 'JSON.parse(v.output).receipt')" = receipt-100 ] || fail "wrong receipt: $(cat "$WORK/invoke.json")"
[ "$(field "$WORK/invoke.json" 'JSON.parse(v.output).total')" = 100 ] || fail "wrong total: $(cat "$WORK/invoke.json")"
ok "cairn invoke: receipt-100, total 100"

# ── 4. kill it: the invocation is parked for 8 s, the node dies meanwhile

# `/send` answers as soon as the invocation is durable: 202 with its id.
ID="$(curl -s -D - -o /dev/null -X POST "$NODE_URL/invoke/OrderService/submit/send?key=smoke-2" \
  -H "authorization: Bearer $KEY" -H 'content-type: application/json' \
  -d '{"amount":7,"waitMs":8000}' | tr -d '\r' | awk 'tolower($1) == "x-cairn-invocation-id:" { print $2 }')"
[ -n "$ID" ] || fail "/send did not answer with x-cairn-invocation-id"
status_of() { cairn status "$1" --json | jval 'v.status'; }
for ((i = 0; i < 80; i++)); do
  [ "$(status_of "$ID")" = suspended ] && break
  sleep 0.25
done
[ "$(status_of "$ID")" = suspended ] || fail "the invocation did not park in ctx.sleep: $(status_of "$ID")"
[ "$(charged smoke-2)" = 0 ] || fail "the side effect ran before the crash"
kill_node
[ "$(charged smoke-2)" = 0 ] || fail "the side effect ran before the crash"
ok "parked in ctx.sleep, node killed (SIGKILL), no side effect yet"

start_node "$WORK/node-restart.log"

for ((i = 0; i < 240; i++)); do
  [ "$(status_of "$ID")" = completed ] && break
  sleep 0.25
done
cairn status "$ID" --json >"$WORK/after.json" || fail "cairn status after the restart"
[ "$(field "$WORK/after.json" 'v.status')" = completed ] || fail "after the restart the invocation is $(field "$WORK/after.json" 'v.status'): $(cat "$WORK/after.json")"
[ "$(field "$WORK/after.json" 'JSON.parse(v.output).receipt')" = receipt-7 ] || fail "wrong receipt after the restart: $(cat "$WORK/after.json")"
[ "$(field "$WORK/after.json" 'JSON.parse(v.output).total')" = 7 ] || fail "wrong total after the restart: $(cat "$WORK/after.json")"
[ "$(charged smoke-2)" = 1 ] || fail "the side effect ran $(charged smoke-2) times for smoke-2: exactly once expected"
[ "$(charged smoke-1)" = 1 ] || fail "the side effect ran $(charged smoke-1) times for smoke-1: exactly once expected"
ok "resumed after the crash: receipt-7, total 7, the side effect ran once"

# ── 5. query worker check: POST /query exercises cairn-query-worker

Q_CODE="$(curl -s -o "$WORK/query.json" -w '%{http_code}' -X POST "$NODE_URL/query" \
  -H "authorization: Bearer $KEY" -H 'content-type: application/json' \
  -d '{"sql":"SELECT count(*) AS n FROM sys_invocation"}')"
[ "$Q_CODE" = 200 ] || fail "POST /query returned $Q_CODE: $(cat "$WORK/query.json")"
ok "query worker: POST /query answered 200"

# ── 6. Pull-Mode worker check (connectWorker, no inbound port) + SIGKILL

cat >"$WORK/app/pull-worker.mjs" <<'EOF'
import { appendFileSync } from "node:fs";
import { connectWorker, service } from "@cairnflow/sdk";

const log = process.env.SMOKE_CHARGES;

const pullOrders = service("PullOrderService", {
  async submit(ctx, input) {
    const soFar = (await ctx.get("total")) ?? 0;
    await ctx.sleep(input.waitMs ?? 1000, "wait for confirmation");
    const receipt = await ctx.run("charge", () => {
      appendFileSync(log, `${ctx.key}:${input.amount}\n`);
      return `receipt-${input.amount}`;
    });
    ctx.set("total", soFar + input.amount);
    return { receipt, total: soFar + input.amount, order: ctx.key };
  },
}, { type: "VIRTUAL_OBJECT" });

const worker = connectWorker({
  server: process.env.SMOKE_SERVER,
  token: process.env.SMOKE_TOKEN,
  pool: "smoke-pull",
  revision: "smoke-r1",
  services: [pullOrders],
});
await worker.ready;
EOF

SMOKE_SERVER="$NODE_URL" SMOKE_TOKEN="$KEY" SMOKE_CHARGES="$WORK/charges.log" \
  node "$WORK/app/pull-worker.mjs" >"$WORK/pull.log" 2>&1 &
PULL_PID=$!
PIDS="$PIDS $PULL_PID"
disown "$PULL_PID" 2>/dev/null || true

for ((i = 0; i < 80; i++)); do
  if cairn workers --pool smoke-pull --json 2>/dev/null | grep -q '"smoke-pull"'; then break; fi
  kill -0 "$PULL_PID" 2>/dev/null || fail "pull worker exited at startup"
  sleep 0.25
done
cairn workers --pool smoke-pull --json >"$WORK/workers.json" || fail "cairn workers failed"
[ "$(field "$WORK/workers.json" 'v.workers.filter(w => w.pool === "smoke-pull" && w.revision === "smoke-r1").length')" -ge 1 ] \
  || fail "pull worker not listed with revision smoke-r1: $(cat "$WORK/workers.json")"
ok "pull worker connected: pool=smoke-pull revision=smoke-r1"

PULL_ID="$(cairn invoke PullOrderService submit --key pull-smoke-1 --input '{"amount":11,"waitMs":5000}' --send --json \
  | jval 'v.id')" || fail "cairn invoke --send on PullOrderService failed"
[ -n "$PULL_ID" ] || fail "cairn invoke --send returned empty id"
for ((i = 0; i < 80; i++)); do
  [ "$(status_of "$PULL_ID")" = suspended ] && break
  sleep 0.25
done
[ "$(status_of "$PULL_ID")" = suspended ] || fail "pull invocation did not park in ctx.sleep: $(status_of "$PULL_ID")"
[ "$(charged pull-smoke-1)" = 0 ] || fail "pull side effect ran before the crash"
kill_node
[ "$(charged pull-smoke-1)" = 0 ] || fail "pull side effect ran before the crash"
ok "pull invocation parked in ctx.sleep, node killed (SIGKILL), no side effect yet"

start_node "$WORK/node-restart.log"

for ((i = 0; i < 240; i++)); do
  [ "$(status_of "$PULL_ID")" = completed ] && break
  sleep 0.25
done
cairn status "$PULL_ID" --json >"$WORK/pull-after.json" || fail "cairn status after pull restart"
[ "$(field "$WORK/pull-after.json" 'v.status')" = completed ] || fail "pull invocation after restart is $(field "$WORK/pull-after.json" 'v.status')"
[ "$(field "$WORK/pull-after.json" 'JSON.parse(v.output).receipt')" = receipt-11 ] || fail "wrong pull receipt"
[ "$(field "$WORK/pull-after.json" 'JSON.parse(v.output).total')" = 11 ] || fail "wrong pull total"
[ "$(charged pull-smoke-1)" = 1 ] || fail "pull side effect ran $(charged pull-smoke-1) times: exactly once expected"
ok "pull mode resumed after crash: receipt-11, total 11, side effect ran once"

if [ -n "$IMAGE" ]; then WHAT="image $IMAGE"; else WHAT="binaries in $BIN_DIR"; fi
echo "SMOKE OK ($WHAT, $(basename "$TGZ"))"
