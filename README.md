# Cairnflow

**A durable agent runtime on object storage. No disks.**

Cairnflow runs long-lived, failure-proof code — AI agents, workflows, sagas, scheduled jobs — and
keeps every step of it in an S3-compatible bucket. Nodes are stateless processes: kill one with
`kill -9`, start another anywhere with the same bucket URI, and every invocation continues from
its last recorded step. There is no database to run, no consensus cluster, and no local volume to
back up.

https://github.com/user-attachments/assets/5cfbe808-5384-40f6-a80c-a8533bc7b04f

> **48-second tour** — durable replay across `kill -9`, human approvals suspended to bytes, and stateless nodes over S3. Also on [cairnflow.dev](https://cairnflow.dev/#film).

> **Status: beta.** The on-bucket format is frozen and upgrades migrate data in place, but APIs
> may still change between minor versions. There are four SDKs: TypeScript, Python, Go and Rust. Read
> [`docs/self-hosting-security.md`](docs/self-hosting-security.md) before exposing a cluster to
> tenants you do not trust.

Cairnflow is **source-available**, not open source: the engine and console are under the
Business Source License 1.1, the SDK and protocol under permissive licenses. See
[License](#license).

```
   your code (an SDK, any HTTP host)                    clients / your app
              ▲  turns: replay journal, run next step          │
              │                                                ▼
   ┌──────────┴──────────────────────────────────────────────────────┐
   │ cairnflow nodes — stateless; each range of keys has one leader  │
   │   engine per range · per-node shared WAL · leases by CAS        │
   └──────────────────────────────┬──────────────────────────────────┘
                                  │ conditional PUT / GET / LIST
                                  ▼
             S3-compatible object store — the only source of truth
```

## What you get

- **Durable handlers.** `ctx.run`, `ctx.sleep`, `ctx.call`, signals, promises and timers are
  journaled; a crash or redeploy resumes at the last recorded step instead of starting over.
- **Virtual objects and workflows.** Per-key state with exclusive and shared handlers, and
  run-once workflows with durable promises.
- **Agent primitives.** Streams that survive restarts, artifacts, large state values stored as
  segments, `$log`/`$trace` captured with the journal, and an AI SDK integration
  ([`docs/ai-sdk.md`](docs/ai-sdk.md)).
- **Flow control.** Concurrency limits per scope or key, per-tenant rate limits and turn caps,
  quarantine of poison handlers, server-side schedules.
- **Multi-tenant.** Tenants, API keys with roles, OIDC sign-in for the web console, audit export,
  per-tenant limits and purge.
- **Elastic ranges.** Partition-key ranges split and merge online, by command or automatically,
  without copying data.
- **Operable.** A web console, read-only SQL over invocations (`POST /query`), Prometheus metrics
  and runbooks, `cairn-ctl verify`/backup/restore/fork, and a trash that makes deletes undoable.

## Quickstart (about two minutes)

You need Node.js 22.18 or newer (or 22.6 with `--experimental-strip-types`) — or Python ≥ 3.11,
Go ≥ 1.25, or Rust ≥ 1.85 — and a Cairnflow runtime. No database (and no Rust toolchain needed to
run the pre-built runtime). The full guide, with Python, Go and Docker:
[`docs/quickstart.md`](docs/quickstart.md).

**1. Install and run a node.** Linux x86_64 below; the
[releases page](https://github.com/cairnflowdev/cairnflow/releases) has Linux arm64 and macOS arm64.

```sh
A=cairnflow-v0.1.0-beta.2-x86_64-unknown-linux-musl
mkdir -p ~/.local/bin                                  # or any directory on your PATH
curl -L "https://github.com/cairnflowdev/cairnflow/releases/download/v0.1.0-beta.2/$A.tar.gz" \
  | tar -xz -C ~/.local/bin --strip-components=1 "$A/cairnflow" "$A/cairn" "$A/cairn-ctl" "$A/cairn-query-worker"
cairnflow --no-auth       # no key, nothing to configure: for a machine only you reach
```

Four self-contained binaries: `cairnflow` (the runtime), `cairn` (the CLI), `cairn-ctl` (the
operator tool) and `cairn-query-worker`. The node listens on `127.0.0.1:8080` (and `8081` for other
nodes); all state — journals, timers, queues — lives under `./cairnflow-data`, and the web console
is at `http://127.0.0.1:8080/ui/`. For production you point it at a bucket instead:
`--main-store s3://my-bucket/prefix` with the usual `AWS_*` environment variables.

With Docker instead:

```sh
docker run -d --name cairnflow -p 127.0.0.1:8080:8080 \
  --add-host=host.docker.internal:host-gateway \
  -v cairnflow-data:/var/lib/cairnflow \
  ghcr.io/cairnflowdev/cairnflow:v0.1.0-beta.2 --no-auth
cairn() { docker exec cairnflow cairn "$@"; }   # the CLI is in the container
```

**2. Write a service** (in a second terminal): a virtual object whose `submit` handler reads
state, sleeps durably, runs a side effect once and writes state back.

```sh
mkdir order-app && cd order-app
npm init -y && npm pkg set type=module && npm install @cairnflow/sdk
```

```ts
import { type Context, serve, service } from "@cairnflow/sdk";

const orders = service("OrderService", {
  async submit(ctx: Context, input: { amount: number }) {
    const soFar = (await ctx.get<number>("total")) ?? 0;
    await ctx.sleep(1_000, "await confirmation");               // durable: wakes up in the right place after a crash
    const receipt = await ctx.run("charge", () => chargeCard(input.amount)); // the side effect runs exactly once
    ctx.set("total", soFar + input.amount);
    return { receipt, total: soFar + input.amount };
  },
}, { type: "VIRTUAL_OBJECT" });                     // state needs an object — call with a key

async function chargeCard(amount: number): Promise<string> {  // a real side effect: a payment provider in real life
  return `receipt-${amount}`;
}

serve({ services: [orders], port: 9080 });
```

```sh
node order-service.ts    # the SDK listens on :9080 (Docker as the runtime: hostname "0.0.0.0" in serve())
```

**3. Register it and call it** (in a third terminal):

```sh
cairn register http://127.0.0.1:9080      # with Docker: http://host.docker.internal:9080
cairn invoke OrderService submit --key order-42 --input '{"amount": 100}'
# completed  4c6a89854f58…
# {"receipt":"receipt-100","total":100}
cairn journal <id>       # every recorded step
```

**4. Kill it.** Start a call without waiting for it (`/send` answers as soon as the invocation
is durable), kill the node during the one-second sleep, and start it again:

```sh
curl -s -X POST 'http://127.0.0.1:8080/invoke/OrderService/submit/send?key=order-43' \
  -H 'content-type: application/json' -d '{"amount": 7}' && pkill -9 cairnflow   # prints JSON with the invocation id
cairnflow --no-auth                       # back up, from the same directory (Docker: docker start cairnflow)
sleep 2 && cairn status <id>              # completed; the charge ran once
```

There is no recovery step to perform: the journal is in the store, and the process only reads it.

**5. Turn auth on.** `--no-auth` is the dev switch. Without it every route except `/health`
needs an API key:

```sh
export CAIRNFLOW_ADMIN_KEY="cf_$(openssl rand -hex 24)"   # the runtime's bootstrap key, at least 32 bytes
export CAIRNFLOW_TOKEN="$CAIRNFLOW_ADMIN_KEY"              # the key the `cairn` CLI sends
cairnflow                                                   # on the same directory: the same data
```

From application code, use the typed client (`import { connect } from "@cairnflow/sdk/client"`).
Building from source: `git submodule update --init`, build the console first
(`cd ui && npm ci && npm run build`), then `cargo build --release` — Rust, `protoc`, CMake and a
C++ compiler. More: [`docs/quickstart.md`](docs/quickstart.md), [`sdk/typescript/README.md`](sdk/typescript/README.md).

## How it works, in one paragraph

The partition-key space is cut into ranges; each range has one leader node, one SlateDB database
in the bucket and one single-threaded engine. Leadership is a CAS on an owner record plus
SlateDB's `writer_epoch` fence — no Raft, no etcd. Every node multiplexes the write-ahead log of
all its ranges into a few log streams in the bucket, and nothing is acknowledged to anyone until
the WAL object holding it is durably PUT. Ranges split and merge by cloning SlateDB databases with
key projection, under an intent protocol with exactly one winning CAS. Deletes of customer data
need a typed proof built from fresh reads and go through a trash first. The full design, with the
invariants and the tests that prove them: [`docs/architecture.md`](docs/architecture.md) and
[`docs/design/decisions.md`](docs/design/decisions.md). How it is tested — protocol models,
deterministic simulation, failpoints, injected ambiguous store results, chaos on a real store:
[`docs/testing.md`](docs/testing.md).

## How it compares

All four systems give you durable execution: code that survives crashes by recording its progress.
They differ in where that record lives and what you have to operate.

| | Cairnflow | Temporal | Restate | DBOS |
|---|---|---|---|---|
| Where state lives | Object storage only (S3-compatible) | A database you run (Cassandra, PostgreSQL or MySQL; optional Elasticsearch for visibility) | Its own replicated log and RocksDB partitions on local disks, with snapshots to object storage | PostgreSQL |
| What you operate | Stateless `cairnflow` processes and a bucket | Temporal services plus the database | Restate server nodes with persistent volumes | Your application plus PostgreSQL |
| How code runs | The engine calls your service over HTTP (push) or over outbound pull-mode WebSocket tunnels (`cairnflow.pull.v1`), replaying the journal | Workers poll task queues; workflow code is replayed deterministically | The server calls your service over HTTP (push), replaying the journal | A library inside your process checkpoints steps to PostgreSQL |
| Commit latency is bounded by | One object-store PUT (tens of milliseconds on S3 Standard; lower on low-latency object stores) | Database write | Replicated log append on local disks (low milliseconds) | PostgreSQL commit |
| Tenants | Built in (tenants, per-tenant keys, limits, audit, purge) | Namespaces | No tenant concept in the server | Not provided by the library |
| SDKs | TypeScript, Python, Go, Rust | Many languages | Many languages | Several languages |
| Maturity | Beta | Mature, widely deployed | Production releases | Production releases |

When cairnflow fits: you want durable agents and workflows without operating a stateful
cluster, your traffic is bursty or idle much of the time, and tens of milliseconds per committed
step is acceptable. When it may not: you need single-digit-millisecond commits on every step, an
SDK in another language today, or a long production track record.

Cairnflow's programming model (services, virtual objects, workflows, journal replay over HTTP) is
close to Restate's, and its wire protocol definition is derived from Restate's MIT-licensed
service protocol. The two are not interchangeable: SDKs and servers of one do not work with the
other.

## Documentation

| Topic | Document |
|---|---|
| Getting started | [`docs/quickstart.md`](docs/quickstart.md) |
| Running a cluster: Docker, S3, flags, keys | [`docs/self-hosting.md`](docs/self-hosting.md), [`docs/self-hosting-security.md`](docs/self-hosting-security.md) |
| HTTP API | [`docs/admin-api.md`](docs/admin-api.md), [`docs/api/`](docs/api/) |
| Choosing keys and placement | [`docs/key-design.md`](docs/key-design.md) |
| TypeScript SDK, AI SDK integration | [`sdk/typescript/README.md`](sdk/typescript/README.md), [`docs/ai-sdk.md`](docs/ai-sdk.md) |
| Python SDK | [`sdk/python/README.md`](sdk/python/README.md) |
| Go SDK | [`sdk/go/README.md`](sdk/go/README.md) |
| Rust SDK | [`sdk/rust/README.md`](sdk/rust/README.md) |
| Wire protocol and conformance | [`docs/protocol-v1.md`](docs/protocol-v1.md), [`conformance/README.md`](conformance/README.md) |
| Architecture and invariants | [`docs/architecture.md`](docs/architecture.md), [`docs/design/decisions.md`](docs/design/decisions.md), [`docs/reliability/irreversible.md`](docs/reliability/irreversible.md) |
| Subsystem guides | [`docs/guides/`](docs/guides/) |
| Testing | [`docs/testing.md`](docs/testing.md) |
| Operations runbooks | [`docs/runbooks/`](docs/runbooks/) |

## Contributing

Issues, bug reports, design feedback and pull requests are welcome. Code is accepted under a
contributor agreement, signed with one comment on your first pull request; see
[`CONTRIBUTING.md`](CONTRIBUTING.md). [`AGENTS.md`](AGENTS.md) lists, for
each part of the code, the tests a change must run. Report security issues privately as described in
[`SECURITY.md`](SECURITY.md).

## License

Cairnflow is **source-available**. You may read, modify and self-host it, including inside
commercial products; you may not offer it to third parties as a competing hosted service. The
exact terms are in each license file.

| Path | License |
|---|---|
| Everything not listed below: the engine (`crates/`), the web console (`ui/`), `deploy/`, `scripts/`, `bench/`, `harness/` | Business Source License 1.1 (`BUSL-1.1`) with an Additional Use Grant; each version converts to Apache-2.0 four years after its release — [`LICENSE`](LICENSE) |
| `sdk/typescript/` | Apache-2.0 — [`sdk/typescript/LICENSE`](sdk/typescript/LICENSE) |
| `sdk/python/` | Apache-2.0 — [`sdk/python/LICENSE`](sdk/python/LICENSE) |
| `sdk/go/` | Apache-2.0 — [`sdk/go/LICENSE`](sdk/go/LICENSE) |
| `sdk/rust/` | Apache-2.0 — [`sdk/rust/LICENSE`](sdk/rust/LICENSE) |
| `conformance/` | Apache-2.0 — [`conformance/LICENSE`](conformance/LICENSE) |
| `crates/cairn-protocol/proto/protocol.proto` | MIT, derived from Restate's service protocol — see the file header and [`NOTICE`](NOTICE) |
| `vendor/slatedb` (git submodule, fork of SlateDB) | Apache-2.0, as upstream |

Copyright © 2026 Phuong Pham and the Cairnflow contributors. Third-party notices: [`NOTICE`](NOTICE).
