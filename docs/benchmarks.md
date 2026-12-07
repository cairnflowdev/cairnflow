# Benchmarks

This page lists the measurements we publish and, for each, the exact command that reproduces it.
A number without its hardware, store and command is not useful, so every result here states all
three. All harnesses live in this repository; none of them needs a cloud account unless the
section says so.

> **Published run — Fly.io (`iad`) + Tigris single-region (`iad`), 2026-12-06.**
> - **Binary / commit:** `cairnflow 0.1.0-beta.0 (data=10, knows=12)`, commit `40d62d6` (pure `--release` for `load.ts` and `chat-long.sh`; `--release --features testkit,failpoints` for `s3-cost.ts`, `cost-matrix.ts` and `chaos.ts`).
> - **Hardware:** Fly.io `performance-8x` in `iad` (8 dedicated Intel Xeon @ 2.30 GHz vCPUs, 15 GiB RAM, Linux `6.12.119-fly`, Node `v26.13.0`); cross-machine failover used two `performance-2x` machines (2 vCPUs, 4 GiB RAM each, 0 Fly Volumes).
> - **Store:** Tigris (`https://fly.storage.tigris.dev`) with a single-region bucket verified via `get-bucket-location` (`"iad"`). Raw latency floor measured from the same `iad` machine (50 iterations, HTTP keep-alive): 4 KiB PUT p50 **62.4 ms** (p95 155.5 ms, p99 223.8 ms), 4 KiB GET p50 **32.5 ms** (p95 220.8 ms); 64 KiB PUT p50 **69.5 ms** (p95 112.1 ms), 64 KiB GET p50 **33.4 ms** (p95 97.8 ms). Small Rust `object_store` PUTs in `S3-4` ran in 23–40 ms.
> - **Store contract (`s3_store_contract`, 6/6 pass):** `S3-1` (1,000 consistency rounds, 0 mismatches), `S3-2` (32 MiB single-PUT and multipart, 12 `kill -9`s each: 0 torn, 0 lost after `DONE`), `S3-3` (11/11 conditional PUT checks), `S3-4` (max clock skew 0.957 s), `S3-5` (200 conditional GET rounds, 0 stale 304s).

## How to read these numbers

- **The store sets the floor.** Every committed step is at least one object-store PUT on the
  WAL tier (see [`docs/architecture.md`](architecture.md) §4). On an in-memory store the engine
  itself is measured; on S3 Standard the PUT latency dominates. Results are therefore given per
  store profile.
- **Simulated S3.** Without a cloud account, the `testkit` build can wrap an in-memory store in a
  latency and throttling model of a real S3 tier (`CAIRNFLOW_STORE_PROFILE`, profiles in
  `bench/s3-model/profiles/`: `count-only`, `s3-standard`, `s3-express`, and `*-faults`
  variants). A simulated profile is labelled as such; it is not a substitute for a real store.
- **Release builds only.** Debug-build numbers say nothing.
- **Load and correctness together.** `load.ts` fails the run if any correctness check fails under
  load (exactly-once side effects, no lost update on a hot key, FIFO per key, timers never early,
  idempotency, no stuck invocations). A fast run that fails a check is not a result.

## 1. Single-range throughput and latency

What it measures: invocations per second and latency percentiles of one range, for a handler
with no steps (`echo`), one `ctx.run` (`run1`), five (`run5`), per-key state (`state`), one hot
key (`hot`), a call (`call`), a durable sleep (`sleep`) and fire-and-forget (`send`), plus a sweep
over concurrency 1, 4, 16 and 64.

```sh
cargo build --release --bin cairnflow
node harness/bench/load.ts                                  # BIDI_STREAM
LOAD_SDK_MODE=REQUEST_RESPONSE node harness/bench/load.ts   # REQUEST_RESPONSE
```

Knobs (`LOAD_CONCURRENCY`, `LOAD_DURATION_S`, `LOAD_SCENARIOS`, `LOAD_SWEEP`, …) are documented
in [`harness/bench/README.md`](../harness/bench/README.md).

**Setup to state.** Machine, commit, store (`--data-dir` on local SSD).

**Reports.** Table of `inv/s`, p50, p99 per scenario; sweep table.

**Measured on Fly.io `iad` (`performance-8x`) + Tigris `iad` (`BIDI_STREAM`, pure release build, `LOAD_DURATION_S=15`, `LOAD_CONCURRENCY=16`, `LOAD_ARGS="--main-store s3://<bucket>/load-bidi"`):**

Concurrency sweep (`echo`, clean store — shared WAL group commit scaling):

| Concurrency | `inv/s` | p50 | p99 |
|---:|---:|---:|---:|
| 1 | 6.4 | 151.3 ms | 289.7 ms |
| 4 | 14.3 | 274.5 ms | 375.6 ms |
| 16 | 49.7 | 310.2 ms | 514.9 ms |
| 64 | **179.7** | **306.4 ms** | 1,196.5 ms |

Scenario breakdown (concurrency 16, 0 failed, all global correctness checks green):

| Scenario | Calls | `inv/s` | p50 | p90 | p99 |
|---|---:|---:|---:|---:|---:|
| `echo` | 676 | 44.6 | 324.6 ms | 415.4 ms | 942.7 ms |
| `run1` | 345 | 22.2 | 705.8 ms | 881.7 ms | 1,098.8 ms |
| `run5` | 145 | 9.2 | 1,701.8 ms | 2,019.6 ms | 2,181.6 ms |
| `state` | 368 | 24.4 | 588.6 ms | 885.6 ms | 1,274.2 ms |
| `hot` | 86 | 5.1 | 3,033.2 ms | 3,866.8 ms | 4,013.5 ms |
| `call` | 255 | 16.5 | 858.8 ms | 1,285.2 ms | 1,988.5 ms |
| `sleep` (200 ms) | 368 | 24.3 | 615.3 ms | 940.8 ms | 1,238.6 ms |
| `send` | 100 | **111.1** | **133.6 ms** | 160.8 ms | 172.6 ms |

**Comparison against simulated AWS S3 Standard (`bench/s3-model/profiles/s3-standard.json`, PUT p50 26 ms) and simulated AWS S3 Express One Zone (`s3-express.json`, PUT p50 6 ms)** — *simulated store profiles wrapping `memory://` (`--features testkit`, `LOAD_DURATION_S=10`, `LOAD_CONCURRENCY=16`), not live AWS runs:*

| Scenario | Real Tigris `iad` (PUT p50 62 ms) | Simulated S3 Standard (PUT p50 26 ms) | Simulated S3 Express (PUT p50 6 ms) |
|---|---:|---:|---:|
| `echo` (`c=1` sweep) | 6.4 inv/s · p50 151.3 ms | 10.1 inv/s · p50 86.5 ms | **36.8 inv/s** · p50 **26.9 ms** |
| `echo` (`c=64` sweep) | 179.7 inv/s · p50 306.4 ms | 406.3 inv/s · p50 157.3 ms | **1,331.0 inv/s** · p50 **48.3 ms** (p99 66.7 ms) |
| `run1` (`c=16`) | 22.2 inv/s · p50 705.8 ms | 56.7 inv/s · p50 266.5 ms | **262.5 inv/s** · p50 **57.7 ms** |
| `run5` (`c=16`) | 9.2 inv/s · p50 1,701.8 ms | 20.1 inv/s · p50 807.5 ms | **86.2 inv/s** · p50 **182.5 ms** |
| `state` (`c=16`) | 24.4 inv/s · p50 588.6 ms | 40.9 inv/s · p50 364.2 ms | **176.4 inv/s** · p50 **88.8 ms** |
| `hot` (`c=16`) | 5.1 inv/s · p50 3,033.2 ms | 10.0 inv/s · p50 1,549.5 ms | **45.1 inv/s** · p50 **351.2 ms** |
| `call` (`c=16`) | 16.5 inv/s · p50 858.8 ms | 42.3 inv/s · p50 364.1 ms | **171.1 inv/s** · p50 **92.2 ms** |
| `send` (`c=16`) | 111.1 inv/s · p50 133.6 ms | 48.8 inv/s · p50 366.0 ms | **181.5 inv/s** · p50 **87.3 ms** |

*Note on closed-loop client concurrency:* `load.ts` keeps at most `c` calls in flight (`throughput ≈ c / p50` until saturation), so every `c=16` row above (other than `hot`, which serializes on one exclusive key lock) and even the `c=64` Tigris sweep (`p50` flat at 306 ms) is bounded by the client loop on a single partition rather than the server's ceiling. Pushing one partition to saturation with `LOAD_CONCURRENCY=1024 LOAD_MAX_TURNS=1024 LOAD_SWEEP=16,64,128,256,512,1024` on the simulated profiles (0 failures, all checks green):

| `echo` concurrency (1 partition) | Simulated S3 Standard (PUT p50 26 ms) | Simulated S3 Express (PUT p50 6 ms) |
|---:|---:|---:|
| 16 | 92.5 inv/s · p50 166.2 ms | 433.9 inv/s · p50 36.2 ms |
| 64 | 350.2 inv/s · p50 172.3 ms | **1,368.8 inv/s** · p50 **47.9 ms** (p99 60.4 ms) |
| 128 | 704.5 inv/s · p50 178.4 ms | 1,022.4 inv/s · p50 52.5 ms (p99 802 ms) |
| 256 | **1,393.6 inv/s** · p50 **170.6 ms** (p99 380 ms) | 326.1 inv/s · p50 703.3 ms *(burst stall)* |
| 512 | 51.1 inv/s · p50 10,002 ms *(backpressure stall)* | **2,015.4 inv/s** · p50 **210.4 ms** |
| 1024 *(post-drain rerun)* | **1,687.9 inv/s** · p50 628.4 ms | **1,793.4 inv/s** · p50 370.2 ms |

## 2. Calls between ranges

What it measures: the cost of a call whose caller and callee live in different ranges (outbox →
internal HTTP → inbound, two durable writes and a round trip), in both directions at once
(`xcall`), and the shapes that keyless call trees, fan-outs, agent loops and sagas take on a
four-range cluster.

```sh
cargo build --release --bin cairnflow
BINARY=target/release/cairnflow PROFILE=memory OUT=target/bench/interrange \
  bench/interrange/run.sh

# Same on the simulated S3 Standard profile:
cargo build --release -p cairn-server --features testkit --bin cairnflow
BINARY=target/release/cairnflow PROFILE=s3-standard OUT=target/bench/interrange-s3 \
  bench/interrange/run.sh
```

**Reports.** `xcall` p50/p99 at concurrency 1 and 64; `tree`, `fanout`, `agent`,
`saga` completion rates; per store profile.

## 3. Latency versus store latency

What it measures: how commit latency and single-range throughput follow the object store's PUT
latency and the shared WAL's batching window (`--wal-window-ms`). Each point is a fresh node on a
clean store with an injected PUT latency.

```sh
cargo build --release -p cairn-server --features testkit --bin cairnflow
node harness/bench/latency-curve.ts                          # full grid, ~30 minutes
CURVE_PUT_P50=0,20 CURVE_WINDOWS=10 node harness/bench/latency-curve.ts   # two points
node harness/bench/latency-curve-report.ts <the JSONL file named by CURVE_OUT>
```

For a per-stage breakdown of one cross-range call (where the milliseconds go between ingress,
engine, WAL PUT, outbox, peer, and reply), `bench/latency-floor/run.sh` records stage timestamps
with a `--features testkit,probe` build; see the header of that script.

**Reports.** Curve of `send`, `echo`, `run1` latency and single-range throughput
against PUT p50, per window.

## 4. Idle cost in requests

What it measures: object-store requests per hour that an idle cluster makes — session renewals,
owner-record watches, manifest polls, GC and scrubber rounds — and how they grow with ranges and
nodes. This is counted, not timed, so it does not depend on hardware.

```sh
cargo test -p cairn-server --test idle_cost -- --nocapture
```

The tests assert caps per request source, for one node and for clusters of two and three nodes,
and print the measured counts.

**Reports.** Requests per hour per source for one node and for three nodes × 8
ranges, from the test output.

**Measured on Fly.io `iad` (`performance-8x`) + Tigris `iad` (`harness/bench/s3-cost.ts`, real request counters; dollar columns apply published `us-east-1` / Tigris rates to those measured counts — Tigris: $5.00/1M PUT+LIST, $0.50/1M GET; AWS S3 Standard: $5.00/1M PUT+LIST, $0.40/1M GET; AWS S3 Express One Zone: $1.13/1M PUT+LIST, $0.03/1M GET, plus $0.0032/GB on PUT bytes above 512 KiB):**

| Scenario | Shape | Window | Steps | PUT+LIST | GET | WAL PUT | Tigris | AWS S3 Std | AWS S3 Express | Notes |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `idle` | 3 nodes × 8 ranges | 180 s | 0 | 172 | 889 | 0.00 MiB | $18.78/mo | $17.50/mo | **$3.18/mo** | 6.0 req/s total |
| `tenants` (40 bursty) | 3 nodes × 8 ranges | 203 s | 741 | 1,791 | 1,271 | 1.15 MiB | $12.94/1M | $12.77/1M | **$2.78/1M** | 247/247 ok, 0 bad |
| `workflows` (sleep + approval) | 3 nodes × 8 ranges | 133 s | 2,208 | 4,459 | 1,217 | 4.07 MiB | $10.37/1M | $10.32/1M | **$2.30/1M** | 184/184 approved, 0 bad |
| `dense` | 3 nodes × 8 ranges | 93 s | 6,888 | 5,710 | 2,764 | 12.08 MiB | $4.35/1M | $4.31/1M | **$0.95/1M** | 0.83 PUT/step via WAL batching |
| `agent-base` (32 conc) | 1 node × 4 ranges | 66 s | 384 | 285 | 211 | 0.71 MiB | $3.99/1M | $3.93/1M | **$0.86/1M** | Baseline |
| `agent-stream` (50 tok/s SSE) | 1 node × 4 ranges | 65 s | 384 | **263** | 218 | **0.71 MiB** | $3.71/1M | $3.65/1M | **$0.79/1M** | 0 extra PUTs & 0 extra WAL bytes |
| `agent-inline` (10 × 2 MiB) | 1 node × 4 ranges | 66 s | 1,430 | 2,895 | 191 | 1.50 MiB | $10.19/1M | $10.18/1M | $5.00/1M | 130 invocations completed (2.60 GiB PUT) |
| `agent-artifact` (10 × 2 MiB) | 1 node × 4 ranges | 66 s | **3,971** | 5,553 | 465 | **3.84 MiB** | $7.05/1M | $7.04/1M | $5.34/1M | 361 invocations (2.78× throughput), 99.95% kept off WAL (7.22 GiB PUT) |

*(Putting `--wal-store` on a low-latency object store such as S3 Express One Zone while keeping `--main-store` on S3 Standard would capture low WAL latency and ~$0.80–$0.95/1M step WAL request cost without paying S3 Express's $0.11/GB-month storage or >512 KiB per-GB upload fee on large artifacts. Note: S3 Express One Zone figures above are projected from published AWS rates and simulated profiles; live AWS S3 Express directory-bucket verification has not been run yet.)*

## 5. Streams under load

What it measures: end-to-end latency of durable stream records from a handler to a server-sent
events client, and the extra store requests that 256 concurrent SSE clients add, on a four-node
cluster.

```sh
scripts/dev-store/up.sh          # SeaweedFS on localhost:18333 (Docker)
cargo build --release -p cairn-server --bin cairnflow --bin cairn-ctl \
  --features failpoints,testkit --target-dir target/chaos
node harness/bench/agent-sse.ts --out target/bench/sse.jsonl
```

**Setup to state.** Machine, SeaweedFS version.

**Reports.** Record latency p50/p99; store requests per second with and without SSE
clients.

## 6. Query layer

What it measures: latency of the console's read-only SQL questions over invocations on a bucket
with a known number of invocations. See [`bench/query/README.md`](../bench/query/README.md) and
`harness/bench/console-queries.ts`.

**Reports.** Median latency and read units per question.

## 7. Heavy AI agent state and incremental replay

What it measures: (a) a 200-turn chat whose history grows past 8 MiB under a 1 MiB tenant payload
limit (`scripts/chat-long.sh`, testing both `proxy` and `direct` presigned-URL read paths); and
(b) HTTP replay bandwidth and S3 request counts for a 50-step × 100 KiB JSON agent comparing plain
full replay against wire v5 incremental replay + compression and `BIDI_STREAM`
(`harness/bench/cost-matrix.ts`).

```sh
CHAT_LONG_S3_ENDPOINT="$AWS_ENDPOINT" CHAT_LONG_S3_BUCKET="$BUCKET" \
  CAIRNFLOW_BINARY=target/release/cairnflow scripts/chat-long.sh

CM_BINARY=target/tk/release/cairnflow CM_STORE="s3://$BUCKET/cm" \
  CM_NODES=1 CM_PARTITIONS=4 CM_INV=12 CM_CONC=4 CM_STEPS=50 CM_KB=100 \
  CM_PAYLOAD=json CM_DELTA=1 CM_COMPRESSION=1 node harness/bench/cost-matrix.ts
```

**Measured on Fly.io `iad` (`performance-8x`) + Tigris `iad`:**

200-turn × 8.41 MiB history under `max-payload=1 MiB` (4 segments; all reloads at turns 50, 100,
150 and 200 matched SHA-256 `d54eb9e63da88a7c`):

| Read path | Mode | To SDK / turn | Proxied via runtime | Turn p50 | Turn p95 |
|---|---|---:|---:|---:|---:|
| `proxy` (`memory://`) | `BIDI_STREAM` | 170 KiB | 17.1 MiB | 50 ms | 81 ms |
| `proxy` (`memory://`) | `REQUEST_RESPONSE` | 105 KiB | 17.1 MiB | 62 ms | 95 ms |
| `direct` (Tigris presign) | `BIDI_STREAM` | 171 KiB | **0 MiB** | 332 ms | 590 ms |
| `direct` (Tigris presign) | `REQUEST_RESPONSE` | 105 KiB | **0 MiB** | 384 ms | 664 ms |

50-step × 100 KiB JSON agent (12 invocations = 612 durable steps, 1 node × 4 ranges; the compression-only row was measured on `memory://` because HTTP wire bytes to the SDK are store-independent):

| Wire mode | To SDK (replay) | From SDK | Total S3 reqs | Tigris $/1M steps | S3 Express $/1M steps |
|---|---:|---:|---:|---:|---:|
| `REQUEST_RESPONSE` plain, no delta | **1,596.9 MiB** | 62.6 MiB | 631 | $4.63 | $1.04 |
| `REQUEST_RESPONSE` compression only (`delta=0`) | **526.2 MiB** (3.0× less) | 15.7 MiB | — | — | — |
| `REQUEST_RESPONSE` wire v5 (delta + compression) | **20.7 MiB** (**25.4× vs compressed; 77.1× total**) | **15.7 MiB** | **506** | **$3.56** | **$0.80** |
| `BIDI_STREAM` | **0.01 MiB** | 62.6 MiB | 556 | $3.99 | $0.89 |

## Correctness under faults

Throughput is only half of the claim. The chaos harness on a real S3-compatible store (SeaweedFS
locally) kills nodes with `kill -9` at random under load, splits and merges ranges, and arms
failpoints on live processes; its verdict is "no acknowledged invocation lost or run twice". How
to run it is described in [`docs/testing.md`](testing.md) §10.

**Reports.** Duration, kills, splits/merges, acknowledged invocations, lost (must
be 0), duplicated (must be 0), for one documented run.

**Measured on Fly.io `iad` + Tigris `iad`:**

- **10-minute 3-node chaos + 6-tenant noisy-neighbor run** (`CHAOS_DURATION_S=600`, `CHAOS_KILL_EVERY_S=45`, `--tenants 6 --tenant-rates`, 8 ranges):
  - **5,741 acknowledged invocations**, **13 `kill -9`s**, 0 node self-exits → **lost: 0**, **wrong/duplicated: 0**, **anomalies: 0** (31,904 history reads), **0 split-brain** (491 two-leader probe rounds), **`cairn-ctl verify`: 0 findings**.
  - Node RSS: **97–165 MiB**; RAM block cache hit rate: **98.9%** (1,576,810 hits / 17,030 misses); post-load drain: 8 s.
  - **Tenant isolation:** baseline p50 **1,247 ms** / p99 **7,293 ms**; 5 quiet tenants (1,947 calls) p50 **1,250 ms** / p99 **7,233 ms**; 1 noisy tenant (1,022 calls, throttled 619 times with `429`) p50 **5,178 ms** / p99 **45,319 ms**. *(Note: `--auto-split` triggered 0 splits during this 10-minute light run across 8 existing ranges.)*
- **Cross-machine zero-volume failover** (2 × Fly `performance-2x` in `iad`, 4 ranges, `--lease-ttl-ms 6000`, 0 Fly Volumes):
  - 40 durable invocations executed `ctx.run("reserve")` and entered `ctx.sleep(8000)` across both machines; `node-a` (leading ranges 0–1) was destroyed mid-flight with `fly machine destroy --force`, followed by 20 post-failover invocations sent to `node-b`.
  - **Failover RTO:** **1,625 ms (1.63 s)** until `node-b` led all 4 ranges; **drain after kill:** **5,202 ms**; **60 / 60 completed**, **0 lost**, **0 duplicate side effects** (120/120 side effects executed exactly once).
