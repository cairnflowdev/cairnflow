#!/usr/bin/env bash
# Copyright (c) The Cairnflow Authors
# SPDX-License-Identifier: BUSL-1.1
# End-to-end Google Cloud Storage (`gs://`) verification & benchmark suite.
#
# Runs the same measurement sequence published in `docs/benchmarks.md` against a
# co-located single-region GCS bucket, saving raw logs and JSONL results under
# `$OUT` and cleaning up its temporary GCS prefix on exit.
#
# Required:
#   GCS_BUCKET=<single-region-bucket>
#
# Optional:
#   GCS_VERSIONED_BUCKET=<versioned-bucket>   # enables S3-3 versioning check
#   OUT=target/bench/gcp-<timestamp>          # output directory
#   ONLY="floor contract load cost matrix chat chaos"
#   WAL_ATOMIC_PUT=true                       # set after S3-2 passes (default: false before contract, true after S3-2 passes)
#   GCP_BENCH_KEEP=1                          # skip GCS prefix cleanup on exit
#   LOAD_DURATION_S=15                        # per-scenario duration for load.ts
#   CHAOS_DURATION_S=600                      # chaos run duration (seconds)
#
# Usage:
#   GCS_BUCKET=cairn-bench-usc1 GCS_VERSIONED_BUCKET=cairn-bench-usc1-ver bench/gcp/run.sh
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
: "${GCS_BUCKET:?set GCS_BUCKET=<single-region-gcs-bucket>}"

RUN_ID="gcp-bench-$(date +%Y%m%d-%H%M%S)-$$"
OUT="${OUT:-$ROOT/target/bench/$RUN_ID}"
ONLY="${ONLY:-floor contract load cost matrix chat chaos}"
LOAD_DURATION_S="${LOAD_DURATION_S:-15}"
CHAOS_DURATION_S="${CHAOS_DURATION_S:-600}"
BASE_URI="gs://${GCS_BUCKET#gs://}/$RUN_ID"

mkdir -p "$OUT"

cleanup() {
  if [ "${GCP_BENCH_KEEP:-0}" = 1 ]; then
    echo "gcp-bench: keeping $BASE_URI (GCP_BENCH_KEEP=1)"
    return
  fi
  if command -v gcloud >/dev/null 2>&1; then
    echo "gcp-bench: cleaning up $BASE_URI/**"
    gcloud storage rm --recursive --quiet "$BASE_URI/**" 2>/dev/null || true
  fi
}
trap cleanup EXIT

want() {
  [[ " $ONLY " == *" $1 "* ]]
}

# Record hardware, OS, commit, and bucket metadata for reproducibility.
{
  echo "=== Cairnflow GCP Benchmark Environment ==="
  date -u +"utc: %Y-%m-%dT%H:%M:%SZ"
  echo "commit: $(git -C "$ROOT" rev-parse --short HEAD 2>/dev/null || echo unknown)"
  echo "branch: $(git -C "$ROOT" rev-parse --abbrev-ref HEAD 2>/dev/null || echo unknown)"
  echo "uname: $(uname -a)"
  echo "cpus: $(nproc)"
  echo "cpu_model: $(grep -m1 'model name' /proc/cpuinfo 2>/dev/null || true)"
  echo "mem: $(free -h | awk '/^Mem:/ {print $2}')"
  echo "node: $(node --version)"
  echo "rustc: $(rustc --version)"
  echo "base_uri: $BASE_URI"
  if command -v gcloud >/dev/null 2>&1; then
    gcloud storage buckets describe "gs://${GCS_BUCKET#gs://}" --format="yaml(name,location,locationType,storageClass,versioning)" 2>/dev/null || true
  fi
} | tee "$OUT/env.txt"

echo "▸ Building release binaries (pure release + testkit/failpoints)"
cargo build --manifest-path "$ROOT/Cargo.toml" --release --bin cairnflow --bin cairn-ctl
cargo build --manifest-path "$ROOT/Cargo.toml" --release -p cairn-server \
  --bin cairnflow --bin cairn-ctl \
  --features testkit,failpoints --target-dir "$ROOT/target/tk"

PURE_BIN="$ROOT/target/release/cairnflow"
TK_BIN="$ROOT/target/tk/release/cairnflow"
TK_CTL="$ROOT/target/tk/release/cairn-ctl"
echo "binary: $("$PURE_BIN" --version)" | tee -a "$OUT/env.txt"

if want floor; then
  echo "▸ [1/7] Raw GCS latency floor"
  node "$ROOT/bench/gcp/latency-floor.ts" "$BASE_URI/floor" | tee "$OUT/latency-floor.log"
fi

ATOMIC_FLAG=""
if [ "${WAL_ATOMIC_PUT:-}" = "true" ]; then
  ATOMIC_FLAG="--wal-atomic-put true"
fi

if want contract; then
  echo "▸ [2/7] Store contract S3-1..S3-5 on GCS"
  VER_ENV=()
  if [ -n "${GCS_VERSIONED_BUCKET:-}" ]; then
    VER_ENV=("CAIRNFLOW_STORE_CONTRACT_VERSIONED_URI=gs://${GCS_VERSIONED_BUCKET#gs://}/$RUN_ID/contract-ver")
  fi
  env \
    "CAIRNFLOW_STORE_CONTRACT_URI=$BASE_URI/contract" \
    "${VER_ENV[@]}" \
    cargo test --manifest-path "$ROOT/Cargo.toml" --release -p cairn-store \
      --test s3_store_contract -- --ignored --nocapture --test-threads 1 \
      2>&1 | tee "$OUT/store-contract.log"
  # S3-2 passed on this bucket — safe to enable atomic_put for subsequent benchmark runs unless overridden.
  if [ -z "${WAL_ATOMIC_PUT:-}" ]; then
    ATOMIC_FLAG="--wal-atomic-put true"
    echo "gcp-bench: S3-2 passed; using $ATOMIC_FLAG for subsequent benchmark runs"
  fi
fi

if want load; then
  echo "▸ [3/7] Single-range load.ts (BIDI_STREAM + saturation sweep + REQUEST_RESPONSE)"
  LOAD_BINARY="$PURE_BIN" \
  LOAD_DURATION_S="$LOAD_DURATION_S" \
  LOAD_CONCURRENCY=16 \
  LOAD_SWEEP=1,4,16,64 \
  LOAD_ARGS="--main-store $BASE_URI/load-bidi $ATOMIC_FLAG" \
    node "$ROOT/harness/bench/load.ts" 2>&1 | tee "$OUT/load-bidi.log"

  LOAD_BINARY="$PURE_BIN" \
  LOAD_DURATION_S=10 \
  LOAD_SCENARIOS=echo \
  LOAD_CONCURRENCY=256 \
  LOAD_MAX_TURNS=512 \
  LOAD_SWEEP=16,64,128,256,512 \
  LOAD_ARGS="--main-store $BASE_URI/load-sat $ATOMIC_FLAG" \
    node "$ROOT/harness/bench/load.ts" 2>&1 | tee "$OUT/load-saturation.log"

  LOAD_BINARY="$PURE_BIN" \
  LOAD_SDK_MODE=REQUEST_RESPONSE \
  LOAD_DURATION_S="$LOAD_DURATION_S" \
  LOAD_CONCURRENCY=16 \
  LOAD_SWEEP=1,4,16,64 \
  LOAD_ARGS="--main-store $BASE_URI/load-rr $ATOMIC_FLAG" \
    node "$ROOT/harness/bench/load.ts" 2>&1 | tee "$OUT/load-rr.log"
fi

if want cost; then
  echo "▸ [4/7] Request-count & cost suite (s3-cost.ts)"
  COST_BINARY="$TK_BIN" \
  COST_CTL="$TK_CTL" \
  COST_STORE_URI="$BASE_URI/cost" \
  COST_NODE_ARGS="$ATOMIC_FLAG" \
  COST_IDLE_S=180 \
  COST_TENANTS_S=180 \
  COST_WF_S=120 \
  COST_DENSE_S=90 \
  COST_AGENT_S=60 \
    node "$ROOT/harness/bench/s3-cost.ts" \
      --scenarios idle,tenants,workflows,dense,agent-base,agent-stream,agent-inline,agent-artifact \
      --out "$OUT/s3-cost.jsonl" 2>&1 | tee "$OUT/s3-cost.log"
fi

if want matrix; then
  echo "▸ [5/7] Heavy AI agent incremental replay matrix (cost-matrix.ts)"
  CM_BINARY="$TK_BIN" \
  CM_STORE="$BASE_URI/cost-matrix" \
  CM_NODES=1 \
  CM_PARTITIONS=4 \
  CM_INV=12 \
  CM_CONC=4 \
  CM_STEPS=50 \
  CM_KB=100 \
  CM_PAYLOAD=json \
    node "$ROOT/harness/bench/cost-matrix.ts" 2>&1 | tee "$OUT/cost-matrix.log"
fi

if want chat; then
  echo "▸ [6/7] 200-turn × 8 MiB segmented state (chat-long.sh, proxy + direct GCS V4 signed URL)"
  CAIRNFLOW_BINARY="$PURE_BIN" \
  CHAT_LONG_STORE_URI="$BASE_URI/chat-long" \
  CAIRNFLOW_CHAT_LONG_EXTRA_ARGS="$ATOMIC_FLAG" \
    "$ROOT/scripts/chat-long.sh" 2>&1 | tee "$OUT/chat-long.log"
fi

if want chaos; then
  echo "▸ [7/7] 3-node chaos + 6-tenant noisy-neighbor (${CHAOS_DURATION_S}s)"
  CHAOS_BINARY="$TK_BIN" \
  CHAOS_CTL="$TK_CTL" \
  CHAOS_STORE_URI="$BASE_URI/chaos" \
  CHAOS_DURATION_S="$CHAOS_DURATION_S" \
  CHAOS_KILL_EVERY_S=45 \
    node "$ROOT/harness/chaos/chaos.ts" \
      --tenants 6 --tenant-rates 2>&1 | tee "$OUT/chaos.log"
fi

echo "✓ GCP benchmark suite finished — results saved in $OUT"
