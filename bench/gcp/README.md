# Google Cloud Storage (`gs://`) Benchmark Playbook

End-to-end guide to verify `s3_store_contract` (`S3-1`–`S3-5`) and run Cairnflow's published
benchmark suite (`docs/benchmarks.md`) on Google Cloud using a $300 credit / trial account.

## Budget estimate (out of $300 credit)

| Resource | Spec | Duration | Est. cost |
|---|---|---|---:|
| Main benchmark VM | 1 × `c3-standard-8` (or `n2-standard-8`, 8 vCPU / 32 GiB) | ~3 h | ~$1.20 |
| Failover VMs (2-VM test) | 2 × `n2-standard-2` (2 vCPU / 8 GiB, 0 extra disks) | ~1 h | ~$0.20 |
| GCS Standard operations | ~500k Class A (PUT/LIST) + ~500k Class B (GET) | one run | ~$2.70 |
| GCS temporary storage | < 20 GiB deleted right after run | < 1 day | <$0.05 |
| **Total (full suite + 10 min chaos + failover)** | | | **~$4–$6** |

> **GCP $300 Free Trial quota note:** Unupgraded Free Trial accounts cap total vCPUs at **8 vCPUs**
> (and sometimes restrict `c3-*` families). Use `n2-standard-8` (or `e2-standard-8`) for the main
> run, delete it before spinning up the 2 × `n2-standard-2` failover VMs, or upgrade the billing
> account (your remaining $300 credit still applies first).

---

## 1. Provision buckets, service account, and VM

Run from your workstation (or Google Cloud Shell):

```sh
export PROJECT_ID="<your-gcp-project-id>"
export REGION="us-central1"
export ZONE="us-central1-a"
export BUCKET="cairnflow-bench-${PROJECT_ID}"
export VER_BUCKET="cairnflow-bench-ver-${PROJECT_ID}"
export SA_NAME="cairnflow-bench"
export SA_EMAIL="${SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"

gcloud config set project "$PROJECT_ID"
gcloud services enable compute.googleapis.com storage.googleapis.com iamcredentials.googleapis.com

# 1) Single-region buckets (co-located with the VM for lowest latency & strong consistency).
gcloud storage buckets create "gs://${BUCKET}" \
  --location="$REGION" --default-storage-class=STANDARD --uniform-bucket-level-access
gcloud storage buckets create "gs://${VER_BUCKET}" \
  --location="$REGION" --default-storage-class=STANDARD --uniform-bucket-level-access
gcloud storage buckets update "gs://${VER_BUCKET}" --versioning

# 2) Dedicated service account with bucket access + self-signing for V4 signed URLs (`chat-long`).
gcloud iam service-accounts create "$SA_NAME" --display-name="Cairnflow Benchmark"
gcloud storage buckets add-iam-policy-binding "gs://${BUCKET}" \
  --member="serviceAccount:${SA_EMAIL}" --role="roles/storage.objectAdmin"
gcloud storage buckets add-iam-policy-binding "gs://${VER_BUCKET}" \
  --member="serviceAccount:${SA_EMAIL}" --role="roles/storage.objectAdmin"
gcloud iam service-accounts add-iam-policy-binding "$SA_EMAIL" \
  --member="serviceAccount:${SA_EMAIL}" --role="roles/iam.serviceAccountTokenCreator"

# 3) Main benchmark VM (no extra data disks; all state lives in GCS).
#    Swap machine-type to c3-standard-8 if available in your quota.
gcloud compute instances create cairn-bench \
  --zone="$ZONE" \
  --machine-type=n2-standard-8 \
  --image-family=ubuntu-2404-lts-amd64 --image-project=ubuntu-os-cloud \
  --boot-disk-size=50GB --boot-disk-type=pd-ssd \
  --service-account="$SA_EMAIL" \
  --scopes=https://www.googleapis.com/auth/cloud-platform
```

---

## 2. Bootstrap the VM

SSH into `cairn-bench`:

```sh
gcloud compute ssh cairn-bench --zone="$ZONE"
```

Install Rust, `protoc`, Node 22+, and clone Cairnflow:

```sh
sudo apt-get update && sudo apt-get install -y build-essential pkg-config protobuf-compiler curl git jq
curl https://sh.rustup.rs -sSf | sh -s -- -y
source "$HOME/.cargo/env"

# Node 22+ (native TypeScript stripping for harness/*.ts)
curl -fsSL https://deb.nodesource.com/setup_22.x | sudo -E bash -
sudo apt-get install -y nodejs

git clone --recurse-submodules https://github.com/cairnflowdev/cairnflow.git
cd cairnflow
# (Or copy your local branch with `gs://` support before running.)
(cd sdk/typescript && npm ci)
(cd harness && npm ci)
```

> **Optional — local V4 signing for `chat-long.sh`:** On GCE without a key file, `object_store::gcp`
> calls IAM `signBlob` (1 extra RPC per signed URL, requires `iamcredentials.googleapis.com` +
> `roles/iam.serviceAccountTokenCreator` above). To benchmark pure local V4 URL signing (0 RPCs,
> matching static S3 keys), generate a temporary JSON key on the VM and delete it during teardown:
> ```sh
> gcloud iam service-accounts keys create /tmp/bench-sa.json --iam-account="$SA_EMAIL"
> export GOOGLE_APPLICATION_CREDENTIALS=/tmp/bench-sa.json
> ```

---

## 3. Run the benchmark suite

```sh
export GCS_BUCKET="cairnflow-bench-${PROJECT_ID}"
export GCS_VERSIONED_BUCKET="cairnflow-bench-ver-${PROJECT_ID}"

# Full suite (~40-50 minutes): floor -> contract -> load -> cost -> matrix -> chat -> 10m chaos
bench/gcp/run.sh

# Or run stages selectively:
ONLY="floor contract" bench/gcp/run.sh
ONLY="load cost matrix chat" WAL_ATOMIC_PUT=true bench/gcp/run.sh
ONLY="chaos" WAL_ATOMIC_PUT=true CHAOS_DURATION_S=600 bench/gcp/run.sh
```

What to inspect after `contract`:
- `S3-1`: 1,000 consistency rounds → must be **0 mismatches**
- `S3-2`: 32 MiB single-PUT & multipart, 12 `kill -9`s each → must be **0 torn, 0 lost after DONE**
  (passing S3-2 is the prerequisite to adding GCS to Cairnflow's verified `atomic_put` store list)
- `S3-3`: 11/11 conditional PUT checks on both ordinary and versioned buckets
- `S3-4`: `last_modified` skew vs VM clock (also confirms GCS `Date` header tracking)
- `S3-5`: 200 conditional GET (`If-None-Match`) rounds across two clients → **0 stale 304s**

---

## 4. Cross-VM zero-disk failover test (optional)

Matches the Fly.io 2-machine failover benchmark in `docs/benchmarks.md`:

```sh
# Create two small VMs in the same zone (no extra volumes) and allow internal TCP 8080-8081:
gcloud compute firewall-rules create cairn-bench-internal \
  --allow=tcp:8080-8081 --source-tags=cairn-node --target-tags=cairn-node

for name in cairn-node-a cairn-node-b; do
  gcloud compute instances create "$name" \
    --zone="$ZONE" --machine-type=n2-standard-2 --tags=cairn-node \
    --image-family=ubuntu-2404-lts-amd64 --image-project=ubuntu-os-cloud \
    --service-account="$SA_EMAIL" --scopes=https://www.googleapis.com/auth/cloud-platform
done
```

Copy `target/release/cairnflow` to both VMs and start each node pointing at the same GCS prefix
(`--main-store gs://${BUCKET}/failover --partitions 4 --lease-ttl-ms 6000 --wal-atomic-put true --host <internal-ip>`),
dispatch in-flight `ctx.sleep(8000)` invocations, then hard-stop `cairn-node-a` with
`gcloud compute instances stop cairn-node-a --zone="$ZONE" --discard-local-ssd` (or `kill -9`) and
measure failover RTO until `cairn-node-b` leads all 4 ranges via `/cluster`.

---

## 5. Teardown (stop burning credit immediately)

```sh
gcloud compute instances delete cairn-bench cairn-node-a cairn-node-b --zone="$ZONE" --quiet || true
gcloud compute firewall-rules delete cairn-bench-internal --quiet || true
gcloud storage rm --recursive --quiet "gs://${BUCKET}/**" || true
gcloud storage rm --recursive --quiet "gs://${VER_BUCKET}/**" || true
gcloud storage buckets delete "gs://${BUCKET}" "gs://${VER_BUCKET}" --quiet || true
# Delete any temporary SA key created in step 2:
rm -f /tmp/bench-sa.json
```
