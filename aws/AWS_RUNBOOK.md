# Nexthink Engage / Spark — AWS Same-Region Burst & Presenter Runbook

> **Audience:** Solutions Architects & Presenters running the **2-Hour Technical Feasibility Workshop (TFW)** for **Sushant** (Engage Eng Lead), **Mark Lough** (PM), **Nime** (Staff/Principal Eng), and **Philip** (ClickHouse Expert).
> **Goal:** Run the **1-Click Presenter Web UI** and **300,000 writes/min (5,000 writes/sec)** concurrent read/write burst test from an AWS EC2 instance in the **exact same AWS region** as your MongoDB Atlas cluster, paired live with the **MongoDB Atlas Real-Time Performance Panel**.

---

## 1. Why Same-Region EC2 Placement Matters

Running a 5,000 writes/sec + 1,000 reads/sec benchmark from a laptop over home/corporate Wi-Fi measures **WAN round-trip latency (~30–120 ms)** rather than MongoDB Atlas performance.

- **Same-Region Requirement:** Deploy the demo EC2 host in the **same AWS region** as your Atlas cluster (default: `eu-west-1` — Ireland). Intra-region network RTT is `< 1–2 ms`, matching Nexthink's 13 single-region AWS cells.
- **Right-Sized Burst Host (`c6i.2xlarge`):** 8 vCPUs / 16 GB RAM provides sufficient PyMongo connection pool headroom (`16 writer_workers + 12 reader_workers`, `maxPoolSize=150`) and TLS encryption CPU without client-side GIL/socket bottlenecks.
- **Target Atlas Tiers:**
  - **M40 (`Relaxed Bulk`):** 1,500–2,500 writes/sec (2–5 min wave) while holding `< 200 ms p95` list and `< 100 ms p95` detail reads.
  - **M50 / M60 (`Flagship Strict`):** 5,000 writes/sec (300k writes/min) with `w: majority` while holding `< 200 ms p95` list and `< 100 ms p95` detail reads.

---

## 2. Prerequisites

1. **Local Tools:** `terraform >= 1.5`, `aws` CLI (authenticated via `aws configure` / SSO), `docker`, `ssh` / `scp`, `tar`.
2. **MongoDB Atlas Cluster:** M40, M50, or M60 replica set in your target AWS region (e.g., `eu-west-1`) with a database user (`readWrite` on `engage_campaigns_demo` or `atlasAdmin`).
3. **EC2 Key Pair (optional but recommended for `launch.sh` SCP upload):** Create or reuse an EC2 key pair in your target region (`aws ec2 create-key-pair ...`).
4. **Your Current Public IP:** Run `curl -s https://checkip.amazonaws.com` to get `<YOUR_IP>/32`.

---

## 3. Configure `.env` and `terraform.tfvars` (Zero Hardcoded Secrets)

### 3.1 Configure `demo/.env`
Copy `demo/.env.example` to `demo/.env` (gitignored) and set your Atlas connection string:

```bash
cp demo/.env.example demo/.env
```

```dotenv
# demo/.env (never commit this file!)
MONGODB_URI=mongodb+srv://<ATLAS_USER>:<ATLAS_PASSWORD>@<CLUSTER_HOST>/?retryWrites=true&w=majority&appName=nexthink-engage-demo
DEMO_DB=engage_campaigns_demo
```

> **Security Note:** The demo application masks `MONGODB_URI` credentials in `/api/overview`, `/api/health`, logs, and the Web UI. Never expose raw passwords during screen sharing.

### 3.2 Configure `demo/aws/terraform/terraform.tfvars`
```bash
cp demo/aws/terraform/terraform.tfvars.example demo/aws/terraform/terraform.tfvars
```

Edit `demo/aws/terraform/terraform.tfvars`:
```hcl
aws_region    = "eu-west-1"          # MUST match your MongoDB Atlas cluster region
instance_type = "c6i.2xlarge"
allowed_cidr  = "203.0.113.10/32"    # Replace with your actual public IP /32 (never 0.0.0.0/0)
key_name      = "my-eu-west-1-key"   # EC2 Key Pair name in aws_region
enable_ssh    = true
vpc_id        = ""                   # Leave empty to create an isolated demo VPC, or specify existing VPC/subnet
subnet_id     = ""
project_name  = "nexthink-engage-demo"
```

---

## 4. Validate Offline First (`--dry-run`)

Before provisioning anything in AWS, run the zero-credential validation suite:

```bash
bash demo/aws/launch.sh --dry-run
```

This verifies:
- Shell syntax (`bash -n`) on `launch.sh`, `teardown.sh`, `user_data.sh`
- Docker Compose schemas (`docker-compose.yml` and `docker-compose.aws.yml`)
- Terraform formatting (`terraform fmt -check -recursive`)
- Terraform syntax & provider config (`terraform init -backend=false` + `terraform validate`)

---

## 5. Launch the AWS Host & Deploy the Container

```bash
bash demo/aws/launch.sh --ssh-key ~/.ssh/my-eu-west-1-key.pem
```

`launch.sh` will:
1. Run `terraform apply` (creates isolated VPC/subnet/IGW if `vpc_id == ""`, Security Group restricted to `allowed_cidr` on TCP `8080` + `22` with egress on DNS `53`, HTTPS `443`, and Atlas `27017`, plus Amazon Linux 2023 EC2 instance with `user_data.sh`).
2. Wait for SSH and Docker Compose v2 readiness on the EC2 host.
3. Package `demo/` + `demo/.env` and copy to `/opt/nexthink-demo/`.
4. Start `docker compose -f docker-compose.aws.yml up -d --build` on port `8080`.
5. Print your **Presenter URL** (`http://<EC2_PUBLIC_IP>:8080`) and **Atlas IP Allowlist CIDR** (`<EC2_PUBLIC_IP>/32`).

---

## 6. Atlas Network Connectivity Options

Choose one of the following (in order of speed for a workshop vs. production standard):

| Option | Best For | Setup Steps |
| :--- | :--- | :--- |
| **A. Atlas IP Access List (`/32`)** | **Fastest TFW setup (< 1 min)** | In Atlas UI → **Network Access → Add IP Address** → paste `atlas_ip_allowlist_cidr` (`<EC2_PUBLIC_IP>/32`) from `launch.sh` output (set temporary expiration, e.g., 24 hours). |
| **B. AWS VPC Peering** | Existing VPC rehearsal | Pass `vpc_id` and `subnet_id` of your peered VPC in `terraform.tfvars`; ensure Atlas CIDR is routed in the VPC route table. |
| **C. AWS PrivateLink (Recommended Prod)** | **Nexthink's 13 AWS cells** | Connect your VPC endpoint to Atlas PrivateLink service and use the PrivateLink `mongodb+srv://...` connection string in `demo/.env`. Keeps all traffic off the public internet across strict regional cells. |

---

## 7. Seed 250k Base Documents & Run the 5,000 Writes/Sec Burst Test

### 7.1 Seed the 250k Dataset
1. Open the Presenter Web UI (`http://<EC2_PUBLIC_IP>:8080`).
2. In the **1. Overview & Seeder** tab, click **"Seed 250k (Full Scale)"** (or **"Drop & Reseed 250k"** to wipe and reseed cleanly), or run via SSH for CLI output:
   ```bash
   ssh -i ~/.ssh/my-eu-west-1-key.pem ec2-user@<EC2_PUBLIC_IP> \
     "cd /opt/nexthink-demo && docker compose -f docker-compose.aws.yml exec -T demo-app python seed.py --count 250000 --drop --json"
   ```
3. Verify the Overview panel shows:
   - `user_campaigns`: `~250,000` docs
   - `campaign_definitions`: `120+` docs
   - `user_hydration`: `5,000+` docs
   - Indexes: `idx_poc_with_state`, `idx_esr_recommended`, `idx_dynamic_ttl`, `idx_hydrating_leases`
   - Connection badge: **`Atlas`** (masked URI, zero credentials shown).

### 7.2 Execute the Scaled Burst Test (`300k writes @ 5,000 w/s`)
In the Presenter Web UI → **3. 5,000 w/s Burst & SLA Lab** tab:
1. Run **`Atlas M40 Relaxed`** (`150,000` writes @ `2,000 w/s`, `batch_size=500`, `writer_workers=12`, `reader_workers=8`) first if showcasing the non-flagship cell envelope.
2. Then click **`Atlas M50/M60 300k @ 5k w/s`** (`300,000` writes @ `5,000 w/s`, `batch_size=1000`, `writer_workers=16`, `reader_workers=12`, `w: majority`) to run the flagship 60-second urgent campaign wave concurrently with inbox list (`70%`) and detail (`30%`) reads.
3. Click **"Cleanup Burst Docs"** after the run to delete `tenant_burst` documents before the next rehearsal.

---

## 8. Pairing the Presenter Web UI with the Atlas Real-Time Performance Panel

For maximum impact during the workshop, share a **split-screen** (or dual-tab) view:

| Left Screen: Presenter Web UI (`:8080`) | Right Screen: MongoDB Atlas → **Metrics → Real-Time** | What to Point Out Live |
| :--- | :--- | :--- |
| **Live `writes/sec` gauge & throughput chart** (`~5,000 w/s` sustained) | **Opcounters (`insert` / `update` / `query`)** | Atlas opcounters track the exact `bulkWrite` upsert surge (`5k/s`) + concurrent `1k/s` reads in real time. |
| **Inbox List `p50 / p95 / p99` vs `< 200 ms` SLA** | **Query Execution Time / Operation Execution Times** | Even under 300k/min `w: majority` replication, `idx_esr_recommended` keeps list `p95` well under `< 200 ms`. |
| **Detail Read `p50 / p95 / p99` vs `< 100 ms` SLA** | **Query Targeting (`Scanned Objects / Returned`)** | Point `_id` lookups + ESR inbox scans stay near `1.0` scanned-to-returned ratio (zero `COLLSCAN` or `SORT` spills). |
| **Zero Errors (`error_count = 0`) + Duplicate Ratio `15%`** | **Normalized System CPU & WiredTiger Cache** | `bulkWrite(..., ordered=False)` with pipeline CRDTs absorbs 15% Kafka replays with **0 `E11000` errors**, bounded CPU, and steady WiredTiger dirty % below eviction panic thresholds. |

---

## 9. Workshop Talk Track (5–7 Minutes Live Demo Flow)

1. **Minute 0:00–1:00 — Frame the Scale & Context (All):**
   - Point to the Overview bar (`250,000` operational docs across `user_campaigns`, `campaign_definitions`, `user_hydration`, connected to same-region Atlas).
   - *"This isn't a toy dataset—we've seeded 1-year operational working sets including 600-doc power users and lazy hydration records, matching your 13-cell AWS architecture."*
2. **Minute 1:00–2:30 — De-Risk Day-1 Schema & Indexing (Sushant, Nime):**
   - Run **Scenario 1 (ESR Index A/B)**: Show `idx_poc_with_state` forcing `SORT` / `SORT_MERGE` vs. `idx_esr_recommended` executing a pure `IXSCAN` with bounded `totalDocsExamined` and zero index churn on `state` transitions.
   - Run **Scenario 2 (Stateless Base64 Paging)** & **Scenario 3 (CRDT Bulk Upserts)**: Prove `0` duplicates on live mid-scroll inserts and `0` `E11000` errors with monotonic `answerStatus` (`FULL` never downgraded to `PARTIAL`).
3. **Minute 2:30–4:00 — ClickHouse Boundary, TTL & Dual-Lane UX (Philip, Mark Lough):**
   - Run **Scenario 5 (Lazy Hydration & Backfill Race)**: Batched `$in` + positive-only LRU cuts 1,000 lookups to `1` query, and `HYDRATING` + CRDT ensures slower ClickHouse backfills never overwrite live Kafka answers.
   - Run **Scenario 6 (Dynamic TTL + Late-Event Guard)** & **Scenario 7 (Dual-Lane `POST /answers`)**: Show ~12x storage savings for 30d alerts vs 365d surveys, `410`/hidden expired docs during the 24h TTL jitter window, and immediate Read-Your-Own-Writes on `POST /answers` even while bulk fan-out is draining.
4. **Minute 4:00–6:30 — Live 5,000 Writes/Sec Atlas Burst + Performance Panel (Sushant, Nime, Philip):**
   - Switch to **3. 5,000 w/s Burst & SLA Lab**, launch **`Atlas M50/M60 300k @ 5k w/s`**, and bring up the **Atlas Real-Time Performance Panel** side-by-side.
   - Narrate live: *"We're pushing 300,000 conditional CRDT upserts at 5,000 writes/sec with `w: majority` and 15% duplicate Kafka replays—while concurrently pounding inbox list and detail reads. Watch Atlas opcounters spike while `p95` stays green under 200 ms and 100 ms."*
   - Briefly show **Scenario 8 (1-Yr Working Set & Architecture Matrix)** to summarize why MongoDB complements ClickHouse (mutable operational serving vs. 8-year OLAP) and beats DynamoDB on conditional batch upserts and single-index keyset queries.
5. **Minute 6:30–7:00 — Wrap-Up & 13-Cell Sizing Decision:**
   - Summarize the concrete lever for the 13 cells: **M50/M60** where `< 60s` 5k w/s urgent fan-out is strict, and **M40** where bulk fan-out can relax to 2–5 minutes while interactive answers stay `< 2s` via the fast lane.

---

## 10. Teardown & Cleanup

Always destroy temporary AWS resources and clean up Atlas network rules after the workshop:

```bash
bash demo/aws/teardown.sh --auto-approve
```

Then:
1. Remove the temporary `<EC2_PUBLIC_IP>/32` entry from **MongoDB Atlas → Network Access**.
2. Delete `demo/.env` or rotate temporary workshop database user credentials if shared with presenters.
