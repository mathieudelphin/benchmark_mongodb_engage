# Nexthink Engage / Spark — MongoDB Atlas Workshop Demo

Interactive benchmark and architecture proof application for the **Nexthink Engage / Spark Technical Feasibility Workshop** (Burst & SLA Limits, ESR Index RAM, Safe Batched Upserts, and 1-Year Sizing).

- **Architecture & Critique Rationale:** [`CRITIQUE_AND_DESIGN.md`](./CRITIQUE_AND_DESIGN.md)
- **AWS Same-Region Burst Runbook:** [`aws/AWS_RUNBOOK.md`](./aws/AWS_RUNBOOK.md)

---

## 1. Install Dependencies

From the `demo/` directory:

```bash
cd demo
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

---

## 2. Configure Your MongoDB Connection (`demo/.env`)

Copy `.env.example` to `.env` (never commit `.env` to Git):

```bash
cp .env.example .env
```

Open `demo/.env` and set `MONGODB_URI` to your MongoDB Atlas cluster (or local MongoDB):

```env
MONGODB_URI=mongodb+srv://<username>:<password>@<cluster-host>/?retryWrites=true&w=majority
DEMO_DB=engage_campaigns_demo
DEMO_PORT=8085
```

> **Tip:** If you update `demo/.env` while the app is running (for example, when scaling between Atlas M30, M40, and M50), click **Test Connection** in the top bar (or on **Tab 4 · Cluster & Seeder**) to reload `.env` and verify live ping latency without restarting the server.

---

## 3. Start & Manage the App with `Makefile`

All commands run from the `demo/` directory (default URL: **`http://127.0.0.1:8085`**):

```bash
make help      # Show all available commands
make start     # Start the FastAPI demo server in the background (port 8085)
make status    # Check if the server is running
make logs      # Tail live server logs (.demo.log)
make restart   # Restart the server
make stop      # Stop the running server
make test      # Run the pytest validation suite
```

To use a custom port:

```bash
make start PORT=8090
```

Once started, open **`http://127.0.0.1:8085`** in your browser.

---

## 4. Seed Data & Run the Workshop Demo

1. Go to **Tab 4 (`4. Cluster & Seeder`)**, click **Test Connection**, and click **Seed 250k (Full Scale)** (or **Seed 25k (Quick)** for a fast test).
2. Walk through the UI tabs:
   - **Tab 1 (`1. Benchmark Scope`):** Explains the concurrent write/read workload, live `user_campaigns` indexes, and sample BSON document.
   - **Tab 2 (`2. Live Benchmark`):** Run **Paced Wave (2k w/s)**, **Urgent Stress (5k w/s)**, or **Database Limit (12k w/s)** against your Atlas cluster while concurrent inbox/detail reads measure raw & RTT-adjusted p95 latency.
   - **Tab 3 (`3. Core Proofs`):** 1-click A/B proofs for ESR Index Design (RAM & `SORT_MERGE`), Safe Batched Upserts (`E11000` vs. Key-Only Pipeline), and 1-Year Inbox Latency.
   - **Tab 5 (`5. Recorded Results`):** Persistent history (`benchmark_results.json`) with duration, throughput, p95 latencies, Markdown slide copy, and CSV export.
   - **Tab 6 (`6. Sizing & Recap`):** Lab benchmark recap and 6-month / 1-year growth projections.

---

## 5. Optional: Local MongoDB & CLI Mode

If you want a local MongoDB replica set instead of Atlas:

```bash
bash scripts/local_mongo.sh start
bash scripts/local_mongo.sh status
```

Run scenarios or bursts directly from the CLI:

```bash
.venv/bin/python run_cli.py --all
.venv/bin/python run_cli.py --scenario 1
.venv/bin/python run_cli.py --burst --total-writes 150000 --rate 2000
```

---

## 6. AWS Same-Region Deployment (EC2)

To eliminate home/laptop WAN latency during high-rate benchmarks, deploy onto an EC2 instance in the same AWS region as Atlas:

```bash
# Offline validation
bash aws/launch.sh --dry-run

# Live deployment (after configuring demo/.env and demo/aws/terraform/terraform.tfvars)
bash aws/launch.sh
```

See [`aws/AWS_RUNBOOK.md`](./aws/AWS_RUNBOOK.md) for VPC Peering / PrivateLink / IP allowlist details.
