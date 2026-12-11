# Critique & Design Rationale: Upgrading the Nexthink Engage / Spark MongoDB Atlas Workshop Demo

**Target Event:** 2-Hour Technical Feasibility Workshop (Dec 9–10, 2026)  
**Primary Audience:**  
- **Sushant** (Engage Team Lead) — owns `< 200 ms` latency SLAs, batched burst ingestion, and Day-1 schema/index decisions.  
- **Mark Lough** (Product Manager) — owns Spark employee UX, Read-Your-Own-Writes on `POST /answers`, campaign expiration fidelity (`410 Gone`), and the 30-day → 1-year history expansion.  
- **Nime / Nimi** (Staff/Principal Engineer, Cross-Spark) — technical evaluator probing **MongoDB vs. DynamoDB**, **ClickHouse vs. MongoDB** boundaries, indexing, 1M-user single-tenant bursts, and regional HA/RTO (Dubai outage context).  
- **Philip / Philippe** (ClickHouse Expert / SA Lead) — owns the 8-year ClickHouse analytical store boundary, lazy first-use backfill correctness, and 13-cell M40 vs. M50/M60 economics.

**Architectural Scale Baseline:**  
- **Multi-Cell AWS Topology:** **10M global user ceiling** (~3.4M active today) across **13 isolated single-region AWS cells**; **~5M users ceiling** (~1M active today / ~30% share) in the largest flagship cell.  
- **CQRS Operational vs. Analytical Split:** **1-year hot operational store in MongoDB Atlas** (~57 docs/user/yr, 1–2 KB/doc, ~160M docs globally today, up to 350M in a 5M cell) vs. **8-year analytics, CISO/CIO reporting, and AI text analysis in ClickHouse**.  
- **Workload Envelope:** Steady state ~19 writes/sec globally; urgent 1M-user campaigns burst up to **300,000 writes/min (5,000 writes/sec)** with `w: majority` concurrently with **1,000 reads/sec** at **`< 200 ms p95`** inbox list and **`< 100 ms p95`** detail read SLAs.

---

## 1. Executive Critique of `demo_implementation_plan.md`

The baseline `demo_implementation_plan.md` establishes four solid fundamentals (ESR index `explain()`, base64 cursor paging, CRDT bulk upserts with `E11000` A/B, and a 15-second burst check). However, evaluated against the **Dec 9–10 TFW audience**, the **HLD PDF (`Campaigns-in-Spark-high-level-architecture-with-MongoDB.pdf`)**, and the **13-cell / 10M-user architecture**, the original plan leaves **six high-risk gaps**:

### Gap 1 — No Scaled 300k/min (5,000 w/s) Burst Engine or Tier-Envelope Mapping
- **What `demo_implementation_plan.md` missed:** Demo 4 only runs a 15-second toy loop and Demo 3 stops at 10k–20k writes. Neither sustains **100k–300k writes** up to **5,000 writes/sec** (`w: majority`) concurrently with `< 200 ms` list and `< 100 ms` detail SLA checks.
- **Why this matters to Sushant & Philip:** The commercial win across 13 cells hinges on proving **M40 Relaxed Bulk (1,000–2,500 w/s, 2–5 min fan-out)** across 12 non-flagship cells vs. **M50/M60 Flagship Strict (5,000 w/s, 60s SLA)** on the 1M–5M user cell.
- **Upgrade:** Built a multi-worker, GIL-clean, token-bucket-paced `BurstEngine` supporting **100k–300k writes up to 5,000 w/s** with 1-click presets (`Local Safe`, `Local Scaled 100k`, `Atlas M40 Relaxed`, `Atlas M50/M60 300k @ 5k w/s`), rolling 1s throughput charts, error counters, and `p50/p95/p99` PASS/FAIL SLA evaluation.

### Gap 2 — Omits `user_hydration` & Lazy First-Use ClickHouse Backfill Traps (HLD Slide 10)
- **What `demo_implementation_plan.md` missed:** The HLD PDF explicitly introduces `user_hydration` and a `Backfill service` (loading 30–60 days from ClickHouse on first use), yet the original plan neither seeds `user_hydration` nor tests its three failure modes:
  1. **Lookup Key Gap:** The HLD proposes only a partial index on `{ tenantId }` where `status: "hydrating"`, leaving per-user `MongoDB ingestor` and `List API` lookups without an O(1) key.
  2. **5,000 r/s Ingestor Amplification:** Checking `user_hydration` per Kafka event doubles DB IOPS during a burst.
  3. **`HYDRATING` Concurrency Race:** Slow ClickHouse backfill rows can overwrite newer live Kafka events (or live events get dropped during backfill).
- **Why this matters to Philip, Sushant & Nime:** Philip owns the ClickHouse bridge; Sushant owns ingestor correctness.
- **Upgrade:** Seeded 5,024+ `user_hydration` docs using deterministic `_id: "<tenantId>:<userId>"` + `idx_hydrating_leases` partial index, and added **Scenario 5** proving **Positive-Only LRU Cache + batched `$in` lookup** (1,000 events → `<= 1` cold DB query, `0` warm queries, `0` negative caching) and **`HYDRATING`-safe CRDT upserts** where live `ANSWERED` survives stale ClickHouse backfill rows.

### Gap 3 — Seeds TTL Fields Without Proving Dynamic TTL, Jitter Visibility, or Late-Event Resurrection Guard
- **What `demo_implementation_plan.md` missed:** The HLD PDF specifies a static ~1-year TTL on `createdAt`. At 10M users (5M max cell), keeping 30-day urgent alerts for 365 days inflates storage, index RAM, and backup size by **~12x**. While `demo_implementation_plan.md` seeds `logicalExpireAt` and `ttlDeleteAt`, it never proves how dynamic TTL works or how to prevent "zombie" campaigns during the 0–24h TTL jitter window.
- **Why this matters to Mark Lough & Nime:** Mark needs strict business expiry (`410 Gone` on expired surveys); Nime scrutinizes storage/RAM TCO and eventual-consistency edge cases.
- **Upgrade:** Added **Scenario 6**, proving `idx_dynamic_ttl` (`expireAfterSeconds: 0`), `~12x` footprint savings for 30d vs. 365d campaigns, `logicalExpireAt > now` filtering + HTTP `410` inside the 24h TTL jitter window, and consumer late-event dropping (`logicalExpireAt <= now` → `0` zombie resurrections).

### Gap 4 — Incomplete CRDT Semantics & Zero Empirical Proof for Nime's DynamoDB / ClickHouse / Time Series Questions
- **What `demo_implementation_plan.md` missed:**
  - Demo 3 checked `state` and `q1`/`q2` timestamps, but omitted the **monotonic `answerStatus` guard** (`FULL`/`DECLINED` never downgraded to `PARTIAL`) and omitted avoiding `updatedAt: "$$NOW"` (which breaks WiredTiger no-op elision on Kafka replays).
  - It provided **no live proof or structured matrix** for Nime's core evaluation questions: **MongoDB vs. DynamoDB**, **ClickHouse vs. MongoDB**, and **Time Series vs. Standard Collection** (asked by Jacopo).
- **Upgrade:** Hardened `app/crdt.py` with the full monotonic `answerStatus` pipeline and no-op elision (`answerStatus`/`answers` omitted when unset so `null` is never persisted), upgraded **Scenario 3**, and added **Scenario 8** proving the **11x working-set expansion** (30d ~5 docs → 1yr ~57 docs + 600-doc power user `< 200 ms p95`) alongside the empirical **MongoDB vs. DynamoDB / ClickHouse / Time Series** architecture matrix.

### Gap 5 — Omits Dual-Lane `POST /answers` (Read-Your-Own-Writes) & Read-Path Optimizations
- **What `demo_implementation_plan.md` missed:** HLD Use Case 3 notes that after `POST /answers`, *"the client reloads the detail afterwards."* If interactive answers share the same Kafka consumer queue as a 300k/min `Request status` campaign burst, employees reload stale `IN_PROGRESS` states. The plan also omitted list `projection` (excluding embedded `answers`), `campaign_definitions` immutable LRU caching (`>= 99%` hit rate), and weak `ETag` `304 Not Modified` savings.
- **Why this matters to Mark Lough & Sushant:** Protects Spark interactive UX while unlocking the M40 2–5 min bulk fan-out lever across 12 cells.
- **Upgrade:** Added **Scenario 7**, executing real MongoDB `bulk_write` fan-out batches concurrently with an interactive `POST /answers` submission (proving shared-lane stale reload vs. `< 2s` dual-lane Read-Your-Own-Writes), plus measured list projection byte savings, definition LRU hit rate (`>= 99%`), and `ETag` `304` matching.

### Gap 6 — Undecided UI & Missing Ready-to-Deploy AWS Assets
- **What `demo_implementation_plan.md` missed:** Left the Web UI as an "Open Question" and had zero Dockerfiles, no EC2 Terraform/launch scripts, and no same-region Atlas burst pairing guide.
- **Upgrade:** Delivered a **zero-build 1-click Evergreen & Spring Green FastAPI Web UI**, a `Dockerfile` + local/AWS Docker Compose stacks, native `mongod --replSet rs0` offline fallback, and a complete `demo/aws/` Terraform + SSH deploy + `AWS_RUNBOOK.md` kit (validated offline with zero AWS/Atlas credentials).

---

## 2. Upgraded 8-Scenario & Audience Alignment Matrix

| # | Scenario | Type | Primary Audience | Business Value | Technical Proof |
| :-: | :--- | :--- | :--- | :--- | :--- |
| **1** | **ESR Index A/B (`SORT` vs `IXSCAN`)** | Baseline | Sushant, Nime, Devs | Consistent `< 200 ms` inbox even for 600-doc power users; ~25–30% lower index RAM & burst write IOPS | `.hint("idx_poc_with_state")` triggers `SORT`/`SORT_MERGE`; `.hint("idx_esr_recommended")` runs pure `IXSCAN` with `totalDocsExamined <= 60` (`limit=50`) |
| **2** | **Stateless Base64 Paging Hash** | Baseline | Mark Lough, Jacopo | Zero duplicate or skipped campaigns when urgent alerts arrive mid-scroll | Base64url `{ts, id}` keyset cursor across tied `createdAt` Page 1/2 boundary yields `0` dupes / `0` skips across live insert vs. `>= 1` dupe in `skip/limit` |
| **3** | **Atomic CRDT Bulk Upserts & `E11000` A/B** | Baseline (Upgraded) | Sushant, Nime | Zero lost employee answers or status regressions on out-of-order Kafka replays | Out-of-order replay preserves `ANSWERED` + `FULL` + `q1` while merging `q2`; 10k burst at 20% dupes (`bulkWrite` `0` `E11000` vs `insert_many` `~2,000` `E11000`) |
| **4** | **Mixed Burst SLA & 5,000 w/s Lab** | Baseline + R3 | Sushant, Nime, Philip | Proves 1M-user urgent campaign bursts never breach Spark interactive read SLAs | Concurrent `bulkWrite` (`w: majority`) up to 300k @ 5k w/s + list/detail reads with `p50/p95/p99` vs `< 200 ms` / `< 100 ms` SLAs |
| **5** | **Lazy Hydration (`user_hydration`) & Backfill Race** | **New (R1)** | Philip, Sushant, Nime | Cuts Day-1 storage & write IOPS via lazy ClickHouse sync without dropping live events | Batched `$in` + positive-only LRU cuts 1,000 lookups to `1` cold / `0` warm query; `HYDRATING` + shared CRDT preserves live `ANSWERED` over stale backfill |
| **6** | **Dynamic TTL & Late-Event Guard** | **New (R1)** | Mark Lough, Nime | ~12x smaller footprint for 30d alerts vs 365d surveys; strict campaign expiry UX | `idx_dynamic_ttl` (`expireAfterSeconds: 0`); `logicalExpireAt > now` hides expired docs during 24h jitter (`410`); consumer drops stale replays (`0` zombies) |
| **7** | **Dual-Lane `POST /answers` & Read Opt** | **New (R1)** | Mark Lough, Sushant | Immediate Read-Your-Own-Writes UX; unlocks M40 across 12 non-flagship cells | Real `bulk_write` queue blocks shared `POST /answers` vs isolated fast-lane (`< 2s` SLA); list projection byte savings + def LRU (`>= 99%` hit) + `304` ETag |
| **8** | **1-Yr Working Set (11x) & Arch Matrix** | **New (R1)** | Nime, Philip | Confident 30d → 1yr UI expansion & clear MongoDB vs DynamoDB / ClickHouse verdict | 30d (~5 docs) vs 1yr (~57 docs) & 600-doc power user `< 200 ms p95` proof + empirical architecture decision matrix |

---

## 3. Architecture Decision Matrix (For Nime & Philip)

### 3.1 MongoDB Atlas vs. Amazon DynamoDB (Engage / Spark Workload)
| Spark / Engage Requirement | MongoDB Atlas | Amazon DynamoDB |
| :--- | :--- | :--- |
| **Dynamic Multi-Question Surveys** | Native flexible BSON docs (nested answers map, localized payloads, up to 16 MB); atomic dot-notation per-question updates | 400 KB item limit; complex nested conditional updates require rigid attribute mapping |
| **Filtered & Unfiltered Cursor Paging** | **1 compound ESR index** `{tenantId, userId, createdAt, _id}` serves `IN_PROGRESS`, `DONE`, and unfiltered inbox | Requires **multiple GSIs** (duplicating storage & WCU spend) for distinct filter/sort shapes |
| **1M-User Single-Tenant Bursts** | `bulkWrite(..., {ordered: false})` absorbs 5,000 w/s smoothly without partition-key throttling | Single-tenant bursts risk **hot-partition throttling** (1,000 WCU/partition ceiling) or steep On-Demand burst spend |
| **Idempotent Out-of-Order Upserts** | Aggregation-pipeline updates + monotonic `stateEventAt` & `answerStatus` guards inside **`bulkWrite`** | **`BatchWriteItem` does NOT support `ConditionExpression`** — forces single-item `UpdateItem` calls |
| **Operational Fit at Nexthink** | Matches existing Spark/Cockpit MongoDB standards (**Predrag**); future Search/Vector optionality in one platform | Introduces a second operational database, separate IAM/GSI governance, and OpenSearch stitching for future AI search |

### 3.2 ClickHouse vs. MongoDB Atlas (CQRS Separation)
| Dimension | ClickHouse *(8-Year Analytical Source of Truth)* | MongoDB Atlas *(1-Year Hot Operational Store)* |
| :--- | :--- | :--- |
| **Primary Workload** | Columnar OLAP scans, CISO/CIO reporting, multi-million-row aggregations, AI text analysis | Low-latency Spark APIs (`< 200 ms` list, `< 100 ms` detail) at `1,000+ reads/sec` |
| **Mutating Individual Requests** | `MergeTree` mutations (`ALTER UPDATE` / `ReplacingMergeTree`) are heavy and asynchronous | Native atomic in-place document updates (`IN_PROGRESS` → `ANSWERED`, per-question `answers.q1`) |
| **Per-Document Expiry** | Partition-level TTL only (coarse granularity) | Native per-document dynamic TTL (`ttlDeleteAt`, `expireAfterSeconds: 0`) for mixed 30d/365d campaigns |

### 3.3 Standard Collection vs. Time Series Collection (For Jacopo)
- **Verdict: Standard Collection (`user_campaigns`) — Do NOT use Time Series.**
  - Time Series collections pack immutable append-only telemetry into internal compressed buckets; `user_campaigns` is **heavily mutable** (`state` transitions, per-question `answers` upserts, and ClickHouse backfill merges).
  - A standard collection with `{ tenantId: 1, userId: 1, createdAt: -1, _id: -1 }` and dynamic TTL delivers single-`IXSCAN` keyset cursor pagination with zero bucket-mutation penalties.
