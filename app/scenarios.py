"""Automated workshop demonstration scenarios (Scenarios 1-8) for Nexthink Engage / Spark."""

from __future__ import annotations

import hashlib
import queue
import threading
import time
import uuid
from collections import OrderedDict
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

import bson
from bson.binary import UuidRepresentation
from bson.codec_options import CodecOptions
from pymongo.database import Database
from pymongo.errors import BulkWriteError

from app.crdt import (
    DEMO_USER_STANDARD,
    DONE_STATES,
    EPOCH_0,
    OPEN_STATE,
    POWER_USER_1,
    SAMPLE_CAMPAIGN_UUID,
    SAMPLE_DEVICE_EXT_UUID,
    SAMPLE_USER_EXT_UUID,
    SCROLL_TEST_USER,
    TENANT_DEMO_UUID,
    VISIBLE_STATES,
    build_answer_update_op,
    build_crdt_upsert_op,
    campaign_def_key,
    decode_cursor,
    default_state_details,
    encode_cursor,
    ensure_utc,
    resolve_campaign_uuid,
    resolve_tenant_uuid,
)
from app.db import definition_cache, ensure_indexes, get_db

TENANT_DEMO = TENANT_DEMO_UUID

SCENARIO_METADATA: list[dict[str, Any]] = [
    {
        "id": "scenario_1",
        "number": 1,
        "slide_ref": "Inbox Read Speed & Index RAM",
        "title": "Primary Index Design: Removing Mutable State & _id",
        "category": "Query & Paging",
        "audience": ["Sushant", "Nime"],
        "customer_problem": (
            "Putting state early in the index forces MongoDB to merge 5 scans on every inbox read and rewrite keys on every status change. "
            "Can we drop state (and optionally _id) to keep inbox reads <200 ms and cut index RAM?"
        ),
        "what_to_watch": (
            "Compare all 3 live variants: SORT_MERGE (left), ESR + state at end (middle — bigger RAM & mutable churn), vs. Minimal ESR (right — 1 IXSCAN, smallest RAM, 0 status churn)."
        ),
        "business_value": (
            "Consistent <200 ms inbox reads even for 600-doc power users; "
            "compares all 3 index designs live on plan stages, index RAM size, and status-update write churn."
        ),
        "technical_proof": (
            "Compares idx_poc_with_state (5-branch SORT_MERGE), idx_esr_state_end (1 IXSCAN, skips FETCH on open poll, but larger RAM & mutable churn), "
            "and idx_esr_recommended (1 IXSCAN, smallest RAM, 0 status-update rewrites)."
        ),
    },
    {
        "id": "scenario_2",
        "number": 2,
        "slide_ref": "Slide 12 · Keyset Pagination",
        "title": "Stateless Base64 \"Paging Hash\" Flow",
        "category": "Query & Paging",
        "audience": ["Mark Lough", "Sushant"],
        "customer_problem": (
            "Spark needs a stateless paging token across K8s pods with zero duplicate or skipped campaigns "
            "when an urgent campaign arrives while a user is scrolling."
        ),
        "what_to_watch": (
            "A new campaign is inserted between Page 1 and Page 2 — naive skip/limit duplicates items while the base64 cursor gets 0 dupes / 0 skips."
        ),
        "business_value": (
            "Zero duplicate or skipped campaigns in Spark when urgent alerts arrive mid-scroll."
        ),
        "technical_proof": (
            "Base64url {ts, id} keyset cursor across tied createdAt Page 1/2 boundary yields "
            "0 dupes / 0 skips across live insert vs >=1 duplicate in naive skip/limit."
        ),
    },
    {
        "id": "scenario_3",
        "number": 3,
        "slide_ref": "Burst Writes & Kafka Replays",
        "title": "Safe Batched Upserts: Avoiding E11000 Errors",
        "category": "Ingestion & Resilience",
        "audience": ["Sushant", "Nime"],
        "customer_problem": (
            "Putting updateTime in the upsert filter causes E11000 duplicate-key errors and extra retries when Kafka replays older events in a batch. "
            "Can a key-only pipeline upsert eliminate E11000 errors?"
        ),
        "what_to_watch": (
            "Out-of-order replay preserves ANSWERED + FULL while 10k writes at 20% dupes show 0 E11000 errors vs. ~2,000 on PDF p.5 filter-guard upserts."
        ),
        "business_value": (
            "Zero lost employee answers or status regressions on out-of-order Kafka replays."
        ),
        "technical_proof": (
            "Key-only filter with server-side timestamp guards preserves ANSWERED + FULL; "
            "10k burst at 20% dupes gives 0 E11000 errors on pipeline bulkWrite vs ~2,000 on PDF p.5 filter-guard upsert."
        ),
    },
    {
        "id": "scenario_4",
        "number": 4,
        "slide_ref": "Slide 7 & 17 · Burst SLA",
        "title": "Mixed Burst SLA Under Urgent Campaign Wave",
        "category": "Ingestion & Resilience",
        "audience": ["Sushant", "Nime", "Philip"],
        "customer_problem": (
            "Will an urgent company-wide campaign push (up to 5,000 writes/sec) degrade live Spark employee inbox "
            "(<200 ms) or detail (<100 ms) reads?"
        ),
        "what_to_watch": (
            "Live concurrent writers + readers finish with 0 errors and both List p95 (<200 ms) and Detail p95 (<100 ms) green."
        ),
        "business_value": (
            "Proves urgent 1M-user campaign waves never degrade Spark interactive read SLAs."
        ),
        "technical_proof": (
            "Concurrent atomic bulkWrite (w: majority) + list/detail readers under tenant_burst_s4 "
            "verifies error_count == 0, list p95 < 200 ms, and detail p95 < 100 ms."
        ),
    },
    {
        "id": "scenario_5",
        "number": 5,
        "slide_ref": "Slide 6 & App. S24 · Hydration",
        "title": "Lazy Hydration & ClickHouse Backfill Race",
        "category": "Hydration & Lifecycle",
        "audience": ["Philip", "Sushant", "Nime"],
        "customer_problem": (
            "Checking user_hydration per Kafka event can double DB reads, and a live answer arriving during "
            "30-60d ClickHouse backfill must not be overwritten."
        ),
        "what_to_watch": (
            "1,000 per-event lookups collapse to 1 cold / 0 warm queries, and live ANSWERED state wins over stale ClickHouse backfill."
        ),
        "business_value": (
            "Saves Day-1 storage & write IOPS via lazy ClickHouse sync without dropping live events."
        ),
        "technical_proof": (
            "Positive-only LRU + batched $in reduces 1,000 hydration checks to 1 cold / 0 warm queries; "
            "HYDRATING + timestamp-guarded upserts preserve live ANSWERED over stale ClickHouse backfill."
        ),
    },
    {
        "id": "scenario_6",
        "number": 6,
        "slide_ref": "Slide 11 & App. S22 · Dynamic TTL",
        "title": "Dynamic Per-Campaign TTL & Late-Event Guard",
        "category": "Hydration & Lifecycle",
        "audience": ["Mark Lough", "Nime"],
        "customer_problem": (
            "Your spec flags 13.3M/mo TTL delete bursts 1 year later on raw createdAt — adding +0-24h jitter on ttlDeleteAt "
            "smooths deletes while expirationTimestamp enforces immediate HTTP 410 and blocks late replays."
        ),
        "what_to_watch": (
            "~12x footprint savings for 30d vs. 365d campaigns, 0 expired docs leaked in inbox (410 on detail), and 0 zombie docs on late replay."
        ),
        "business_value": (
            "~12x smaller footprint for 30d alerts vs 365d surveys with strict campaign expiry UX."
        ),
        "technical_proof": (
            "idx_dynamic_ttl (expireAfterSeconds: 0); expirationTimestamp > now hides expired docs in 24h "
            "jitter window (410 Gone on detail); consumer guard drops late replays (0 zombies)."
        ),
    },
    {
        "id": "scenario_7",
        "number": 7,
        "slide_ref": "Slide 6 & App. S23 · Dual-Lane",
        "title": "Dual-Lane POST /answers & Read Optimization",
        "category": "UX & Architecture",
        "audience": ["Mark Lough", "Sushant"],
        "customer_problem": (
            "When an employee submits an answer during a massive bulk push, their 80 ms reload must see ANSWERED "
            "immediately — not get stuck behind a 300k-message Kafka queue."
        ),
        "what_to_watch": (
            "Shared queue shows stale TARGETED on reload while Fast-Lane shows ANSWERED in <2s, plus projection savings and 304 ETag."
        ),
        "business_value": (
            "Immediate Read-Your-Own-Writes UX during bulk fan-out; lets 12 smaller cells run comfortably on M40/M50."
        ),
        "technical_proof": (
            "Real bulk_write queue blocks shared POST /answers vs isolated fast-lane (< 2s SLA); "
            "list projection byte reduction, definition LRU hit rate >= 99%, and weak ETag 304."
        ),
    },
    {
        "id": "scenario_8",
        "number": 8,
        "slide_ref": "1-Year History Growth (11x)",
        "title": "1-Year Inbox Latency (30-Day Backfill vs. 1-Year Target)",
        "category": "UX & Architecture",
        "audience": ["Nime", "Philip"],
        "customer_problem": (
            "Expanding Spark inbox history 11x from 30 days (~5 docs/user) to 1 full year (~57 docs/user, or 600-doc power users) — "
            "does MongoDB still stay well under the <200 ms p95 SLA?"
        ),
        "what_to_watch": (
            "30-day, 1-year, and 600-doc power-user p95 latencies all stay well under 200 ms on 1 compound index."
        ),
        "business_value": (
            "Confident 30d -> 1yr UI expansion & clear MongoDB vs DynamoDB / ClickHouse verdict."
        ),
        "technical_proof": (
            "100 timed queries across 30d (~10 docs), 1yr (~60 docs), and 600-doc power user (<200 ms p95) "
            "+ structured MongoDB vs DynamoDB / ClickHouse / Time Series decision matrix."
        ),
    },
]

_META_BY_ID: dict[str, dict[str, Any]] = {m["id"]: m for m in SCENARIO_METADATA}

_SAMPLE_META: dict[str, Any] = {
    "channel": "spark_desktop",
    "priority": "NORMAL",
    "locale": "en",
    "devicePlatform": "macOS",
    "deliveryRegion": "eu-west-1",
    "sourceSystem": "nexthink_engage_demo_scenario",
}


_BSON_CODEC = CodecOptions(uuid_representation=UuidRepresentation.STANDARD)


def _bson_size(docs: list[dict[str, Any]]) -> int:
    return sum(len(bson.encode(d, codec_options=_BSON_CODEC)) for d in docs)


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return round(sorted_vals[0], 3)
    rank = (pct / 100.0) * (len(sorted_vals) - 1)
    low = int(rank)
    high = min(low + 1, len(sorted_vals) - 1)
    frac = rank - low
    val = sorted_vals[low] + (sorted_vals[high] - sorted_vals[low]) * frac
    return round(val, 3)


def _extract_plan_stages(node: Any) -> list[str]:
    """Recursively collect uppercase MongoDB explain stage names across MongoDB 7/8+ structures."""
    stages: list[str] = []
    if isinstance(node, dict):
        stage_name = node.get("stage")
        if isinstance(stage_name, str) and stage_name:
            stages.append(stage_name.upper())
        for key in (
            "winningPlan",
            "queryPlan",
            "executionStages",
            "inputStage",
            "inputStages",
            "shards",
            "thenStage",
            "elseStage",
            "outerStage",
            "innerStage",
        ):
            if key in node:
                stages.extend(_extract_plan_stages(node[key]))
    elif isinstance(node, list):
        for item in node:
            stages.extend(_extract_plan_stages(item))
    return stages


def _make_result(
    scenario_id: str,
    started_at: float,
    assertions: list[dict[str, Any]],
    ab_comparison: dict[str, Any],
    raw_details: dict[str, Any],
) -> dict[str, Any]:
    meta = _META_BY_ID[scenario_id]
    duration_ms = round((time.perf_counter() - started_at) * 1000.0, 2)
    all_ok = bool(assertions) and all(bool(a["passed"]) for a in assertions)
    return {
        "id": meta["id"],
        "number": meta["number"],
        "title": meta["title"],
        "category": meta["category"],
        "audience": meta["audience"],
        "business_value": meta["business_value"],
        "technical_proof": meta["technical_proof"],
        "passed": all_ok,
        "duration_ms": duration_ms,
        "ab_comparison": ab_comparison,
        "assertions": assertions,
        "raw_details": raw_details,
    }


def _assert(name: str, passed: bool, expected: str, actual: str) -> dict[str, Any]:
    return {
        "name": name,
        "passed": bool(passed),
        "expected": expected,
        "actual": actual,
    }


# ---------------------------------------------------------------------------
# Scenario 1: ESR Index A/B (SORT vs IXSCAN)
# ---------------------------------------------------------------------------
def run_esr_explain_ab(db: Database | None = None) -> dict[str, Any]:
    t0 = time.perf_counter()
    db = db if db is not None else get_db()
    ensure_indexes(db)
    coll = db["user_campaigns"]
    now = datetime.now(timezone.utc)

    window_start = now - timedelta(days=365)

    def _explain_for_user(
        user_id: int,
        hint_name: str,
        limit: int = 50,
        state_filter: Any | None = None,
    ) -> dict[str, Any]:
        query = {
            "tenantId": TENANT_DEMO,
            "userId": user_id,
            "state": state_filter if state_filter is not None else {"$in": list(VISIBLE_STATES)},
            "createdAt": {"$gte": window_start},
            "deviceLicenseUuid": {"$in": [None]},
        }
        cursor = (
            coll.find(query, {"answers": 0})
            .sort([("createdAt", -1), ("_id", -1)])
            .limit(limit)
            .hint(hint_name)
        )
        exp = cursor.explain()
        qp = exp.get("queryPlanner", {})
        es = exp.get("executionStats", {})
        stages = _extract_plan_stages(qp.get("winningPlan", {}))
        if not stages and es:
            stages = _extract_plan_stages(es.get("executionStages", {}))
        unique_stages = list(dict.fromkeys(stages))
        return {
            "user_id": user_id,
            "hint": hint_name,
            "stages": unique_stages,
            "nReturned": int(es.get("nReturned", 0)),
            "totalKeysExamined": int(es.get("totalKeysExamined", 0)),
            "totalDocsExamined": int(es.get("totalDocsExamined", 0)),
            "executionTimeMillis": float(es.get("executionTimeMillis", 0.0)),
        }

    std_poc = _explain_for_user(DEMO_USER_STANDARD, "idx_poc_with_state", limit=50)
    std_state_end = _explain_for_user(DEMO_USER_STANDARD, "idx_esr_state_end", limit=50)
    std_esr = _explain_for_user(DEMO_USER_STANDARD, "idx_esr_recommended", limit=50)

    pu_poc = _explain_for_user(POWER_USER_1, "idx_poc_with_state", limit=50)
    pu_state_end = _explain_for_user(POWER_USER_1, "idx_esr_state_end", limit=50)
    pu_esr = _explain_for_user(POWER_USER_1, "idx_esr_recommended", limit=50)

    # Power-user open-campaign poll (?status=TARGETED on 600 DONE + 2 TARGETED docs)
    pu_open_poc = _explain_for_user(POWER_USER_1, "idx_poc_with_state", limit=20, state_filter=OPEN_STATE)
    pu_open_state_end = _explain_for_user(POWER_USER_1, "idx_esr_state_end", limit=20, state_filter=OPEN_STATE)
    pu_open_esr = _explain_for_user(POWER_USER_1, "idx_esr_recommended", limit=20, state_filter=OPEN_STATE)

    # Measure real WiredTiger index RAM/disk sizes across all seeded docs (including without-_id variant)
    coll_stats = db.command("collStats", "user_campaigns")
    idx_sizes = coll_stats.get("indexSizes", {})
    size_poc_mb = round(float(idx_sizes.get("idx_poc_with_state", 0)) / (1024 * 1024), 2)
    size_state_end_mb = round(float(idx_sizes.get("idx_esr_state_end", 0)) / (1024 * 1024), 2)
    size_esr_mb = round(float(idx_sizes.get("idx_esr_recommended", 0)) / (1024 * 1024), 2)
    size_no_id_mb = round(float(idx_sizes.get("idx_esr_no_id", 0)) / (1024 * 1024), 2)

    # Benchmark without-_id index (sorts by createdAt in DB; tie-breaks ~57 docs in app)
    pu_no_id_exp = (
        coll.find(
            {
                "tenantId": TENANT_DEMO,
                "userId": POWER_USER_1,
                "state": {"$in": list(VISIBLE_STATES)},
                "createdAt": {"$gte": window_start},
            },
            {"answers": 0},
        )
        .sort([("createdAt", -1)])
        .limit(50)
        .hint("idx_esr_no_id")
        .explain()
    )
    pu_no_id_stages = list(dict.fromkeys(_extract_plan_stages(pu_no_id_exp.get("queryPlanner", {}).get("winningPlan", {}))))
    pu_no_id_docs = int(pu_no_id_exp.get("executionStats", {}).get("totalDocsExamined", 0))

    poc_stages_all = set(std_poc["stages"]) | set(pu_poc["stages"])
    state_end_stages_all = set(std_state_end["stages"]) | set(pu_state_end["stages"])
    esr_stages_std = set(std_esr["stages"])
    esr_stages_pu = set(pu_esr["stages"])

    has_sort_poc = any(s in pu_poc["stages"] for s in ("SORT", "SORT_MERGE")) and any(
        s in std_poc["stages"] for s in ("SORT", "SORT_MERGE")
    )
    state_end_no_sort = (
        "IXSCAN" in state_end_stages_all
        and not any(s in state_end_stages_all for s in ("SORT", "SORT_MERGE", "COLLSCAN"))
    )
    esr_no_sort = (
        "IXSCAN" in esr_stages_pu
        and "IXSCAN" in esr_stages_std
        and not any(s in (esr_stages_pu | esr_stages_std) for s in ("SORT", "SORT_MERGE", "COLLSCAN"))
    )
    pu_docs_examined = pu_esr["totalDocsExamined"]
    pu_bounded = pu_docs_examined <= 60 and pu_esr["nReturned"] == 50

    assertions = [
        _assert(
            "poc_has_sort_or_sort_merge",
            has_sort_poc,
            "SORT or SORT_MERGE in winningPlan on idx_poc_with_state",
            f"power_user_1={pu_poc['stages']}, std={std_poc['stages']}",
        ),
        _assert(
            "state_end_no_sort_and_skips_fetch_on_open_poll",
            state_end_no_sort and pu_open_state_end["totalDocsExamined"] <= 5,
            "1 IXSCAN (no SORT_MERGE) and skips DONE FETCH on open poll (<=5 docs fetched)",
            f"stages={pu_state_end['stages']}, open_poll_keys={pu_open_state_end['totalKeysExamined']}, open_poll_docs={pu_open_state_end['totalDocsExamined']}",
        ),
        _assert(
            "esr_no_sort_or_collscan",
            esr_no_sort,
            "IXSCAN present and no SORT/SORT_MERGE/COLLSCAN on idx_esr_recommended",
            f"power_user_1={pu_esr['stages']}, std={std_esr['stages']}",
        ),
        _assert(
            "esr_bounded_docs_examined",
            pu_bounded,
            "power_user_1 limit=50 totalDocsExamined <= 60 and nReturned == 50",
            f"totalDocsExamined={pu_docs_examined}, nReturned={pu_esr['nReturned']}",
        ),
    ]

    ab_comparison = {
        "left_label": "A · PoC Index (state early)",
        "left_metrics": {
            "power_user_stages": " -> ".join(pu_poc["stages"]),
            "power_user_docs_examined": pu_poc["totalDocsExamined"],
            "open_poll_keys_vs_docs": f"{pu_open_poc['totalKeysExamined']} keys / {pu_open_poc['totalDocsExamined']} docs",
            "index_size_mb": f"{size_poc_mb} MB",
            "status_update_index_churn": "YES (rewrites 2-3x/doc)",
            "in_memory_sort": any(s in poc_stages_all for s in ("SORT", "SORT_MERGE")),
        },
        "middle_label": "B · ESR + state at end (3rd variant)",
        "middle_metrics": {
            "power_user_stages": " -> ".join(pu_state_end["stages"]),
            "power_user_docs_examined": pu_state_end["totalDocsExamined"],
            "open_poll_keys_vs_docs": f"{pu_open_state_end['totalKeysExamined']} keys / {pu_open_state_end['totalDocsExamined']} docs",
            "index_size_mb": f"{size_state_end_mb} MB",
            "status_update_index_churn": "YES (still rewrites 2-3x/doc)",
            "in_memory_sort": False,
        },
        "right_label": "C · Minimal ESR (drop state · Rec)",
        "right_metrics": {
            "power_user_stages": " -> ".join(pu_esr["stages"]),
            "power_user_docs_examined": pu_esr["totalDocsExamined"],
            "open_poll_keys_vs_docs": f"{pu_open_esr['totalKeysExamined']} keys / {pu_open_esr['totalDocsExamined']} docs (2 w/ partial)",
            "index_size_mb": f"{size_esr_mb} MB (w/o _id: {size_no_id_mb} MB)",
            "without_id_plan": f"{' -> '.join(pu_no_id_stages)} ({pu_no_id_docs} docs)",
            "status_update_index_churn": "ZERO (immutable on state change)",
            "in_memory_sort": False,
        },
    }

    return _make_result(
        "scenario_1",
        t0,
        assertions,
        ab_comparison,
        {
            "demo_user_standard": {"poc": std_poc, "state_end": std_state_end, "esr": std_esr},
            "power_user_1": {"poc": pu_poc, "state_end": pu_state_end, "esr": pu_esr},
            "power_user_1_open_poll": {
                "poc": pu_open_poc,
                "state_end": pu_open_state_end,
                "esr": pu_open_esr,
            },
            "index_sizes_mb": {
                "idx_poc_with_state": size_poc_mb,
                "idx_esr_state_end": size_state_end_mb,
                "idx_esr_recommended": size_esr_mb,
                "idx_esr_no_id": size_no_id_mb,
            },
        },
    )


# ---------------------------------------------------------------------------
# Scenario 2: Stateless Base64 Keyset Paging Hash
# ---------------------------------------------------------------------------
def run_keyset_paging(db: Database | None = None) -> dict[str, Any]:
    t0 = time.perf_counter()
    db = db if db is not None else get_db()
    ensure_indexes(db)
    coll = db["user_campaigns"]
    now = datetime.now(timezone.utc)
    run_user = 700_000_000 + (uuid.uuid4().int % 99_999_999)

    try:
        # Clone SCROLL_TEST_USER (80001) docs (or synthesize 80 equivalent docs with boundary ties)
        template_docs = list(
            coll.find({"tenantId": TENANT_DEMO, "userId": SCROLL_TEST_USER})
            .sort([("createdAt", -1), ("_id", -1)])
        )
        cloned_docs: list[dict[str, Any]] = []
        if len(template_docs) >= 80:
            for src in template_docs[:80]:
                doc = dict(src)
                doc["_id"] = uuid.uuid4()
                doc["userId"] = run_user
                doc["expirationTimestamp"] = max(ensure_utc(doc["expirationTimestamp"]), now + timedelta(days=10))
                doc["ttlDeleteAt"] = doc["expirationTimestamp"] + timedelta(hours=4)
                cloned_docs.append(doc)
        else:
            tied_ts = now - timedelta(days=5)
            for i in range(80):
                if i < 17:
                    created_at = now - timedelta(hours=(i + 1) * 4)
                elif i < 24:
                    created_at = tied_ts
                else:
                    created_at = now - timedelta(days=6 + ((i - 24) * 6))
                exp_ts = now + timedelta(days=30)
                st = OPEN_STATE if i % 2 == 0 else "ANSWERED"
                cloned_docs.append(
                    {
                        "_id": uuid.uuid4(),
                        "tenantId": TENANT_DEMO,
                        "userExternalId": SAMPLE_USER_EXT_UUID,
                        "userId": run_user,
                        "campaignId": SAMPLE_CAMPAIGN_UUID,
                        "campaignNqlId": "ai_usage",
                        "definitionVersion": 7,
                        "deviceLicenseUuid": None,
                        "deviceId": 51794,
                        "mobileDeviceId": None,
                        "state": st,
                        "stateDetails": default_state_details(st),
                        "requestTimestamp": created_at,
                        "createdAt": created_at,
                        "expirationTimestamp": exp_ts,
                        "ttlDeleteAt": exp_ts + timedelta(hours=3),
                        "updateTime": created_at + timedelta(minutes=2),
                        "answersUpdateTime": EPOCH_0,
                        "lastSource": "status",
                    }
                )

        coll.insert_many(cloned_docs, ordered=False)

        window_start = now - timedelta(days=365)
        base_filter = {
            "tenantId": TENANT_DEMO,
            "userId": run_user,
            "state": {"$in": list(VISIBLE_STATES)},
            "createdAt": {"$gte": window_start},
        }
        sort_spec = [("createdAt", -1), ("_id", -1)]

        # Pre-insert ground-truth chronological order
        pre_insert_docs = list(coll.find(base_filter, {"_id": 1, "createdAt": 1}).sort(sort_spec))
        pre_insert_ids = [d["_id"] for d in pre_insert_docs]

        # Page 1 (limit=20)
        page1 = list(coll.find(base_filter, {"answers": 0}).sort(sort_spec).limit(20))
        page1_ids = [d["_id"] for d in page1]
        token1 = encode_cursor(page1[-1]["createdAt"], page1[-1]["_id"])

        # Mid-scroll urgent campaign insert (strictly newer than Page 1)
        urgent_id = uuid.uuid4()
        urgent_created = now + timedelta(seconds=5)
        coll.insert_one(
            {
                "_id": urgent_id,
                "tenantId": TENANT_DEMO,
                "userExternalId": SAMPLE_USER_EXT_UUID,
                "userId": run_user,
                "campaignId": SAMPLE_CAMPAIGN_UUID,
                "campaignNqlId": "outlook_outage",
                "definitionVersion": 7,
                "deviceLicenseUuid": None,
                "deviceId": 51794,
                "mobileDeviceId": None,
                "state": OPEN_STATE,
                "stateDetails": "OFFLINE",
                "requestTimestamp": urgent_created,
                "createdAt": urgent_created,
                "expirationTimestamp": now + timedelta(days=30),
                "ttlDeleteAt": now + timedelta(days=30, hours=2),
                "updateTime": urgent_created,
                "answersUpdateTime": EPOCH_0,
                "lastSource": "status",
            }
        )

        # Keyset Page 2 & Page 3 after live insert
        ts1, id1 = decode_cursor(token1)
        p2_filter = {
            **base_filter,
            "$or": [
                {"createdAt": {"$lt": ts1}},
                {"createdAt": ts1, "_id": {"$lt": id1}},
            ],
        }
        page2 = list(coll.find(p2_filter, {"answers": 0}).sort(sort_spec).limit(20))
        page2_ids = [d["_id"] for d in page2]
        token2 = encode_cursor(page2[-1]["createdAt"], page2[-1]["_id"])

        ts2, id2 = decode_cursor(token2)
        p3_filter = {
            **base_filter,
            "$or": [
                {"createdAt": {"$lt": ts2}},
                {"createdAt": ts2, "_id": {"$lt": id2}},
            ],
        }
        page3 = list(coll.find(p3_filter, {"answers": 0}).sort(sort_spec).limit(20))
        page3_ids = [d["_id"] for d in page3]

        keyset_all_ids = page1_ids + page2_ids + page3_ids
        keyset_unique_count = len(set(keyset_all_ids))
        keyset_dupe_count = len(keyset_all_ids) - keyset_unique_count
        keyset_zero_dupes = keyset_dupe_count == 0 and len(keyset_all_ids) == 60
        keyset_zero_skips = (
            len(page2_ids) == 20
            and page2_ids[0] == pre_insert_ids[20]
            and keyset_all_ids == pre_insert_ids[:60]
        )

        # Check tied timestamps crossing Page 1 / Page 2 boundary
        boundary_tied = ensure_utc(page1[-1]["createdAt"]) == ensure_utc(page2[0]["createdAt"])

        # Naive skip/limit comparison after live insert
        naive_page2 = list(coll.find(base_filter, {"_id": 1}).sort(sort_spec).skip(20).limit(20))
        naive_page3 = list(coll.find(base_filter, {"_id": 1}).sort(sort_spec).skip(40).limit(20))
        naive_all_ids = page1_ids + [d["_id"] for d in naive_page2] + [d["_id"] for d in naive_page3]
        naive_dupe_count = len(naive_all_ids) - len(set(naive_all_ids))

        assertions = [
            _assert(
                "keyset_zero_duplicates",
                keyset_zero_dupes,
                "0 duplicate docs across Pages 1-3 (60 unique IDs)",
                f"duplicates={keyset_dupe_count}, unique={keyset_unique_count}/{len(keyset_all_ids)}",
            ),
            _assert(
                "keyset_zero_skips",
                keyset_zero_skips,
                "Page 2[0] == pre_insert_ids[20] and exact 60-doc contiguous sequence",
                f"page2_first_matches={page2_ids[0] == pre_insert_ids[20]}, sequence_exact={keyset_all_ids == pre_insert_ids[:60]}",
            ),
            _assert(
                "naive_skip_suffers_duplicate",
                naive_dupe_count >= 1,
                "naive skip/limit duplicate count >= 1 after mid-scroll insert",
                f"naive_duplicates={naive_dupe_count}",
            ),
        ]

        ab_comparison = {
            "left_label": "Naive skip / limit",
            "left_metrics": {
                "pages_fetched": 3,
                "total_items": len(naive_all_ids),
                "unique_items": len(set(naive_all_ids)),
                "duplicates_observed": naive_dupe_count,
                "boundary_tie_safe": False,
            },
            "right_label": "Stateless Base64url {ts, id} Keyset",
            "right_metrics": {
                "pages_fetched": 3,
                "total_items": len(keyset_all_ids),
                "unique_items": keyset_unique_count,
                "duplicates_observed": keyset_dupe_count,
                "boundary_tie_safe": boundary_tied and keyset_zero_skips,
                "sample_cursor_token": token1[:28] + "...",
            },
        }

        return _make_result(
            "scenario_2",
            t0,
            assertions,
            ab_comparison,
            {
                "run_user": run_user,
                "boundary_createdAt_tied": boundary_tied,
                "token_1": token1,
                "token_2": token2,
                "mid_scroll_inserted_id": str(urgent_id),
                "keyset_duplicates": keyset_dupe_count,
                "naive_duplicates": naive_dupe_count,
            },
        )
    finally:
        coll.delete_many({"tenantId": TENANT_DEMO, "userId": run_user})


# ---------------------------------------------------------------------------
# Scenario 3: Atomic CRDT Bulk Upserts & E11000 A/B
# ---------------------------------------------------------------------------
def run_bulk_upsert_ab(db: Database | None = None) -> dict[str, Any]:
    t0 = time.perf_counter()
    db = db if db is not None else get_db()
    ensure_indexes(db)
    coll = db["user_campaigns"]
    now = datetime.now(timezone.utc)
    run_id = uuid.uuid4().hex[:10]
    tenant_id = resolve_tenant_uuid(f"tenant_s3_{run_id}")

    try:
        # Part A: Out-of-order replay + monotonic answerStatus + PDF p.6 1-trip answer update
        t1 = now - timedelta(minutes=20)
        t2 = now - timedelta(minutes=10)
        t3 = now - timedelta(minutes=5)
        expire_at = now + timedelta(days=30)
        ttl_at = expire_at + timedelta(hours=2)
        crdt_req_id = uuid.uuid4()
        crdt_user = 710_001

        ans_t2 = [
            {"questionId": "mnTIaG4Fq0pwL_QO4StDx", "optionIds": ["15hrs_"], "comment": None},
            {"questionId": "w1rtq09e_1uY0lrOoKDaH", "optionIds": [], "comment": "Newest answer at T2"},
        ]
        ans_t1_stale = [
            {"questionId": "mnTIaG4Fq0pwL_QO4StDx", "optionIds": ["rarely"], "comment": "Stale T1 overwrite attempt"},
        ]
        ans_t3_newer = [
            {"questionId": "mnTIaG4Fq0pwL_QO4StDx", "optionIds": ["15hrs_"], "comment": None},
            {"questionId": "w1rtq09e_1uY0lrOoKDaH", "optionIds": [], "comment": "Updated answer at T3"},
        ]

        # T2 arrives first: ANSWERED / FULL
        op_t2 = build_crdt_upsert_op(
            request_id=crdt_req_id,
            tenant_id=tenant_id,
            user_id=crdt_user,
            campaign_id=SAMPLE_CAMPAIGN_UUID,
            state="ANSWERED",
            update_time=t2,
            created_at=t1 - timedelta(minutes=5),
            expiration_timestamp=expire_at,
            ttl_delete_at=ttl_at,
            answer_status="FULL",
            answers=ans_t2,
            answers_update_time=t2,
            last_source="answer",
        )
        # T1 stale status replay arrives late: TARGETED / PARTIAL (must NOT overwrite ANSWERED/FULL)
        op_t1 = build_crdt_upsert_op(
            request_id=crdt_req_id,
            tenant_id=tenant_id,
            user_id=crdt_user,
            campaign_id=SAMPLE_CAMPAIGN_UUID,
            state=OPEN_STATE,
            update_time=t1,
            created_at=t1 - timedelta(minutes=5),
            expiration_timestamp=expire_at,
            ttl_delete_at=ttl_at,
            answer_status="PARTIAL",
            answers=ans_t1_stale,
            answers_update_time=t1,
            last_source="status",
        )
        # T3 newer answer event via PDF p.6 1-trip non-upsert pipeline (must apply ans_t3_newer without downgrading FULL)
        op_t3_ans = build_answer_update_op(
            request_id=crdt_req_id,
            tenant_id=tenant_id,
            answers=ans_t3_newer,
            answer_status="PARTIAL",
            answers_update_time=t3,
        )
        # Missing-doc answer event check (matchedCount == 0 tells us doc is missing in 1 trip, no extra findOne!)
        op_missing_ans = build_answer_update_op(
            request_id=uuid.uuid4(),
            tenant_id=tenant_id,
            answers=ans_t3_newer,
            answer_status="FULL",
            answers_update_time=t3,
        )

        coll.bulk_write([op_t2], ordered=False)
        coll.bulk_write([op_t1], ordered=False)
        res_t3 = coll.bulk_write([op_t3_ans], ordered=False)
        res_missing = coll.bulk_write([op_missing_ans], ordered=False)
        one_trip_answer_ok = (res_t3.matched_count == 1) and (res_missing.matched_count == 0)

        crdt_doc = coll.find_one({"_id": crdt_req_id, "tenantId": tenant_id, "userId": crdt_user})
        final_state = crdt_doc.get("state") if crdt_doc else None
        final_answer_status = crdt_doc.get("answerStatus") if crdt_doc else None
        final_answers = (crdt_doc or {}).get("answers") or []
        final_comment = final_answers[-1].get("comment") if final_answers else None

        # Verify unset answer fields are omitted on TARGETED status inserts
        no_null_id = uuid.uuid4()
        coll.bulk_write(
            [
                build_crdt_upsert_op(
                    request_id=no_null_id,
                    tenant_id=tenant_id,
                    user_id=crdt_user,
                    campaign_id=SAMPLE_CAMPAIGN_UUID,
                    state=OPEN_STATE,
                    update_time=t1,
                    created_at=t1,
                    expiration_timestamp=expire_at,
                    ttl_delete_at=ttl_at,
                )
            ],
            ordered=False,
        )
        no_null_doc = coll.find_one({"_id": no_null_id, "tenantId": tenant_id, "userId": crdt_user}) or {}
        omits_nulls = ("answerStatus" not in no_null_doc) and ("answers" not in no_null_doc)

        # Part B: 10,000 writes (20 x 500-op batches, 20% stale replays = 8,000 unique + 2,000 stale duplicates)
        # Reproduces Nexthink's exact PDF p.5 updateTime-in-filter E11000 bug vs key-only pipeline upsert!
        from pymongo import UpdateOne

        total_writes = 10_000
        batch_size = 500
        unique_count = 8_000
        dupe_count = total_writes - unique_count  # 2,000

        base_ids_naive = [uuid.uuid4() for _ in range(unique_count)]
        stream_ids_naive = base_ids_naive + base_ids_naive[:dupe_count]

        base_ids_crdt = [uuid.uuid4() for _ in range(unique_count)]
        stream_ids_crdt = base_ids_crdt + base_ids_crdt[:dupe_count]

        naive_user = 710_002
        bulk_user = 710_003

        # PDF p.5 filter-guarded upsert: { _id, updateTime: { $lt: event.updateTime } }, upsert=True -> E11000 on dupes!
        naive_e11000 = 0
        naive_inserted = 0
        t_naive_0 = time.perf_counter()
        for start in range(0, total_writes, batch_size):
            batch_ops = [
                UpdateOne(
                    {"_id": doc_id, "updateTime": {"$lt": now}},
                    {
                        "$set": {
                            "userId": naive_user,
                            "state": OPEN_STATE,
                            "stateDetails": "OFFLINE",
                            "updateTime": now,
                            "lastSource": "status",
                        },
                        "$setOnInsert": {
                            "tenantId": tenant_id,
                            "campaignId": SAMPLE_CAMPAIGN_UUID,
                            "definitionVersion": 7,
                            "createdAt": now,
                            "expirationTimestamp": expire_at,
                            "ttlDeleteAt": ttl_at,
                            "answersUpdateTime": EPOCH_0,
                        },
                    },
                    upsert=True,
                )
                for doc_id in stream_ids_naive[start : start + batch_size]
            ]
            try:
                res = coll.bulk_write(batch_ops, ordered=False)
                naive_inserted += int(res.upserted_count)
            except BulkWriteError as bwe:
                write_errors = bwe.details.get("writeErrors", [])
                naive_e11000 += sum(1 for e in write_errors if e.get("code") == 11000)
                naive_inserted += int(bwe.details.get("nUpserted", 0))
        naive_ms = round((time.perf_counter() - t_naive_0) * 1000.0, 2)

        # Recommended key-only pipeline bulk_write -> 0 E11000 errors!
        crdt_e11000 = 0
        crdt_upserted = 0
        crdt_matched = 0
        t_crdt_0 = time.perf_counter()
        for start in range(0, total_writes, batch_size):
            batch_ops = [
                build_crdt_upsert_op(
                    request_id=doc_id,
                    tenant_id=tenant_id,
                    user_id=bulk_user,
                    campaign_id=SAMPLE_CAMPAIGN_UUID,
                    state=OPEN_STATE,
                    update_time=now,
                    created_at=now,
                    expiration_timestamp=expire_at,
                    ttl_delete_at=ttl_at,
                )
                for doc_id in stream_ids_crdt[start : start + batch_size]
            ]
            try:
                res = coll.bulk_write(batch_ops, ordered=False)
                crdt_upserted += int(res.upserted_count)
                crdt_matched += int(res.matched_count)
            except BulkWriteError as bwe:
                write_errors = bwe.details.get("writeErrors", [])
                crdt_e11000 += sum(1 for e in write_errors if e.get("code") == 11000)
        crdt_ms = round((time.perf_counter() - t_crdt_0) * 1000.0, 2)

        assertions = [
            _assert(
                "crdt_preserves_newer_state",
                final_state == "ANSWERED",
                "state == 'ANSWERED' after stale T1 TARGETED replay",
                f"state={final_state!r}",
            ),
            _assert(
                "crdt_monotonic_answer_status",
                final_answer_status == "FULL",
                "answerStatus == 'FULL' (never downgraded to PARTIAL)",
                f"answerStatus={final_answer_status!r}",
            ),
            _assert(
                "answer_array_updated_and_1trip_matched_count",
                final_comment == "Updated answer at T3" and one_trip_answer_ok and omits_nulls,
                "T3 answers array applied, 1-trip matchedCount separates stale vs missing, unset fields omitted",
                f"comment={final_comment!r}, one_trip_ok={one_trip_answer_ok}, omits_nulls={omits_nulls}",
            ),
            _assert(
                "crdt_bulk_zero_e11000",
                crdt_e11000 == 0,
                "0 E11000 errors across 10,000 writes (20% dupes)",
                f"crdt_e11000_count={crdt_e11000}",
            ),
            _assert(
                "naive_insert_triggers_e11000",
                naive_e11000 > 0,
                "E11000 errors > 0 on PDF p.5 updateTime-in-filter upsert (expected ~2,000)",
                f"naive_e11000_count={naive_e11000}",
            ),
        ]

        ab_comparison = {
            "left_label": "PDF p.5 Filter-Guard Upsert (10k writes, 20% dupes)",
            "left_metrics": {
                "total_writes": total_writes,
                "e11000_errors": naive_e11000,
                "upserted_docs": naive_inserted,
                "elapsed_ms": naive_ms,
                "extra_findOne_on_answer_miss": "YES (2 round-trips)",
            },
            "right_label": "Key-Only Pipeline Upsert (10k writes, 20% dupes)",
            "right_metrics": {
                "total_writes": total_writes,
                "e11000_errors": crdt_e11000,
                "upserted_docs": crdt_upserted,
                "matched_replays": crdt_matched,
                "elapsed_ms": crdt_ms,
                "extra_findOne_on_answer_miss": "NO (1-trip matchedCount)",
                "final_state": final_state,
                "final_answer_status": final_answer_status,
            },
        }

        return _make_result(
            "scenario_3",
            t0,
            assertions,
            ab_comparison,
            {
                "part_a_crdt": {
                    "state": final_state,
                    "answerStatus": final_answer_status,
                    "final_comment": final_comment,
                    "one_trip_answer_ok": one_trip_answer_ok,
                    "omits_nulls": omits_nulls,
                },
                "part_b_bulk": {
                    "total_writes": total_writes,
                    "duplicate_writes": dupe_count,
                    "naive_e11000_count": naive_e11000,
                    "crdt_e11000_count": crdt_e11000,
                    "naive_ms": naive_ms,
                    "crdt_ms": crdt_ms,
                    "crdt_wps": round(total_writes / max(0.001, crdt_ms / 1000.0), 1),
                },
            },
        )
    finally:
        coll.delete_many({"tenantId": tenant_id})


# ---------------------------------------------------------------------------
# Scenario 4: Mixed Burst Baseline & SLA Verification
# ---------------------------------------------------------------------------
def run_mixed_sla_burst(db: Database | None = None) -> dict[str, Any]:
    t0 = time.perf_counter()
    db = db if db is not None else get_db()
    ensure_indexes(db)

    from app.burst import BurstConfig, BurstEngine  # Deferred so scenarios 1-3, 5-8 remain import-clean

    tenant_s4 = "tenant_burst_s4"
    engine = BurstEngine(db)
    cfg = BurstConfig(
        total_writes=15_000,
        target_rate_wps=1_500,
        batch_size=500,
        writer_workers=6,
        reader_workers=6,
        duplicate_ratio=0.15,
        write_concern="majority",
        tenant_id=tenant_s4,
        list_sla_ms=200.0,
        detail_sla_ms=100.0,
    )

    try:
        burst_res = engine.run_sync(cfg)
    finally:
        engine.cleanup(tenant_s4)

    error_count = int(burst_res.get("error_count", -1))
    list_reads = burst_res.get("list_reads", {})
    detail_reads = burst_res.get("detail_reads", {})
    list_p95 = float(list_reads.get("p95_ms", 9999.0))
    detail_p95 = float(detail_reads.get("p95_ms", 9999.0))
    list_count = int(list_reads.get("count", 0))
    detail_count = int(detail_reads.get("count", 0))

    assertions = [
        _assert(
            "zero_write_errors",
            error_count == 0 and int(burst_res.get("writes_completed", 0)) >= 15_000,
            "error_count == 0 and writes_completed >= 15000",
            f"error_count={error_count}, writes_completed={burst_res.get('writes_completed')}",
        ),
        _assert(
            "list_p95_under_200ms",
            list_count > 0 and list_p95 < 200.0,
            "list_reads.p95_ms < 200.0",
            f"p95_ms={list_p95} (count={list_count}, p50={list_reads.get('p50_ms')}, p99={list_reads.get('p99_ms')})",
        ),
        _assert(
            "detail_p95_under_100ms",
            detail_count > 0 and detail_p95 < 100.0,
            "detail_reads.p95_ms < 100.0",
            f"p95_ms={detail_p95} (count={detail_count}, p50={detail_reads.get('p50_ms')}, p99={detail_reads.get('p99_ms')})",
        ),
    ]

    ab_comparison = {
        "left_label": "SLA Targets (Workshop Mixed Workload)",
        "left_metrics": {
            "target_writes": 15_000,
            "target_rate_wps": 1_500,
            "list_p95_sla_ms": 200.0,
            "detail_p95_sla_ms": 100.0,
            "max_write_errors": 0,
        },
        "right_label": "Observed Mixed Burst Results",
        "right_metrics": {
            "writes_completed": burst_res.get("writes_completed"),
            "avg_wps": burst_res.get("avg_wps"),
            "error_count": error_count,
            "list_p95_ms": list_p95,
            "detail_p95_ms": detail_p95,
            "tier_assessment": burst_res.get("tier_assessment"),
        },
    }

    return _make_result("scenario_4", t0, assertions, ab_comparison, burst_res)


# ---------------------------------------------------------------------------
# Scenario 5: Lazy Hydration (user_hydration) & ClickHouse Backfill Race
# ---------------------------------------------------------------------------
class _PositiveOnlyHydrationCache:
    """LRU cache storing ONLY confirmed HYDRATED users (never caches misses or HYDRATING)."""

    def __init__(self, maxsize: int = 4096) -> None:
        self._maxsize = maxsize
        self._cache: OrderedDict[str, str] = OrderedDict()
        self.negative_entries = 0

    def is_hydrated(self, key: str) -> bool:
        status = self._cache.get(key)
        if status == "HYDRATED":
            self._cache.move_to_end(key)
            return True
        return False

    def put_positive(self, key: str, status: str) -> None:
        if status != "HYDRATED":
            return
        self._cache[key] = "HYDRATED"
        self._cache.move_to_end(key)
        while len(self._cache) > self._maxsize:
            self._cache.popitem(last=False)


def run_hydration_backfill_race(db: Database | None = None) -> dict[str, Any]:
    t0 = time.perf_counter()
    db = db if db is not None else get_db()
    ensure_indexes(db)
    hydration_coll = db["user_hydration"]
    campaigns_coll = db["user_campaigns"]
    now = datetime.now(timezone.utc)
    run_id = uuid.uuid4().hex[:10]
    tenant_id = resolve_tenant_uuid(f"tenant_s5_{run_id}")

    try:
        # Part A: Seed 500 HYDRATED users for isolated batch-vs-naive measurement
        user_ids = [720_000 + i for i in range(500)]
        hydration_docs = [
            {
                "_id": f"{tenant_id}:{uid}",
                "tenantId": tenant_id,
                "userId": uid,
                "status": "HYDRATED",
                "hydratedAt": now - timedelta(days=5),
                "lastSeenAt": now,
            }
            for uid in user_ids
        ]
        hydration_coll.insert_many(hydration_docs, ordered=False)

        # 1,000 events across the 500 users (2 events per user)
        events = [f"{tenant_id}:{user_ids[i % 500]}" for i in range(1000)]

        # Naive per-event lookup (1,000 DB round-trips)
        t_naive_0 = time.perf_counter()
        naive_queries = 0
        naive_hits = 0
        for key in events:
            naive_queries += 1
            doc = hydration_coll.find_one({"_id": key}, {"status": 1})
            if doc and doc.get("status") == "HYDRATED":
                naive_hits += 1
        naive_ms = round((time.perf_counter() - t_naive_0) * 1000.0, 2)

        # Positive-Only LRU + batched $in lookup
        pos_cache = _PositiveOnlyHydrationCache(maxsize=4096)

        def _resolve_batch(batch_keys: list[str]) -> tuple[int, int]:
            db_queries = 0
            accepted = 0
            missing: list[str] = []
            seen_missing: set[str] = set()
            for key in batch_keys:
                if pos_cache.is_hydrated(key):
                    accepted += 1
                elif key not in seen_missing:
                    seen_missing.add(key)
                    missing.append(key)

            hydrated_now: set[str] = set()
            if missing:
                db_queries += 1
                for doc in hydration_coll.find(
                    {"_id": {"$in": missing}, "status": "HYDRATED"},
                    {"_id": 1, "status": 1},
                ):
                    pos_cache.put_positive(doc["_id"], doc["status"])
                    hydrated_now.add(doc["_id"])

            for key in batch_keys:
                if key in hydrated_now:
                    accepted += 1
            return db_queries, accepted

        t_opt_0 = time.perf_counter()
        batched_cold_queries, cold_accepted = _resolve_batch(events)
        batched_cold_ms = round((time.perf_counter() - t_opt_0) * 1000.0, 2)

        t_warm_0 = time.perf_counter()
        batched_warm_queries, warm_accepted = _resolve_batch(events)
        batched_warm_ms = round((time.perf_counter() - t_warm_0) * 1000.0, 2)

        # Verify zero negative caching: unhydrated user -> immediately hydrated -> accepted on next event
        new_key = f"{tenant_id}:newly_hydrated_{run_id}"
        _q_miss, acc_before = _resolve_batch([new_key])
        hydration_coll.insert_one(
            {
                "_id": new_key,
                "schemaVersion": 1,
                "tenantId": tenant_id,
                "status": "HYDRATED",
                "hydratedAt": now,
                "lastSeenAt": now,
            }
        )
        _q_after, acc_after = _resolve_batch([new_key])
        newly_hydrated_accepted = (acc_before == 0) and (acc_after == 1) and (pos_cache.negative_entries == 0)

        # Part B: HYDRATING concurrency race (live Kafka ANSWERED vs slower ClickHouse TARGETED backfill)
        race_user = 729_999
        race_hydration_id = f"{tenant_id}:{race_user}"
        hydration_coll.insert_one(
            {
                "_id": race_hydration_id,
                "tenantId": tenant_id,
                "userId": race_user,
                "status": "HYDRATING",
                "leaseExpiresAt": now + timedelta(minutes=5),
                "lastSeenAt": now,
            }
        )

        race_req_id = uuid.uuid4()
        t_live = now - timedelta(seconds=10)
        t_backfill = now - timedelta(hours=2)
        expire_at = now + timedelta(days=30)
        ttl_at = expire_at + timedelta(hours=4)

        # 1. Live Kafka event arrives while user is HYDRATING (not dropped; routed via timestamp-guarded upsert)
        live_op = build_crdt_upsert_op(
            request_id=race_req_id,
            tenant_id=tenant_id,
            user_id=race_user,
            campaign_id=SAMPLE_CAMPAIGN_UUID,
            state="ANSWERED",
            update_time=t_live,
            created_at=t_backfill - timedelta(minutes=5),
            expiration_timestamp=expire_at,
            ttl_delete_at=ttl_at,
            answer_status="FULL",
            answers=[{"questionId": "mnTIaG4Fq0pwL_QO4StDx", "optionIds": ["15hrs_"], "comment": "Live answer"}],
            answers_update_time=t_live,
            last_source="answer",
        )
        campaigns_coll.bulk_write([live_op], ordered=False)

        # 2. Slower ClickHouse backfill row arrives afterward with older timestamp & stale TARGETED state
        backfill_op = build_crdt_upsert_op(
            request_id=race_req_id,
            tenant_id=tenant_id,
            user_id=race_user,
            campaign_id=SAMPLE_CAMPAIGN_UUID,
            state=OPEN_STATE,
            update_time=t_backfill,
            created_at=t_backfill - timedelta(minutes=5),
            expiration_timestamp=expire_at,
            ttl_delete_at=ttl_at,
            answer_status="PARTIAL",
            answers=[{"questionId": "mnTIaG4Fq0pwL_QO4StDx", "optionIds": ["rarely"], "comment": "Stale backfill"}],
            answers_update_time=t_backfill,
            last_source="status",
        )
        campaigns_coll.bulk_write([backfill_op], ordered=False)

        # Complete hydration lease
        hydration_coll.update_one(
            {"_id": race_hydration_id},
            {"$set": {"status": "HYDRATED", "hydratedAt": now}, "$unset": {"leaseExpiresAt": ""}},
        )

        final_doc = campaigns_coll.find_one({"_id": race_req_id, "tenantId": tenant_id, "userId": race_user}) or {}
        final_state = final_doc.get("state")
        final_answer_status = final_doc.get("answerStatus")

        assertions = [
            _assert(
                "naive_vs_batched_queries",
                naive_queries == 1000 and batched_cold_queries == 1 and batched_warm_queries == 0,
                "naive=1000 queries vs batched_cold=1 and batched_warm=0",
                f"naive={naive_queries}, batched_cold={batched_cold_queries}, batched_warm={batched_warm_queries}",
            ),
            _assert(
                "newly_hydrated_not_negative_cached",
                newly_hydrated_accepted,
                "newly hydrated user accepted immediately (0 negative cache entries)",
                f"accepted_before={acc_before}, accepted_after={acc_after}, neg_entries={pos_cache.negative_entries}",
            ),
            _assert(
                "hydrating_live_event_not_dropped",
                final_state == "ANSWERED" and final_answer_status == "FULL",
                "final_state == 'ANSWERED' and answerStatus == 'FULL' after stale backfill",
                f"final_state={final_state!r}, answerStatus={final_answer_status!r}",
            ),
        ]

        ab_comparison = {
            "left_label": "Naive Per-Event Lookup (No Cache / Unsynced)",
            "left_metrics": {
                "db_queries_1000_events": naive_queries,
                "elapsed_ms": naive_ms,
                "negative_cache_risk": "Stalls newly hydrated users",
                "backfill_overwrite_risk": "ClickHouse clobbers live ANSWERED",
            },
            "right_label": "Positive-Only LRU + Batched $in + Shared CRDT",
            "right_metrics": {
                "cold_batch_queries": batched_cold_queries,
                "warm_batch_queries": batched_warm_queries,
                "cold_ms": batched_cold_ms,
                "warm_ms": batched_warm_ms,
                "newly_hydrated_accepted": newly_hydrated_accepted,
                "race_final_state": final_state,
            },
        }

        return _make_result(
            "scenario_5",
            t0,
            assertions,
            ab_comparison,
            {
                "naive_queries": naive_queries,
                "naive_hits": naive_hits,
                "batched_cold_queries": batched_cold_queries,
                "cold_accepted": cold_accepted,
                "batched_warm_queries": batched_warm_queries,
                "warm_accepted": warm_accepted,
                "newly_hydrated_accepted": newly_hydrated_accepted,
                "final_state": final_state,
                "final_answer_status": final_answer_status,
            },
        )
    finally:
        hydration_coll.delete_many({"tenantId": tenant_id})
        campaigns_coll.delete_many({"tenantId": tenant_id})


# ---------------------------------------------------------------------------
# Scenario 6: Dynamic TTL & Late-Event Resurrection Guard
# ---------------------------------------------------------------------------
def run_dynamic_ttl_and_late_guard(db: Database | None = None) -> dict[str, Any]:
    t0 = time.perf_counter()
    db = db if db is not None else get_db()
    ensure_indexes(db)
    coll = db["user_campaigns"]
    defs_coll = db["campaign_definitions"]
    now = datetime.now(timezone.utc)
    run_id = uuid.uuid4().hex[:10]
    tenant_id = resolve_tenant_uuid(f"tenant_s6_{run_id}")
    user_id = 730_001

    # 1. Measure real retention mix in campaign_definitions and compute 10M-user footprint savings (~788 B avg)
    total_defs = defs_coll.count_documents({})
    defs_30d = defs_coll.count_documents({"retentionDays": {"$lte": 30}})
    defs_365d = max(0, total_defs - defs_30d)
    share_30d = (defs_30d / total_defs) if total_defs > 0 else 0.60
    # 30-day alert footprint vs 365-day static TTL -> ~12.17x savings for 30d slice
    slice_savings_x = round(365.0 / 30.0, 2)
    # Blended 10M-user footprint (788 B measured avg doc, ~57 docs/user/yr)
    static_10m_gb = round((10_000_000 * 57 * 788) / (1024**3), 1)
    dynamic_10m_gb = round(
        static_10m_gb * ((share_30d * (30.0 / 365.0)) + (1.0 - share_30d)),
        1,
    )

    # 2. Check idx_dynamic_ttl index metadata
    idx_info = coll.index_information()
    ttl_idx = idx_info.get("idx_dynamic_ttl", {})
    ttl_expire_after = ttl_idx.get("expireAfterSeconds")
    ttl_index_ok = ttl_expire_after == 0

    try:
        # 3. Seed 2 docs inside the 0-24h TTL jitter window (logically expired 5m ago, physical TTL in +6h)
        expired_logical = now - timedelta(minutes=5)
        future_ttl_delete = now + timedelta(hours=6)
        doc1_id = uuid.uuid4()
        doc2_id = uuid.uuid4()
        coll.insert_many(
            [
                {
                    "_id": doc1_id,
                    "tenantId": tenant_id,
                    "userExternalId": SAMPLE_USER_EXT_UUID,
                    "userId": user_id,
                    "campaignId": SAMPLE_CAMPAIGN_UUID,
                    "campaignNqlId": "outlook_outage",
                    "definitionVersion": 7,
                    "deviceLicenseUuid": None,
                    "state": OPEN_STATE,
                    "stateDetails": "OFFLINE",
                    "requestTimestamp": now - timedelta(days=30),
                    "createdAt": now - timedelta(days=30),
                    "expirationTimestamp": expired_logical,
                    "ttlDeleteAt": future_ttl_delete,
                    "updateTime": now - timedelta(days=30),
                    "answersUpdateTime": EPOCH_0,
                    "lastSource": "status",
                },
                {
                    "_id": doc2_id,
                    "tenantId": tenant_id,
                    "userExternalId": SAMPLE_USER_EXT_UUID,
                    "userId": user_id,
                    "campaignId": resolve_campaign_uuid(TENANT_DEMO, 3),
                    "campaignNqlId": "vpn_upgrade_check",
                    "definitionVersion": 7,
                    "deviceLicenseUuid": None,
                    "state": OPEN_STATE,
                    "stateDetails": "OFFLINE",
                    "requestTimestamp": now - timedelta(days=30),
                    "createdAt": now - timedelta(days=30),
                    "expirationTimestamp": expired_logical,
                    "ttlDeleteAt": future_ttl_delete,
                    "updateTime": now - timedelta(days=30),
                    "answersUpdateTime": EPOCH_0,
                    "lastSource": "status",
                },
            ],
            ordered=False,
        )

        physically_present = coll.count_documents({"tenantId": tenant_id, "userId": user_id})
        api_list_expired_count = coll.count_documents(
            {
                "tenantId": tenant_id,
                "userId": user_id,
                "expirationTimestamp": {"$gt": now},
            }
        )

        # Detail endpoint handler logic -> returns HTTP 410 Gone if expirationTimestamp <= now
        detail_doc = coll.find_one({"_id": doc1_id, "tenantId": tenant_id, "userId": user_id})
        if detail_doc is None or ensure_utc(detail_doc["expirationTimestamp"]) <= now:
            detail_status_code = 410
        else:
            detail_status_code = 200

        # 4. Late-event resurrection guard test
        stale_event_expire = now - timedelta(minutes=10)
        stale_created = now - timedelta(days=30, minutes=10)
        stale_event_at = now - timedelta(minutes=15)

        zombie_unguarded_id = uuid.uuid4()
        zombie_guarded_id = uuid.uuid4()

        def _ingest_late_event(req_id: uuid.UUID, *, use_expiry_guard: bool) -> bool:
            if use_expiry_guard and ensure_utc(stale_event_expire) <= now:
                return False  # Dropped at Kafka consumer guard before DB write
            op = build_crdt_upsert_op(
                request_id=req_id,
                tenant_id=tenant_id,
                user_id=user_id,
                campaign_id=SAMPLE_CAMPAIGN_UUID,
                state=OPEN_STATE,
                update_time=stale_event_at,
                created_at=stale_created,
                expiration_timestamp=stale_event_expire,
                ttl_delete_at=now + timedelta(hours=4),
            )
            coll.bulk_write([op], ordered=False)
            return True

        _ingest_late_event(zombie_unguarded_id, use_expiry_guard=False)
        _ingest_late_event(zombie_guarded_id, use_expiry_guard=True)

        unguarded_resurrected_count = coll.count_documents({"_id": zombie_unguarded_id, "tenantId": tenant_id})
        guarded_resurrected_count = coll.count_documents({"_id": zombie_guarded_id, "tenantId": tenant_id})

        assertions = [
            _assert(
                "ttl_index_present",
                ttl_index_ok,
                "idx_dynamic_ttl has expireAfterSeconds == 0",
                f"expireAfterSeconds={ttl_expire_after!r}, key={ttl_idx.get('key')}",
            ),
            _assert(
                "api_hides_expired_in_jitter_window",
                api_list_expired_count == 0 and detail_status_code == 410 and physically_present == 2,
                "api_list_expired_count == 0 and detail_status_code == 410 (while 2 docs sit in 24h jitter window)",
                f"physically_present={physically_present}, api_list_count={api_list_expired_count}, detail_status={detail_status_code}",
            ),
            _assert(
                "consumer_guard_drops_late_event",
                guarded_resurrected_count == 0 and unguarded_resurrected_count == 1,
                "guarded_resurrected_count == 0 while unguarded_resurrected_count == 1",
                f"guarded={guarded_resurrected_count}, unguarded={unguarded_resurrected_count}",
            ),
        ]

        ab_comparison = {
            "left_label": "Static 365d TTL + Unguarded Consumer",
            "left_metrics": {
                "10m_user_est_gb": static_10m_gb,
                "30d_alert_retention_days": 365,
                "zombie_resurrections": unguarded_resurrected_count,
                "jitter_window_leak_if_unfiltered": physically_present,
            },
            "right_label": "Dynamic TTL (0s) + logicalExpireAt Guard",
            "right_metrics": {
                "10m_user_est_gb": dynamic_10m_gb,
                "30d_slice_savings": f"~{slice_savings_x}x smaller",
                "zombie_resurrections": guarded_resurrected_count,
                "api_list_expired_visible": api_list_expired_count,
                "detail_http_status": detail_status_code,
            },
        }

        return _make_result(
            "scenario_6",
            t0,
            assertions,
            ab_comparison,
            {
                "retention_mix": {
                    "total_defs": total_defs,
                    "defs_30d": defs_30d,
                    "defs_365d": defs_365d,
                    "share_30d": round(share_30d, 3),
                    "slice_savings_factor": slice_savings_x,
                    "static_10m_gb": static_10m_gb,
                    "dynamic_10m_gb": dynamic_10m_gb,
                },
                "ttl_index": ttl_idx,
                "physically_present_in_jitter": physically_present,
                "api_list_expired_count": api_list_expired_count,
                "detail_status_code": detail_status_code,
                "unguarded_resurrected_count": unguarded_resurrected_count,
                "guarded_resurrected_count": guarded_resurrected_count,
            },
        )
    finally:
        coll.delete_many({"tenantId": tenant_id})


# ---------------------------------------------------------------------------
# Scenario 7: Dual-Lane POST /answers & Read-Path Optimization
# ---------------------------------------------------------------------------
def run_dual_lane_answers_and_read_opt(db: Database | None = None) -> dict[str, Any]:
    t0 = time.perf_counter()
    db = db if db is not None else get_db()
    ensure_indexes(db)
    coll = db["user_campaigns"]
    now = datetime.now(timezone.utc)
    run_id = uuid.uuid4().hex[:10]
    tenant_id = resolve_tenant_uuid(f"tenant_s7_{run_id}")

    def _build_bulk_batches(user_base: int, num_batches: int = 10, batch_size: int = 500) -> list[list[Any]]:
        batches: list[list[Any]] = []
        expire_at = now + timedelta(days=30)
        ttl_at = expire_at + timedelta(hours=3)
        for b in range(num_batches):
            ops = [
                build_crdt_upsert_op(
                    request_id=uuid.uuid4(),
                    tenant_id=tenant_id,
                    user_id=user_base + ((b * batch_size + j) % 250),
                    campaign_id=SAMPLE_CAMPAIGN_UUID,
                    state=OPEN_STATE,
                    update_time=now,
                    created_at=now - timedelta(minutes=1),
                    expiration_timestamp=expire_at,
                    ttl_delete_at=ttl_at,
                )
                for j in range(batch_size)
            ]
            batches.append(ops)
        return batches

    try:
        # Seed interactive target docs for shared vs fast-lane comparison
        shared_req_id = uuid.uuid4()
        fast_req_id = uuid.uuid4()
        shared_user = 740_001
        fast_user = 740_002
        expire_at = now + timedelta(days=30)
        ttl_at = expire_at + timedelta(hours=3)
        ans_payload = [
            {"questionId": "mnTIaG4Fq0pwL_QO4StDx", "optionIds": ["15hrs_"], "comment": None},
            {"questionId": "w1rtq09e_1uY0lrOoKDaH", "optionIds": [], "comment": "Instant fast-lane answer"},
        ]

        coll.bulk_write(
            [
                build_crdt_upsert_op(
                    request_id=shared_req_id,
                    tenant_id=tenant_id,
                    user_id=shared_user,
                    campaign_id=SAMPLE_CAMPAIGN_UUID,
                    state=OPEN_STATE,
                    update_time=now - timedelta(minutes=2),
                    created_at=now - timedelta(minutes=2),
                    expiration_timestamp=expire_at,
                    ttl_delete_at=ttl_at,
                ),
                build_crdt_upsert_op(
                    request_id=fast_req_id,
                    tenant_id=tenant_id,
                    user_id=fast_user,
                    campaign_id=SAMPLE_CAMPAIGN_UUID,
                    state=OPEN_STATE,
                    update_time=now - timedelta(minutes=2),
                    created_at=now - timedelta(minutes=2),
                    expiration_timestamp=expire_at,
                    ttl_delete_at=ttl_at,
                ),
            ],
            ordered=False,
        )

        # --- Lane 1: Shared FIFO Queue (5,000 bulk ops ahead of interactive POST /answers) ---
        shared_batches = _build_bulk_batches(741_000, num_batches=10, batch_size=500)
        shared_answer_op = build_crdt_upsert_op(
            request_id=shared_req_id,
            tenant_id=tenant_id,
            user_id=shared_user,
            campaign_id=SAMPLE_CAMPAIGN_UUID,
            state="ANSWERED",
            update_time=now,
            created_at=now - timedelta(minutes=2),
            expiration_timestamp=expire_at,
            ttl_delete_at=ttl_at,
            answer_status="FULL",
            answers=ans_payload,
            answers_update_time=now,
            last_source="answer",
        )

        shared_q: queue.Queue[list[Any] | None] = queue.Queue()
        for batch in shared_batches:
            shared_q.put(batch)
        shared_q.put([shared_answer_op])
        shared_q.put(None)

        shared_started = threading.Event()
        shared_done_ts: list[float] = []

        def _shared_worker() -> None:
            first = True
            while True:
                ops = shared_q.get()
                if ops is None:
                    shared_q.task_done()
                    break
                if first:
                    shared_started.set()
                    first = False
                coll.bulk_write(ops, ordered=False)
                shared_q.task_done()
            shared_done_ts.append(time.perf_counter())

        t_shared_submit = time.perf_counter()
        sw = threading.Thread(target=_shared_worker, daemon=True)
        sw.start()
        shared_started.wait(timeout=5.0)
        shared_reload_doc = coll.find_one({"_id": shared_req_id, "tenantId": tenant_id, "userId": shared_user}) or {}
        shared_reload_state = shared_reload_doc.get("state")
        sw.join(timeout=30.0)
        shared_total_drain_ms = round(((shared_done_ts[0] if shared_done_ts else time.perf_counter()) - t_shared_submit) * 1000.0, 2)

        # --- Lane 2: Dual-Lane (5,000 bulk ops on bulk worker + isolated fast-lane worker) ---
        dual_batches = _build_bulk_batches(742_000, num_batches=10, batch_size=500)
        fast_answer_op = build_crdt_upsert_op(
            request_id=fast_req_id,
            tenant_id=tenant_id,
            user_id=fast_user,
            campaign_id=SAMPLE_CAMPAIGN_UUID,
            state="ANSWERED",
            update_time=now,
            created_at=now - timedelta(minutes=2),
            expiration_timestamp=expire_at,
            ttl_delete_at=ttl_at,
            answer_status="FULL",
            answers=ans_payload,
            answers_update_time=now,
            last_source="answer",
        )

        bulk_q: queue.Queue[list[Any] | None] = queue.Queue()
        for batch in dual_batches:
            bulk_q.put(batch)
        bulk_q.put(None)

        bulk_started = threading.Event()

        def _bulk_worker() -> None:
            first = True
            while True:
                ops = bulk_q.get()
                if ops is None:
                    bulk_q.task_done()
                    break
                if first:
                    bulk_started.set()
                    first = False
                coll.bulk_write(ops, ordered=False)
                bulk_q.task_done()

        bw = threading.Thread(target=_bulk_worker, daemon=True)
        bw.start()
        bulk_started.wait(timeout=5.0)

        t_fast_0 = time.perf_counter()
        coll.bulk_write([fast_answer_op], ordered=False)
        fast_lane_persist_ms = round((time.perf_counter() - t_fast_0) * 1000.0, 2)

        fast_reload_doc = coll.find_one({"_id": fast_req_id, "tenantId": tenant_id, "userId": fast_user}) or {}
        fast_reload_state = fast_reload_doc.get("state")
        bw.join(timeout=30.0)

        # --- Part B: Read-Path Optimizations ---
        # 1. List Projection (exclude embedded answers array) vs Full Document BSON size
        answered_filter = {"tenantId": TENANT_DEMO, "userId": POWER_USER_1, "state": "ANSWERED"}
        full_docs = list(coll.find(answered_filter).limit(25))
        proj_docs = list(coll.find(answered_filter, {"answers": 0}).limit(25))
        full_doc_bytes = _bson_size(full_docs)
        projected_bytes = _bson_size(proj_docs)
        savings_pct = round(((full_doc_bytes - projected_bytes) / full_doc_bytes) * 100.0, 2) if full_doc_bytes else 0.0

        # 2. campaign_definitions LRU cache hit rate across 200 inbox reads (exact PDF p.6 composite _id)
        definition_cache.clear()
        inbox_def_ids = [
            campaign_def_key(TENANT_DEMO, resolve_campaign_uuid(TENANT_DEMO, i), 7)
            for i in range(1, 11)
        ]
        for _ in range(200):
            definition_cache.get_many(db, inbox_def_ids)
        cache_stats = definition_cache.stats()
        cache_hit_rate = float(cache_stats["hit_rate"])

        # 3. Weak ETag 304 Not Modified matching using real `updateTime`
        def _weak_etag(doc: dict[str, Any]) -> str:
            basis = f"{doc.get('_id')}|{ensure_utc(doc['updateTime']).isoformat()}|{doc.get('answerStatus', '')}"
            digest = hashlib.sha256(basis.encode("utf-8")).hexdigest()[:16]
            return f'W/"{digest}"'

        etag_before = _weak_etag(fast_reload_doc)
        etag_same_on_repeat = _weak_etag(
            coll.find_one({"_id": fast_req_id, "tenantId": tenant_id, "userId": fast_user}) or fast_reload_doc
        )
        etag_304_matched = etag_before == etag_same_on_repeat

        mutated_doc = dict(fast_reload_doc)
        mutated_doc["updateTime"] = ensure_utc(fast_reload_doc["updateTime"]) + timedelta(seconds=1)
        etag_after_mutation = _weak_etag(mutated_doc)
        etag_invalidated_on_change = etag_after_mutation != etag_before

        assertions = [
            _assert(
                "shared_lane_stale_read",
                shared_reload_state == OPEN_STATE,
                "shared_reload_state == 'TARGETED' (blocked behind 5,000-op bulk queue)",
                f"shared_reload_state={shared_reload_state!r} (queue drain took {shared_total_drain_ms} ms)",
            ),
            _assert(
                "fast_lane_ryow_ok",
                fast_reload_state == "ANSWERED" and fast_lane_persist_ms < 2000.0,
                "fast_reload_state == 'ANSWERED' and fast_lane_persist_ms < 2000.0 ms",
                f"fast_reload_state={fast_reload_state!r}, fast_lane_persist_ms={fast_lane_persist_ms}",
            ),
            _assert(
                "projection_reduces_payload",
                projected_bytes > 0 and projected_bytes < full_doc_bytes,
                "projected_bytes < full_doc_bytes (excluding embedded answers array)",
                f"projected_bytes={projected_bytes}, full_doc_bytes={full_doc_bytes} (-{savings_pct}%)",
            ),
            _assert(
                "definition_cache_hit_rate_ok",
                cache_hit_rate >= 0.99,
                "definition_cache hit_rate >= 0.99 across 200 inbox reads",
                f"hit_rate={cache_hit_rate} (hits={cache_stats['hits']}, misses={cache_stats['misses']})",
            ),
            _assert(
                "etag_304_ok",
                etag_304_matched and etag_invalidated_on_change,
                "Weak ETag matches 304 on repeat read and changes on updateTime mutation",
                f"etag_304_matched={etag_304_matched}, invalidated_on_change={etag_invalidated_on_change}",
            ),
        ]

        ab_comparison = {
            "left_label": "Shared Queue + Unoptimized Reads",
            "left_metrics": {
                "reload_state_after_submit": shared_reload_state,
                "queue_drain_ms": shared_total_drain_ms,
                "full_list_25_docs_bytes": full_doc_bytes,
                "def_cache_hit_rate": 0.0,
                "etag_304_savings": "0%",
            },
            "right_label": "Dual-Lane Fast Write + Read Optimizations",
            "right_metrics": {
                "reload_state_after_submit": fast_reload_state,
                "fast_lane_persist_ms": fast_lane_persist_ms,
                "projected_list_25_docs_bytes": projected_bytes,
                "projection_savings_pct": savings_pct,
                "def_cache_hit_rate": cache_hit_rate,
                "etag_304_matched": etag_304_matched,
            },
        }

        return _make_result(
            "scenario_7",
            t0,
            assertions,
            ab_comparison,
            {
                "shared_reload_state": shared_reload_state,
                "shared_total_drain_ms": shared_total_drain_ms,
                "fast_reload_state": fast_reload_state,
                "fast_lane_persist_ms": fast_lane_persist_ms,
                "full_doc_bytes": full_doc_bytes,
                "projected_bytes": projected_bytes,
                "projection_savings_pct": savings_pct,
                "definition_cache_stats": cache_stats,
                "etag_before": etag_before,
                "etag_after_mutation": etag_after_mutation,
                "etag_304_matched": etag_304_matched,
            },
        )
    finally:
        coll.delete_many({"tenantId": tenant_id})


# ---------------------------------------------------------------------------
# Scenario 8: 1-Year Working Set (11x) & MongoDB vs DynamoDB/ClickHouse Matrix
# ---------------------------------------------------------------------------
ARCHITECTURE_MATRIX: dict[str, Any] = {
    "mongodb_vs_dynamodb": [
        {
            "criterion": "Dynamic Multi-Question Surveys",
            "mongodb": "Native flexible BSON docs (16 MB limit), nested answers map, dot-notation per-question updates",
            "dynamodb": "400 KB item limit; complex nested conditional updates require rigid attribute mapping",
        },
        {
            "criterion": "Filtered & Unfiltered Cursor Paging",
            "mongodb": "Single compound ESR index {tenantId, userId, createdAt, _id} serves IN_PROGRESS, DONE, and All",
            "dynamodb": "Requires multiple GSIs (duplicating storage & WCU spend) for distinct filter/sort shapes",
        },
        {
            "criterion": "1M-User Single-Tenant Bursts",
            "mongodb": "bulkWrite(..., ordered=False) absorbs 5,000 w/s smoothly without single-key partition throttling",
            "dynamodb": "Hot-partition throttling risk (1,000 WCU/partition ceiling) or steep On-Demand burst cost",
        },
        {
            "criterion": "Idempotent Out-of-Order Upserts",
            "mongodb": "Aggregation-pipeline updates + monotonic guards inside bulkWrite batches",
            "dynamodb": "BatchWriteItem does NOT support ConditionExpression — forces single-item UpdateItem calls",
        },
        {
            "criterion": "Operational Fit at Nexthink",
            "mongodb": "Matches existing Spark/Cockpit MongoDB standards; future Atlas Search/Vector in one platform",
            "dynamodb": "Adds a second operational DB, separate IAM/GSI governance, and OpenSearch stitching",
        },
    ],
    "clickhouse_vs_mongodb": [
        {
            "dimension": "Primary Role (CQRS)",
            "clickhouse": "8-year analytical source of truth: CISO/CIO OLAP reporting & AI text analysis",
            "mongodb": "1-year hot operational store: Spark interactive inbox (<200 ms list, <100 ms detail)",
        },
        {
            "dimension": "Single-Document Mutations",
            "clickhouse": "MergeTree mutations (ALTER UPDATE / ReplacingMergeTree) are heavy and asynchronous",
            "mongodb": "Atomic in-place CRDT updates (IN_PROGRESS -> ANSWERED, per-question answers.q1)",
        },
        {
            "dimension": "Per-Document Dynamic Expiry",
            "clickhouse": "Coarse partition-level TTL only",
            "mongodb": "Native per-document TTL index on ttlDeleteAt (expireAfterSeconds: 0) for 30d vs 365d mix",
        },
    ],
    "standard_vs_timeseries": {
        "verdict": "Standard Collection (user_campaigns) — Do NOT use Time Series",
        "reason": (
            "Time Series collections pack immutable append-only telemetry into compressed internal buckets; "
            "user_campaigns is heavily mutable (state transitions, per-question answers, ClickHouse backfill merges)."
        ),
    },
}


def run_working_set_and_arch_matrix(db: Database | None = None) -> dict[str, Any]:
    t0 = time.perf_counter()
    db = db if db is not None else get_db()
    ensure_indexes(db)
    coll = db["user_campaigns"]
    now = datetime.now(timezone.utc)

    def _bench_window(user_id: int, days_window: int, iterations: int = 100) -> dict[str, Any]:
        cutoff = now - timedelta(days=days_window)
        query = {
            "tenantId": TENANT_DEMO,
            "userId": user_id,
            "state": {"$in": list(VISIBLE_STATES)},
            "createdAt": {"$gte": cutoff},
        }
        sort_spec = [("createdAt", -1), ("_id", -1)]

        # Warm-up query
        sample_docs = list(coll.find(query, {"answers": 0}).sort(sort_spec).limit(50))
        payload_kb = round(_bson_size(sample_docs) / 1024.0, 2)

        exp = coll.find(query, {"answers": 0}).sort(sort_spec).limit(50).explain()
        es = exp.get("executionStats", {})

        latencies: list[float] = []
        for _ in range(iterations):
            q0 = time.perf_counter()
            list(coll.find(query, {"answers": 0}).sort(sort_spec).limit(50))
            latencies.append((time.perf_counter() - q0) * 1000.0)

        latencies.sort()
        return {
            "user_id": user_id,
            "days_window": days_window,
            "iterations": iterations,
            "docs_returned": len(sample_docs),
            "payload_kb": payload_kb,
            "totalDocsExamined": int(es.get("totalDocsExamined", 0)),
            "p50_ms": _percentile(latencies, 50.0),
            "p95_ms": _percentile(latencies, 95.0),
            "p99_ms": _percentile(latencies, 99.0),
        }

    m_30d = _bench_window(DEMO_USER_STANDARD, 30, iterations=100)
    m_1yr = _bench_window(DEMO_USER_STANDARD, 365, iterations=100)
    m_pu_1yr = _bench_window(POWER_USER_1, 365, iterations=100)

    assertions = [
        _assert(
            "thirty_day_p95_under_200ms",
            m_30d["p95_ms"] < 200.0,
            "demo_user_standard 30d p95 < 200.0 ms",
            f"p95_ms={m_30d['p95_ms']} (docs={m_30d['docs_returned']})",
        ),
        _assert(
            "one_year_p95_under_200ms",
            m_1yr["p95_ms"] < 200.0,
            "demo_user_standard 1yr p95 < 200.0 ms",
            f"p95_ms={m_1yr['p95_ms']} (docs={m_1yr['docs_returned']})",
        ),
        _assert(
            "power_user_1yr_p95_under_200ms",
            m_pu_1yr["p95_ms"] < 200.0,
            "power_user_1 1yr (600+ docs, limit=50) p95 < 200.0 ms",
            f"p95_ms={m_pu_1yr['p95_ms']} (docs={m_pu_1yr['docs_returned']}, examined={m_pu_1yr['totalDocsExamined']})",
        ),
    ]

    ab_comparison = {
        "left_label": "30-Day Working Set vs DynamoDB/ClickHouse Alternatives",
        "left_metrics": {
            "std_30d_docs": m_30d["docs_returned"],
            "std_30d_p95_ms": m_30d["p95_ms"],
            "std_30d_payload_kb": m_30d["payload_kb"],
            "dynamodb_limitation": "BatchWriteItem lacks ConditionExpression + GSI sprawl",
            "clickhouse_limitation": "Heavy MergeTree mutations; not built for 1k r/s point updates",
        },
        "right_label": "1-Year MongoDB Atlas Working Set (11x Expansion)",
        "right_metrics": {
            "std_1yr_docs": m_1yr["docs_returned"],
            "std_1yr_p95_ms": m_1yr["p95_ms"],
            "std_1yr_payload_kb": m_1yr["payload_kb"],
            "power_user_1yr_p95_ms": m_pu_1yr["p95_ms"],
            "collection_verdict": "Standard Collection + ESR Index (Not Time Series)",
        },
    }

    return _make_result(
        "scenario_8",
        t0,
        assertions,
        ab_comparison,
        {
            "benchmarks": {
                "thirty_day_standard": m_30d,
                "one_year_standard": m_1yr,
                "one_year_power_user": m_pu_1yr,
            },
            "architecture_matrix": ARCHITECTURE_MATRIX,
        },
    )


# ---------------------------------------------------------------------------
# Dispatcher & Suite Runner
# ---------------------------------------------------------------------------
_RUNNERS: dict[str, Callable[[Database | None], dict[str, Any]]] = {
    "scenario_1": run_esr_explain_ab,
    "scenario_2": run_keyset_paging,
    "scenario_3": run_bulk_upsert_ab,
    "scenario_4": run_mixed_sla_burst,
    "scenario_5": run_hydration_backfill_race,
    "scenario_6": run_dynamic_ttl_and_late_guard,
    "scenario_7": run_dual_lane_answers_and_read_opt,
    "scenario_8": run_working_set_and_arch_matrix,
}


def normalize_scenario_id(scenario_id: str) -> str:
    raw = str(scenario_id).strip().lower()
    if raw.isdigit() and f"scenario_{raw}" in _RUNNERS:
        return f"scenario_{raw}"
    if raw in _RUNNERS:
        return raw
    raise ValueError(f"Unknown scenario_id={scenario_id!r}. Valid values: 1..8 or scenario_1..scenario_8")


def run_scenario(scenario_id: str, db: Database | None = None) -> dict[str, Any]:
    canonical = normalize_scenario_id(scenario_id)
    runner = _RUNNERS[canonical]
    return runner(db=db)


def run_all_scenarios(db: Database | None = None) -> dict[str, Any]:
    t0 = time.perf_counter()
    target_db = db if db is not None else get_db()
    results = [run_scenario(meta["id"], db=target_db) for meta in SCENARIO_METADATA]
    total_duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    all_passed = all(bool(r["passed"]) for r in results)
    return {
        "all_passed": all_passed,
        "total_duration_ms": total_duration_ms,
        "results": results,
    }
