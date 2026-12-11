"""FastAPI presenter UI & API server for Nexthink Engage / Spark MongoDB Atlas Workshop Demo."""

from __future__ import annotations

import json
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import Body, FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from pymongo import MongoClient
from pymongo.errors import PyMongoError

_DEMO_DIR = Path(__file__).resolve().parent
if str(_DEMO_DIR) not in sys.path:
    sys.path.insert(0, str(_DEMO_DIR))

from app.burst import BURST_PRESETS, BurstConfig, BurstEngine  # noqa: E402
from app.config import (  # noqa: E402
    CRITIQUE_FILE,
    STATIC_DIR,
    get_settings,
    mask_mongodb_uri,
    reload_settings,
    reset_runtime_connection,
    set_runtime_connection,
)
from app.db import close_client, definition_cache, detect_topology, ensure_indexes, get_client, get_db  # noqa: E402
from seed import seed_database  # noqa: E402

app = FastAPI(
    title="Nexthink Engage / Spark MongoDB Atlas Workshop Demo",
    version="2.0.0",
    description="1-click workshop scenarios, 5,000 w/s burst SLA lab, and architecture matrix.",
)

STATIC_DIR.mkdir(parents=True, exist_ok=True)
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

_engine_lock = threading.Lock()
_burst_engine: BurstEngine | None = None
_records_lock = threading.Lock()
_RECORDS_FILE = _DEMO_DIR / "benchmark_results.json"


def _load_benchmark_records() -> list[dict[str, Any]]:
    with _records_lock:
        if not _RECORDS_FILE.exists():
            return []
        try:
            data = json.loads(_RECORDS_FILE.read_text(encoding="utf-8"))
            return data if isinstance(data, list) else []
        except Exception:
            return []


def _save_benchmark_records(records: list[dict[str, Any]]) -> None:
    with _records_lock:
        _RECORDS_FILE.write_text(json.dumps(records, indent=2), encoding="utf-8")


def _record_burst_completion(snapshot: dict[str, Any]) -> None:
    """Persist completed/stopped burst run metadata & SLA metrics for slide deck reuse."""
    if not snapshot or int(snapshot.get("writes_completed", 0)) <= 0:
        return
    settings = get_settings()
    cfg = snapshot.get("config") or {}
    lr = snapshot.get("list_reads") or {}
    dr = snapshot.get("detail_reads") or {}
    rtt = float(snapshot.get("baseline_rtt_ms") or 0.0)
    db_sla_pass = (
        int(snapshot.get("error_count", 0)) == 0
        and bool(lr.get("est_db_sla_pass", lr.get("sla_pass", False)))
        and bool(dr.get("est_db_sla_pass", dr.get("sla_pass", False)))
    )
    record = {
        "id": uuid.uuid4().hex[:10],
        "recorded_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "cluster_tier": str(cfg.get("cluster_tier") or ("Atlas M30" if settings.is_atlas else "Local")),
        "test_label": str(cfg.get("test_label") or "Custom Burst"),
        "connection_mode": "Atlas" if settings.is_atlas else "Local MongoDB",
        "masked_uri": mask_mongodb_uri(settings.mongodb_uri),
        "db_name": settings.demo_db,
        "status": snapshot.get("status", "completed"),
        "elapsed_sec": snapshot.get("elapsed_sec", 0.0),
        "writes_completed": int(snapshot.get("writes_completed", 0)),
        "target_writes": int(snapshot.get("target_writes", 0)),
        "target_rate_wps": int(cfg.get("target_rate_wps", 0)),
        "avg_wps": float(snapshot.get("avg_wps", 0.0)),
        "batch_size": int(cfg.get("batch_size", 0)),
        "writer_workers": int(cfg.get("writer_workers", 0)),
        "reader_workers": int(cfg.get("reader_workers", 0)),
        "duplicate_ratio": float(cfg.get("duplicate_ratio", 0.0)),
        "write_concern": str(cfg.get("write_concern", "majority")),
        "error_count": int(snapshot.get("error_count", 0)),
        "baseline_rtt_ms": rtt,
        "list_reads_count": int(lr.get("count", 0)),
        "list_p95_raw_ms": float(lr.get("p95_ms", 0.0)),
        "list_p95_est_db_ms": float(lr.get("est_db_p95_ms", lr.get("p95_ms", 0.0))),
        "detail_reads_count": int(dr.get("count", 0)),
        "detail_p95_raw_ms": float(dr.get("p95_ms", 0.0)),
        "detail_p95_est_db_ms": float(dr.get("est_db_p95_ms", dr.get("p95_ms", 0.0))),
        "raw_sla_pass": bool(snapshot.get("overall_sla_pass", False)),
        "est_db_sla_pass": db_sla_pass,
        "tier_assessment": str(snapshot.get("tier_assessment", "")),
    }
    records = _load_benchmark_records()
    records.insert(0, record)
    _save_benchmark_records(records[:100])


def _get_burst_engine() -> BurstEngine:
    global _burst_engine
    if _burst_engine is None:
        with _engine_lock:
            if _burst_engine is None:
                _burst_engine = BurstEngine(get_db(), on_complete=_record_burst_completion)
    return _burst_engine


def _scenarios_mod() -> Any:
    from app import scenarios as mod

    return mod


class SeedRequest(BaseModel):
    count: int = Field(default=250_000, ge=100, le=500_000)
    drop: bool = False
    if_empty: bool = False


class BurstCleanupRequest(BaseModel):
    tenant_id: str = "tenant_burst"


class ConnectionUpdateRequest(BaseModel):
    uri: str = Field(..., min_length=10)
    db_name: str | None = None
    ensure_indexes_now: bool = True


class ConnectionTestRequest(BaseModel):
    uri: str | None = None
    db_name: str | None = None


def _reset_burst_engine_if_idle() -> None:
    global _burst_engine
    with _engine_lock:
        if _burst_engine is not None:
            st = _burst_engine.get_status()
            if st.get("status") == "running":
                raise HTTPException(
                    status_code=409,
                    detail="Stop the active burst before switching MongoDB clusters.",
                )
            _burst_engine = None


@app.get("/")
def serve_index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html", headers={"Cache-Control": "no-store"})


@app.get("/api/health")
def api_health() -> dict[str, Any]:
    settings = get_settings()
    client = get_client()
    topology = detect_topology(client, uri=settings.mongodb_uri)
    return {
        "ok": True,
        "db_connected": topology != "disconnected",
        "topology": topology,
        "db_name": settings.demo_db,
    }


@app.get("/api/overview")
def api_overview() -> dict[str, Any]:
    settings = get_settings()
    client = get_client()
    db = get_db()
    topology = detect_topology(client, uri=settings.mongodb_uri)
    masked_uri = mask_mongodb_uri(settings.mongodb_uri)
    connection_mode = "Atlas" if settings.is_atlas else "Local MongoDB"

    collections: dict[str, int] = {
        "user_campaigns": 0,
        "campaign_definitions": 0,
        "user_hydration": 0,
    }
    avg_doc_bytes = 0.0
    indexes: dict[str, list[dict[str, Any]]] = {
        "user_campaigns": [],
        "user_hydration": [],
    }

    if topology != "disconnected":
        try:
            collections["user_campaigns"] = db["user_campaigns"].count_documents({})
            collections["campaign_definitions"] = db["campaign_definitions"].count_documents({})
            collections["user_hydration"] = db["user_hydration"].count_documents({})

            if collections["user_campaigns"] > 0:
                stats = db.command("collStats", "user_campaigns")
                avg_doc_bytes = round(float(stats.get("avgObjSize", 0.0)), 1)

            for coll_name in ("user_campaigns", "user_hydration"):
                idx_info = db[coll_name].index_information()
                idx_list = []
                for idx_name, spec in idx_info.items():
                    entry: dict[str, Any] = {
                        "name": idx_name,
                        "key": spec.get("key", []),
                    }
                    if "expireAfterSeconds" in spec:
                        entry["expireAfterSeconds"] = spec["expireAfterSeconds"]
                    if "partialFilterExpression" in spec:
                        entry["partialFilterExpression"] = spec["partialFilterExpression"]
                    idx_list.append(entry)
                indexes[coll_name] = idx_list
        except PyMongoError as exc:
            raise HTTPException(status_code=503, detail=f"Database error: {exc}") from exc

    return {
        "db_connected": topology != "disconnected",
        "topology": topology,
        "connection_mode": connection_mode,
        "masked_uri": masked_uri,
        "db_name": settings.demo_db,
        "collections": collections,
        "avg_doc_bytes": avg_doc_bytes,
        "indexes": indexes,
        "architecture_context": {
            "global_users_ceiling": "35.76M total across 10 regions (confirm active Spark % vs. 10M)",
            "aws_cells": "Isolated single-region AWS cells (top 5 regions hold 74% of users)",
            "largest_cell": "Region 1: 7.42M total (20.8% share, ~333 GB uncompressed at 788 B x 57/yr)",
            "operational_store": "MongoDB Atlas (1-year hot operational store, ~57 docs/user/yr, ~788 B measured avg doc)",
            "analytics_store": "ClickHouse (8-year analytical truth, CISO/CIO reporting, AI text analysis)",
            "burst_target": "300,000 writes/min (5,000 writes/sec) @ w: majority",
            "read_slas": {
                "list_p95_ms": 200,
                "detail_p95_ms": 100,
            },
        },
    }


@app.post("/api/connection/test")
def api_test_connection(req: ConnectionTestRequest = Body(default=ConnectionTestRequest())) -> dict[str, Any]:
    prev_settings = get_settings()
    raw_uri = (req.uri or "").strip()
    using_custom = bool(raw_uri)

    if not using_custom:
        fresh_settings = reload_settings(override_env=True)
        if fresh_settings.mongodb_uri != prev_settings.mongodb_uri or fresh_settings.demo_db != prev_settings.demo_db:
            _reset_burst_engine_if_idle()
            close_client()
            definition_cache.clear()
        cur_settings = fresh_settings
    else:
        cur_settings = prev_settings

    target_uri = raw_uri if using_custom else cur_settings.mongodb_uri
    target_db = (req.db_name or "").strip() or cur_settings.demo_db

    if not target_uri.startswith(("mongodb://", "mongodb+srv://")):
        raise HTTPException(
            status_code=400,
            detail="Connection URI must start with mongodb:// or mongodb+srv://",
        )

    probe: MongoClient | None = None
    try:
        t0 = time.perf_counter()
        if using_custom:
            probe = MongoClient(
                target_uri,
                serverSelectionTimeoutMS=6000,
                connectTimeoutMS=6000,
                uuidRepresentation="standard",
            )
            client_to_test = probe
        else:
            client_to_test = get_client()

        client_to_test.admin.command("ping")
        ping_ms = round((time.perf_counter() - t0) * 1000.0, 1)
        info = client_to_test.server_info()
        topology = detect_topology(client_to_test, uri=target_uri)
        masked = mask_mongodb_uri(target_uri)
        is_atlas = target_uri.lower().startswith("mongodb+srv://") or ".mongodb.net" in target_uri.lower()
        return {
            "ok": True,
            "ping_ms": ping_ms,
            "server_version": info.get("version", "unknown"),
            "topology": topology,
            "connection_mode": "Atlas" if is_atlas else "Local MongoDB",
            "masked_uri": masked,
            "db_name": target_db,
            "tested_active": not using_custom,
        }
    except Exception as exc:
        raise HTTPException(
            status_code=400,
            detail=f"Connection test failed (check credentials / Atlas IP allowlist): {exc}",
        ) from exc
    finally:
        if probe is not None:
            probe.close()


@app.post("/api/connection")
def api_set_connection(req: ConnectionUpdateRequest) -> dict[str, Any]:
    _reset_burst_engine_if_idle()
    cleaned_uri = req.uri.strip()
    if not cleaned_uri.startswith(("mongodb://", "mongodb+srv://")):
        raise HTTPException(
            status_code=400,
            detail="Connection URI must start with mongodb:// or mongodb+srv://",
        )

    probe: MongoClient | None = None
    try:
        probe = MongoClient(
            cleaned_uri,
            serverSelectionTimeoutMS=6000,
            connectTimeoutMS=6000,
            uuidRepresentation="standard",
        )
        probe.admin.command("ping")
    except Exception as exc:
        raise HTTPException(
            status_code=400,
            detail=f"Could not connect to cluster (check credentials / Atlas IP allowlist): {exc}",
        ) from exc
    finally:
        if probe is not None:
            probe.close()

    try:
        set_runtime_connection(cleaned_uri, req.db_name)
        close_client()
        definition_cache.clear()
        if req.ensure_indexes_now:
            ensure_indexes(get_db())
        return api_overview()
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except PyMongoError as exc:
        raise HTTPException(status_code=503, detail=f"Connected, but setup failed: {exc}") from exc


@app.post("/api/connection/reset")
def api_reset_connection() -> dict[str, Any]:
    _reset_burst_engine_if_idle()
    reset_runtime_connection()
    close_client()
    definition_cache.clear()
    return api_overview()


@app.post("/api/seed")
def api_seed(req: SeedRequest = Body(default=SeedRequest())) -> dict[str, Any]:
    try:
        return seed_database(count=req.count, drop=req.drop, if_empty=req.if_empty)
    except PyMongoError as exc:
        raise HTTPException(status_code=503, detail=f"Seed failed: {exc}") from exc


@app.get("/api/scenarios")
def api_scenarios() -> list[dict[str, Any]]:
    mod = _scenarios_mod()
    return list(mod.SCENARIO_METADATA)


@app.post("/api/scenarios/run-all")
def api_scenarios_run_all() -> dict[str, Any]:
    mod = _scenarios_mod()
    try:
        res = mod.run_all_scenarios()
    except PyMongoError as exc:
        raise HTTPException(status_code=503, detail=f"Scenario execution error: {exc}") from exc

    if isinstance(res, dict) and "results" in res:
        return res
    results_list = list(res)
    return {
        "all_passed": all(bool(r.get("passed")) for r in results_list),
        "total_duration_ms": round(sum(float(r.get("duration_ms", 0.0)) for r in results_list), 2),
        "results": results_list,
    }


@app.post("/api/scenarios/{scenario_id}/run")
def api_scenarios_run_one(scenario_id: str) -> dict[str, Any]:
    mod = _scenarios_mod()
    try:
        return mod.run_scenario(scenario_id)
    except (KeyError, ValueError) as exc:
        raise HTTPException(status_code=404, detail=f"Unknown scenario '{scenario_id}': {exc}") from exc
    except PyMongoError as exc:
        raise HTTPException(status_code=503, detail=f"Scenario execution error: {exc}") from exc


@app.get("/api/burst/presets")
def api_burst_presets() -> dict[str, Any]:
    return {
        "presets": list(BURST_PRESETS.values()),
        "by_id": BURST_PRESETS,
    }


@app.post("/api/burst/start")
def api_burst_start(config: BurstConfig = Body(default=BurstConfig())) -> dict[str, Any]:
    engine = _get_burst_engine()
    try:
        return engine.start(config)
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except PyMongoError as exc:
        raise HTTPException(status_code=503, detail=f"Database error starting burst: {exc}") from exc


@app.post("/api/burst/stop")
def api_burst_stop() -> dict[str, Any]:
    engine = _get_burst_engine()
    return engine.stop()


@app.get("/api/burst/status")
def api_burst_status() -> dict[str, Any]:
    engine = _get_burst_engine()
    return engine.get_status()


@app.post("/api/burst/cleanup")
def api_burst_cleanup(req: BurstCleanupRequest = Body(default=BurstCleanupRequest())) -> dict[str, Any]:
    engine = _get_burst_engine()
    try:
        deleted = engine.cleanup(tenant_id=req.tenant_id)
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except PyMongoError as exc:
        raise HTTPException(status_code=503, detail=f"Cleanup failed: {exc}") from exc
    return {"deleted_count": deleted, "tenant_id": req.tenant_id}


@app.get("/api/burst/records")
def api_burst_records() -> dict[str, Any]:
    records = _load_benchmark_records()
    return {
        "file": str(_RECORDS_FILE),
        "count": len(records),
        "records": records,
    }


@app.delete("/api/burst/records/{record_id}")
def api_delete_burst_record(record_id: str) -> dict[str, Any]:
    records = _load_benchmark_records()
    kept = [r for r in records if r.get("id") != record_id]
    _save_benchmark_records(kept)
    return {"deleted": len(records) - len(kept), "count": len(kept)}


@app.delete("/api/burst/records")
def api_clear_burst_records() -> dict[str, Any]:
    _save_benchmark_records([])
    return {"cleared": True, "count": 0}


@app.get("/api/critique")
def api_critique() -> dict[str, Any]:
    raw_markdown = CRITIQUE_FILE.read_text(encoding="utf-8") if CRITIQUE_FILE.exists() else ""

    gaps = [
        {
            "id": "gap_1",
            "title": "Gap 1 — No Scaled 300k/min (5,000 w/s) Burst Engine or Tier-Envelope Mapping",
            "missed": "Baseline plan only ran a 15-second toy loop and 10k-20k writes; no sustained 100k-300k burst at w:majority.",
            "why_it_matters": "Sushant & Philip need empirical proof comparing M40 Relaxed Bulk (1k-2.5k w/s across 12 cells) vs M50/M60 Flagship Strict (5k w/s in 60s).",
            "upgrade": "GIL-clean multi-worker BurstEngine with 4 1-click presets, token-bucket pacing, rolling 1s charts, and automated <200ms / <100ms SLA verdicts.",
        },
        {
            "id": "gap_2",
            "title": "Gap 2 — Omits user_hydration & Lazy First-Use ClickHouse Backfill Traps (HLD Slide 10)",
            "missed": "Original plan ignored user_hydration, leaving out O(1) _id lookup, ingestor IOPS amplification, and HYDRATING backfill race.",
            "why_it_matters": "Philip owns ClickHouse backfill; Sushant owns 5,000 r/s ingestor correctness without double-querying MongoDB.",
            "upgrade": "Seeded 5,024+ user_hydration docs with deterministic <tenantId>:<userId> _id + idx_hydrating_leases, plus Scenario 5 (Positive-Only LRU + batched $in + HYDRATING CRDT safety).",
        },
        {
            "id": "gap_3",
            "title": "Gap 3 — Seeds TTL Fields Without Proving Dynamic TTL, Jitter Visibility, or Late-Event Guard",
            "missed": "HLD used a static 365d createdAt TTL; original plan never proved dynamic per-campaign TTL or 24h jitter hiding.",
            "why_it_matters": "Mark Lough requires strict campaign expiry (410 Gone); Nime scrutinizes the ~12x storage/RAM savings across 10M users.",
            "upgrade": "Scenario 6 verifies idx_dynamic_ttl (expireAfterSeconds: 0), ~12x 30d vs 365d footprint savings, logicalExpireAt > now jitter filter, and consumer drop of stale replays.",
        },
        {
            "id": "gap_4",
            "title": "Gap 4 — Incomplete CRDT Semantics & Zero Empirical Proof for DynamoDB / ClickHouse / Time Series",
            "missed": "Omitted monotonic answerStatus guard (FULL/DECLINED -> PARTIAL), no-op elision (avoiding $$NOW), and Nime's database comparisons.",
            "why_it_matters": "Nime evaluates MongoDB vs DynamoDB, ClickHouse CQRS boundaries, and 30d -> 1yr (11x) working-set growth.",
            "upgrade": "Hardened app/crdt.py + Scenario 3 (full CRDT + 10k E11000 A/B) + Scenario 8 (11x working-set benchmark & empirical architecture decision matrix).",
        },
        {
            "id": "gap_5",
            "title": "Gap 5 — Omits Dual-Lane POST /answers (Read-Your-Own-Writes) & Read-Path Optimizations",
            "missed": "Ignored shared Kafka consumer queue blocking interactive employee answers during 300k/min fan-out bursts, plus projection/LRU/ETag.",
            "why_it_matters": "Protects Mark Lough's Spark reload UX while unlocking M40 relaxed bulk ingestion across 12 non-flagship cells.",
            "upgrade": "Scenario 7 runs real concurrent MongoDB bulk_write batches vs fast-lane POST /answers (<2s SLA) + projection byte savings + >=99% def LRU hit + 304 ETag.",
        },
        {
            "id": "gap_6",
            "title": "Gap 6 — Undecided UI & Missing Ready-to-Deploy AWS Assets",
            "missed": "Left presenter UI undecided and lacked Docker, Terraform, same-region EC2 deployment scripts, and Atlas Performance Panel pairing.",
            "why_it_matters": "Live Dec 9-10 workshop needs zero-terminal 1-click visuals running from same-region AWS EC2 against Atlas.",
            "upgrade": "Zero-build Evergreen/Spring Green FastAPI Web UI, Docker/Compose, native rs0 fallback, and Terraform + SSH AWS deployment kit.",
        },
    ]

    audience_profiles = [
        {
            "name": "Sushant",
            "role": "Engage Team Lead",
            "focus": "<200ms inbox SLA, 5,000 w/s CRDT bulk ingestion, Day-1 ESR schema/indexes, dual-lane isolation.",
            "scenarios": ["Scenario 1", "Scenario 3", "Scenario 4", "Scenario 5", "Scenario 7"],
        },
        {
            "name": "Mark Lough",
            "role": "Product Manager",
            "focus": "Spark employee UX, Read-Your-Own-Writes on POST /answers, zero mid-scroll duplicates, strict 410 expiry, 1-yr history.",
            "scenarios": ["Scenario 2", "Scenario 6", "Scenario 7"],
        },
        {
            "name": "Nime / Nimi",
            "role": "Staff/Principal Engineer",
            "focus": "MongoDB vs DynamoDB, ClickHouse CQRS split, 1M-user single-tenant bursts, 11x working-set growth, HA/RTO.",
            "scenarios": ["Scenario 1", "Scenario 3", "Scenario 4", "Scenario 6", "Scenario 8"],
        },
        {
            "name": "Philip / Philippe",
            "role": "ClickHouse Expert / SA Lead",
            "focus": "8-year ClickHouse OLAP boundary, lazy first-use backfill safety, 13-cell M40 vs M50/M60 economics.",
            "scenarios": ["Scenario 4", "Scenario 5", "Scenario 8"],
        },
    ]

    mongodb_vs_dynamodb = [
        {
            "requirement": "Dynamic Multi-Question Surveys",
            "mongodb": "Native flexible BSON docs (up to 16 MB); atomic dot-notation per-question updates (answers.q1.at).",
            "dynamodb": "400 KB item limit; complex nested conditional updates require rigid attribute mapping.",
        },
        {
            "requirement": "Filtered & Unfiltered Cursor Paging",
            "mongodb": "1 compound ESR index {tenantId, userId, createdAt, _id} serves IN_PROGRESS, DONE, and unfiltered inbox.",
            "dynamodb": "Requires multiple GSIs (duplicating storage & WCU spend) for distinct filter/sort shapes.",
        },
        {
            "requirement": "1M-User Single-Tenant Bursts",
            "mongodb": "bulkWrite(..., ordered=False) absorbs 5,000 w/s smoothly without partition-key throttling.",
            "dynamodb": "Single-tenant bursts risk hot-partition throttling (1,000 WCU/partition ceiling) or steep On-Demand spend.",
        },
        {
            "requirement": "Idempotent Out-of-Order Upserts",
            "mongodb": "Aggregation-pipeline updates + monotonic stateEventAt & answerStatus guards inside bulkWrite.",
            "dynamodb": "BatchWriteItem does NOT support ConditionExpression — forces single-item UpdateItem calls.",
        },
        {
            "requirement": "Operational Fit at Nexthink",
            "mongodb": "Matches existing Spark/Cockpit MongoDB standards; future Search/Vector optionality in one platform.",
            "dynamodb": "Introduces a second operational database, separate IAM/GSI governance, and OpenSearch stitching.",
        },
    ]

    clickhouse_vs_mongodb = [
        {
            "dimension": "Primary Workload",
            "clickhouse": "Columnar OLAP scans, 8-year CISO/CIO reporting, multi-million-row aggregations, AI text analysis.",
            "mongodb": "1-year hot operational store powering <200ms list & <100ms detail Spark APIs at 1,000+ r/s.",
        },
        {
            "dimension": "Mutating Individual Requests",
            "clickhouse": "MergeTree mutations (ALTER UPDATE / ReplacingMergeTree) are heavy and asynchronous.",
            "mongodb": "Native atomic in-place CRDT updates (IN_PROGRESS -> ANSWERED, per-question answers.q1).",
        },
        {
            "dimension": "Per-Document Expiry",
            "clickhouse": "Partition-level TTL only (coarse granularity).",
            "mongodb": "Native per-document dynamic TTL (ttlDeleteAt, expireAfterSeconds: 0) for mixed 30d/365d campaigns.",
        },
    ]

    standard_vs_timeseries = {
        "verdict": "Standard Collection (user_campaigns) — Do NOT use Time Series.",
        "reasons": [
            "Time Series collections pack immutable append-only telemetry into internal compressed buckets; user_campaigns is heavily mutable (state transitions, per-question answers upserts, ClickHouse backfill merges).",
            "Standard collection with { tenantId: 1, userId: 1, createdAt: -1, _id: -1 } and dynamic TTL delivers single-IXSCAN keyset cursor pagination with zero bucket-mutation penalties.",
        ],
    }

    atlas_panel_guide = [
        {
            "step": "1. Split-Screen Setup",
            "detail": "Place this Burst Lab tab on the left and MongoDB Atlas -> Cluster -> Metrics -> Real-Time Performance Panel on the right.",
        },
        {
            "step": "2. Run Atlas M50/M60 300k @ 5k w/s Preset",
            "detail": "Show sustained ~5,000 op/s Opcounters (Update/Command) + steady Read Opcounters concurrently on the Atlas Real-Time chart.",
        },
        {
            "step": "3. Point at WiredTiger Ticket & Queue Depth",
            "detail": "Demonstrate zero lock contention, healthy WiredTiger write/read tickets, and Query Targeting Ratio ~1:1 (ESR index).",
        },
        {
            "step": "4. Highlight Replication Lag & Read SLAs",
            "detail": "With w: majority enabled, replication lag stays sub-second while inbox list p95 remains <200ms and detail p95 <100ms.",
        },
    ]

    return {
        "title": "Critique & Design Rationale: Nexthink Engage / Spark MongoDB Atlas Workshop",
        "scale_baseline": {
            "global_users": "10M ceiling (~3.4M active today)",
            "cells": "13 isolated single-region AWS cells (~5M ceiling / ~1M active in largest cell)",
            "cqrs_split": "1-yr hot operational store in MongoDB Atlas (~57 docs/user/yr) vs 8-yr analytics & AI text analysis in ClickHouse",
            "workload": "Steady ~19 w/s; urgent bursts up to 300k writes/min (5,000 w/s) @ w:majority + 1,000 r/s (<200ms list / <100ms detail p95)",
        },
        "audience_profiles": audience_profiles,
        "gaps": gaps,
        "mongodb_vs_dynamodb": mongodb_vs_dynamodb,
        "clickhouse_vs_mongodb": clickhouse_vs_mongodb,
        "standard_vs_timeseries": standard_vs_timeseries,
        "atlas_panel_guide": atlas_panel_guide,
        "raw_markdown": raw_markdown,
    }
