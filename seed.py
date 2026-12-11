"""Fast ~250k realistic dataset seeder matching Nexthink's exact `user_campaigns.sample.json` & PDF spec."""

from __future__ import annotations

import argparse
import json
import random
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from pymongo.errors import BulkWriteError

# Allow running directly as `python demo/seed.py` from repo root or `demo/`
_DEMO_DIR = Path(__file__).resolve().parent
if str(_DEMO_DIR) not in sys.path:
    sys.path.insert(0, str(_DEMO_DIR))

from app.crdt import (  # noqa: E402
    ALL_STATES,
    DEMO_USER_STANDARD,
    DONE_STATES,
    EPOCH_0,
    OPEN_STATE,
    POWER_USER_1,
    POWER_USER_2,
    SAMPLE_DEVICE_EXT_UUID,
    SAMPLE_USER_EXT_UUID,
    SCROLL_TEST_USER,
    TENANT_ACME_UUID,
    TENANT_DEMO_UUID,
    TENANT_GLOBEX_UUID,
    TENANT_INITECH_UUID,
    campaign_def_key,
    default_state_details,
    resolve_campaign_uuid,
)
from app.db import definition_cache, ensure_indexes, get_db  # noqa: E402

BULK_TENANTS: tuple[tuple[uuid.UUID, float, int, int], ...] = (
    # (tenant_uuid, weight, user_start_int, user_end_int) -> 60% skew on tenant_acme
    (TENANT_ACME_UUID, 0.60, 1001, 4000),
    (TENANT_GLOBEX_UUID, 0.20, 4001, 5000),
    (TENANT_INITECH_UUID, 0.20, 5001, 6000),
)

_SAMPLE_CAMPAIGNS: tuple[tuple[str, str, str, str, int], ...] = (
    ("ai_usage", "How are you using AI tools at work?", "IT Team", "NORMAL", 30),
    ("outlook_outage", "Outlook Service Degradation Notice", "IT Operations", "URGENT", 30),
    ("dex_quarterly_pulse", "Quarterly Digital Experience Pulse", "Digital Workplace", "NORMAL", 365),
    ("vpn_upgrade_check", "VPN Client Upgrade Readiness Check", "Network Engineering", "URGENT", 30),
    ("security_awareness", "Annual Security Awareness Survey", "CISO Office", "NORMAL", 365),
    ("teams_audio_check", "Microsoft Teams Audio Quality Feedback", "Collaboration Team", "NORMAL", 30),
    ("battery_health", "Laptop Battery & Thermal Health Check", "Endpoint Engineering", "NORMAL", 30),
    ("workplace_tooling", "Annual Workplace Tooling Satisfaction", "CIO Office", "NORMAL", 365),
    ("sso_mfa_rollout", "SSO / MFA Rollout Confirmation", "Identity & Access", "URGENT", 30),
    ("compliance_ack", "Annual Compliance Policy Acknowledgment", "Risk & Governance", "NORMAL", 365),
)

_PARAMETERS_POOL: tuple[list[dict[str, str]], ...] = (
    [{"name": "tool_name", "value": "chatgpt"}, {"name": "tool_nqlid", "value": "chatgpt"}],
    [{"name": "tool_name", "value": "Claude Code"}, {"name": "tool_nqlid", "value": "claudecode"}],
    [{"name": "app", "value": "Outlook"}],
    [{"name": "app", "value": "Microsoft Teams"}],
)

_ANSWERS_POOL: tuple[list[dict[str, Any]], ...] = (
    [
        {"questionId": "mnTIaG4Fq0pwL_QO4StDx", "optionIds": ["15hrs_"], "comment": None},
        {"questionId": "9NOGGJH2h6VGExHpZCOXk", "optionIds": [], "comment": None},
        {"questionId": "w1rtq09e_1uY0lrOoKDaH", "optionIds": [], "comment": "Summarising meeting notes into action items"},
    ],
    [
        {"questionId": "mnTIaG4Fq0pwL_QO4StDx", "optionIds": ["15hrs_"], "comment": None},
        {"questionId": "9NOGGJH2h6VGExHpZCOXk", "optionIds": [], "comment": "Reviewing generated code still takes time"},
        {"questionId": "w1rtq09e_1uY0lrOoKDaH", "optionIds": [], "comment": None},
    ],
    [
        {"questionId": "q1", "optionIds": ["a2"], "comment": ""},
        {"questionId": "q2", "optionIds": ["satisfied"], "comment": "Fast and reliable"},
    ],
)


def _build_campaign_definitions(now: datetime) -> list[dict[str, Any]]:
    """Build ~140 immutable campaign_definitions revisions matching PDF p.6-7 exact schema."""
    defs: list[dict[str, Any]] = []
    tenants = [
        (TENANT_DEMO_UUID, 10),
        (TENANT_ACME_UUID, 12),
        (TENANT_GLOBEX_UUID, 7),
        (TENANT_INITECH_UUID, 6),
    ]

    for tenant_uuid, camp_count in tenants:
        for c_idx in range(1, camp_count + 1):
            nql_id, title_en, sender_name, priority, default_retention = _SAMPLE_CAMPAIGNS[
                (c_idx - 1) % len(_SAMPLE_CAMPAIGNS)
            ]
            retention_days = 30 if (c_idx % 5 in (1, 2, 3)) else 365
            if c_idx == 1:
                retention_days = default_retention
            camp_uuid = resolve_campaign_uuid(tenant_uuid, c_idx)
            for ver in (1, 2, 7, 14):
                defs.append(
                    {
                        "_id": campaign_def_key(tenant_uuid, camp_uuid, ver),
                        "tenantId": tenant_uuid,
                        "campaignId": camp_uuid,
                        "definitionVersion": ver,
                        "campaignNqlId": nql_id,
                        "deleted": False,
                        "defaultLanguage": "en",
                        "priority": priority,
                        "retentionDays": retention_days,
                        "sender": {"title": "IT Administrator", "name": sender_name, "pictureUrl": None},
                        "titles": {
                            "en": f"{title_en} (v{ver})",
                            "fr": f"{title_en} [FR] (v{ver})",
                            "de": f"{title_en} [DE] (v{ver})",
                        },
                        "payload": {
                            "questions": [
                                {
                                    "questionId": "mnTIaG4Fq0pwL_QO4StDx",
                                    "type": "single_choice",
                                    "options": ["15hrs_", "5hrs_", "rarely"],
                                },
                                {
                                    "questionId": "w1rtq09e_1uY0lrOoKDaH",
                                    "type": "comment",
                                    "options": [],
                                },
                            ],
                            "languages": ["en", "fr", "de"],
                            "parameters": ["tool_name", "tool_nqlid"],
                        },
                        "createdAt": now - timedelta(days=30),
                        "sourceEventTime": now - timedelta(days=30),
                    }
                )
    return defs


def _build_user_hydration(now: datetime) -> list[dict[str, Any]]:
    """Build 5,024+ user_hydration docs with BinData(4) tenantId and deterministic `<tenant>:<user>` _id."""
    docs: list[dict[str, Any]] = []
    for uid in (DEMO_USER_STANDARD, POWER_USER_1, POWER_USER_2, SCROLL_TEST_USER):
        docs.append(
            {
                "_id": f"{TENANT_DEMO_UUID}:{uid}",
                "tenantId": TENANT_DEMO_UUID,
                "userId": uid,
                "status": "HYDRATED",
                "hydratedAt": now - timedelta(days=30),
                "lastSeenAt": now - timedelta(hours=2),
            }
        )

    for tenant_uuid, _w, start_u, end_u in BULK_TENANTS:
        for num in range(start_u, end_u + 1):
            docs.append(
                {
                    "_id": f"{tenant_uuid}:{num}",
                    "tenantId": tenant_uuid,
                    "userId": num,
                    "status": "HYDRATED",
                    "hydratedAt": now - timedelta(days=(num % 45) + 1),
                    "lastSeenAt": now - timedelta(hours=(num % 72) + 1),
                }
            )

    for i in range(1, 21):
        docs.append(
            {
                "_id": f"{TENANT_ACME_UUID}:hydrating_lease_{i:02d}",
                "tenantId": TENANT_ACME_UUID,
                "userId": 99000 + i,
                "status": "HYDRATING",
                "leaseExpiresAt": now + timedelta(minutes=5),
                "lastSeenAt": now,
            }
        )
    return docs


def _build_deterministic_fixtures(now: datetime, rng: random.Random) -> list[dict[str, Any]]:
    """Build 100% active deterministic scenario fixtures under `TENANT_DEMO_UUID` matching sample.json."""
    docs: list[dict[str, Any]] = []
    camp_uuids = [resolve_campaign_uuid(TENANT_DEMO_UUID, i) for i in range(1, 11)]

    def _make_fixture_doc(
        user_id: int,
        created_at: datetime,
        state: str,
        idx: int,
    ) -> dict[str, Any]:
        camp_idx = (idx % 10) + 1
        camp_uuid = camp_uuids[camp_idx - 1]
        nql_id = _SAMPLE_CAMPAIGNS[(camp_idx - 1) % len(_SAMPLE_CAMPAIGNS)][0]
        exp_ts = max(created_at + timedelta(days=90), now + timedelta(days=15))
        ttl_delete = max(created_at + timedelta(days=365), now + timedelta(days=30)) + timedelta(
            seconds=rng.randint(0, 86400)
        )
        upd_time = created_at + timedelta(minutes=5)
        is_answered = state == "ANSWERED"
        doc: dict[str, Any] = {
            "_id": uuid.uuid4(),
            "tenantId": TENANT_DEMO_UUID,
            "userExternalId": SAMPLE_USER_EXT_UUID,
            "userId": user_id,
            "campaignId": camp_uuid,
            "campaignNqlId": nql_id,
            "definitionVersion": 7,
            "deviceLicenseUuid": None,
            "deviceExternalId": SAMPLE_DEVICE_EXT_UUID if is_answered else None,
            "deviceId": 51794 if is_answered else None,
            "mobileDeviceExternalId": None,
            "mobileDeviceId": None,
            "state": state,
            "stateDetails": default_state_details(state),
            "parameters": _PARAMETERS_POOL[idx % len(_PARAMETERS_POOL)],
            "requestTimestamp": created_at,
            "createdAt": created_at,
            "expirationTimestamp": exp_ts,
            "ttlDeleteAt": ttl_delete,
            "displayedLanguage": "en",
            "updateTime": upd_time,
            "answersUpdateTime": upd_time if is_answered else EPOCH_0,
            "lastSource": "answer" if is_answered else "status",
        }
        if is_answered:
            doc["answeredDefinitionVersion"] = 7
            doc["answerStatus"] = "FULL"
            doc["answeredAt"] = upd_time
            doc["answers"] = _ANSWERS_POOL[idx % len(_ANSWERS_POOL)]
            doc["submission"] = {"key": str(uuid.uuid4()), "state": "EMITTED"}
        elif state == "DECLINED":
            doc["answerStatus"] = "DECLINED"
        return doc

    # 1. DEMO_USER_STANDARD (20988): 60 active docs over 365d (~10 in last 30d, ~50 in 31-355d)
    tied_std_ts = now - timedelta(days=12)
    for i in range(60):
        if i < 10:
            created_at = tied_std_ts if i in (3, 4, 5) else now - timedelta(days=(i * 2) + 1, hours=i)
        else:
            created_at = now - timedelta(days=32 + ((i - 10) * 6))
        state = ALL_STATES[i % len(ALL_STATES)]
        docs.append(_make_fixture_doc(DEMO_USER_STANDARD, created_at, state, i))

    # 2. POWER_USER_1 (90001) & POWER_USER_2 (90002): 600 DONE docs + 2 TARGETED docs each
    for pu_id in (POWER_USER_1, POWER_USER_2):
        for i in range(600):
            days_ago = (i % 28) + 1 if i < 50 else 31 + ((i * 320) // 550)
            created_at = now - timedelta(days=days_ago, seconds=(i * 37) % 86400)
            state = DONE_STATES[i % len(DONE_STATES)]
            docs.append(_make_fixture_doc(pu_id, created_at, state, i))
        for j in range(2):
            created_at = now - timedelta(hours=j + 1)
            docs.append(_make_fixture_doc(pu_id, created_at, OPEN_STATE, 600 + j))

    # 3. SCROLL_TEST_USER (80001): 80 active docs over 355d with tied createdAt spanning Page 1/Page 2 boundary
    tied_boundary_ts = now - timedelta(days=5)
    for i in range(80):
        if i < 17:
            created_at = now - timedelta(hours=(i + 1) * 4)
        elif i < 24:
            created_at = tied_boundary_ts
        else:
            created_at = now - timedelta(days=6 + ((i - 24) * 6))
        state = ALL_STATES[i % len(ALL_STATES)]
        docs.append(_make_fixture_doc(SCROLL_TEST_USER, created_at, state, i))

    return docs


def _insert_bulk_pool(
    db: Any,
    remaining: int,
    now: datetime,
    rng: random.Random,
    batch_size: int = 5000,
) -> int:
    """Generate and insert `remaining` Nexthink-shaped `user_campaigns` docs in 5,000-doc batches."""
    if remaining <= 0:
        return 0

    tenant_camps: dict[uuid.UUID, list[tuple[uuid.UUID, str, int]]] = {}
    for t_uuid, _w, _s, _e in BULK_TENANTS:
        n_camps = 12 if t_uuid == TENANT_ACME_UUID else (7 if t_uuid == TENANT_GLOBEX_UUID else 6)
        tenant_camps[t_uuid] = [
            (
                resolve_campaign_uuid(t_uuid, c),
                _SAMPLE_CAMPAIGNS[(c - 1) % len(_SAMPLE_CAMPAIGNS)][0],
                30 if (c % 5 in (1, 2, 3)) else 365,
            )
            for c in range(1, n_camps + 1)
        ]

    coll = db["user_campaigns"]
    inserted = 0
    batch: list[dict[str, Any]] = []
    one_day_s = 86400

    for i in range(remaining):
        r_tenant = rng.random()
        if r_tenant < 0.60:
            t_uuid = TENANT_ACME_UUID
            user_id = rng.randrange(1001, 4001)
        elif r_tenant < 0.80:
            t_uuid = TENANT_GLOBEX_UUID
            user_id = rng.randrange(4001, 5001)
        else:
            t_uuid = TENANT_INITECH_UUID
            user_id = rng.randrange(5001, 6001)

        if rng.random() < 0.10:
            age_seconds = rng.randint(60, 29 * one_day_s)
        else:
            age_seconds = rng.randint(31 * one_day_s, 355 * one_day_s)
        created_at = now - timedelta(seconds=age_seconds)

        camp_list = tenant_camps[t_uuid]
        camp_uuid, nql_id, ret_days = camp_list[i % len(camp_list)]
        exp_ts = max(created_at + timedelta(days=ret_days), now + timedelta(days=rng.randint(10, 45)))
        ttl_delete = exp_ts + timedelta(seconds=rng.randint(0, one_day_s))

        # Realistic state distribution matching PDF p.1 (67% answered):
        # 12% TARGETED, 62% ANSWERED, 12% DECLINED, 8% RETIRED, 6% CANCELED
        r_state = rng.random()
        if r_state < 0.12:
            state = "TARGETED"
        elif r_state < 0.74:
            state = "ANSWERED"
        elif r_state < 0.86:
            state = "DECLINED"
        elif r_state < 0.94:
            state = "RETIRED"
        else:
            state = "CANCELED"

        upd_time = created_at + timedelta(minutes=3)
        is_answered = state == "ANSWERED"
        doc: dict[str, Any] = {
            "_id": uuid.uuid4(),
            "tenantId": t_uuid,
            "userExternalId": SAMPLE_USER_EXT_UUID,
            "userId": user_id,
            "campaignId": camp_uuid,
            "campaignNqlId": nql_id,
            "definitionVersion": 7,
            "deviceLicenseUuid": None,
            "deviceExternalId": SAMPLE_DEVICE_EXT_UUID if is_answered else None,
            "deviceId": (50000 + (i % 5000)) if is_answered else None,
            "mobileDeviceExternalId": None,
            "mobileDeviceId": None,
            "state": state,
            "stateDetails": default_state_details(state),
            "parameters": _PARAMETERS_POOL[i % len(_PARAMETERS_POOL)],
            "requestTimestamp": created_at,
            "createdAt": created_at,
            "expirationTimestamp": exp_ts,
            "ttlDeleteAt": ttl_delete,
            "displayedLanguage": "en",
            "updateTime": upd_time,
            "answersUpdateTime": upd_time if is_answered else EPOCH_0,
            "lastSource": "answer" if is_answered else "status",
        }
        if is_answered:
            doc["answeredDefinitionVersion"] = 7
            doc["answerStatus"] = "FULL"
            doc["answeredAt"] = upd_time
            doc["answers"] = _ANSWERS_POOL[i % len(_ANSWERS_POOL)]
        elif state == "DECLINED":
            doc["answerStatus"] = "DECLINED"

        batch.append(doc)
        if len(batch) >= batch_size:
            coll.insert_many(batch, ordered=False)
            inserted += len(batch)
            batch.clear()

    if batch:
        coll.insert_many(batch, ordered=False)
        inserted += len(batch)

    return inserted


def seed_database(count: int = 250_000, drop: bool = False, if_empty: bool = False) -> dict[str, Any]:
    """Seed `user_campaigns`, `campaign_definitions`, `user_hydration`, and all required indexes."""
    t0 = time.perf_counter()
    db = get_db()

    if drop:
        db["user_campaigns"].drop()
        db["campaign_definitions"].drop()
        db["user_hydration"].drop()
        definition_cache.clear()

    indexes = ensure_indexes(db)

    if if_empty and not drop and db["user_campaigns"].estimated_document_count() > 0:
        elapsed = round(time.perf_counter() - t0, 3)
        return {
            "skipped": True,
            "reason": "Collection user_campaigns already non-empty",
            "user_campaigns": db["user_campaigns"].count_documents({}),
            "campaign_definitions": db["campaign_definitions"].count_documents({}),
            "user_hydration": db["user_hydration"].count_documents({}),
            "indexes": indexes,
            "elapsed_sec": elapsed,
        }

    now = datetime.now(timezone.utc)
    rng = random.Random(20261209)

    defs = _build_campaign_definitions(now)
    try:
        db["campaign_definitions"].insert_many(defs, ordered=False)
    except BulkWriteError:
        pass

    hydrations = _build_user_hydration(now)
    try:
        db["user_hydration"].insert_many(hydrations, ordered=False)
    except BulkWriteError:
        pass

    fixture_docs: list[dict[str, Any]] = []
    if drop or db["user_campaigns"].count_documents({"tenantId": TENANT_DEMO_UUID}) == 0:
        fixture_docs = _build_deterministic_fixtures(now, rng)
        if fixture_docs:
            db["user_campaigns"].insert_many(fixture_docs, ordered=False)

    current_total = db["user_campaigns"].count_documents({})
    remaining = max(0, count - current_total)
    bulk_inserted = _insert_bulk_pool(db, remaining, now, rng, batch_size=5000)

    stats = db.command("collStats", "user_campaigns")
    uc_count = db["user_campaigns"].count_documents({})
    cd_count = db["campaign_definitions"].count_documents({})
    uh_count = db["user_hydration"].count_documents({})
    elapsed = round(time.perf_counter() - t0, 3)

    return {
        "skipped": False,
        "dropped": drop,
        "target_count": count,
        "fixtures_inserted": len(fixture_docs),
        "bulk_inserted": bulk_inserted,
        "user_campaigns": uc_count,
        "campaign_definitions": cd_count,
        "user_hydration": uh_count,
        "avg_doc_bytes": round(float(stats.get("avgObjSize", 0)), 1),
        "indexes": indexes,
        "elapsed_sec": elapsed,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Seed Nexthink Engage / Spark MongoDB demo dataset.")
    parser.add_argument("--count", type=int, default=250_000, help="Target total user_campaigns docs (default: 250000)")
    parser.add_argument("--drop", action="store_true", help="Drop existing demo collections before seeding")
    parser.add_argument("--if-empty", action="store_true", help="Skip seeding if user_campaigns is already non-empty")
    parser.add_argument("--json", action="store_true", help="Print JSON summary to stdout")
    args = parser.parse_args(argv)

    result = seed_database(count=args.count, drop=args.drop, if_empty=args.if_empty)
    if args.json:
        print(json.dumps(result, indent=2, default=str))
    else:
        print(
            f"Seed complete in {result['elapsed_sec']}s | "
            f"user_campaigns={result['user_campaigns']:,} | "
            f"campaign_definitions={result['campaign_definitions']:,} | "
            f"user_hydration={result['user_hydration']:,} | "
            f"avg_doc_bytes={result.get('avg_doc_bytes', 'n/a')}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
