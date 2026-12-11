"""Atomic timestamp-guarded upsert builders and stateless base64url cursor helpers.

Aligned directly to Nexthink's real `user_campaigns.sample.json` and
`Campaign collection for spark review (2).pdf` schema:
- BinData(4) UUIDs for `_id`, `tenantId`, `campaignId`, `userExternalId`, `deviceExternalId`
- Integer `userId` (e.g. 20988)
- States: TARGETED (open) + ANSWERED / DECLINED / CANCELED / RETIRED (PLANNED skipped at ingest)
- `answers` array (`[{questionId, optionIds[], comment}]`) replaced atomically via `answersUpdateTime`
- `updateTime` ordering key for status events + `ttlDeleteAt` (+0-24h jitter) for smooth TTL deletes
"""

from __future__ import annotations

import base64
import json
import random
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

from pymongo import UpdateOne

OPEN_STATE: str = "TARGETED"
DONE_STATES: tuple[str, ...] = ("ANSWERED", "DECLINED", "CANCELED", "RETIRED")
VISIBLE_STATES: tuple[str, ...] = (OPEN_STATE,) + DONE_STATES
ALL_STATES: tuple[str, ...] = VISIBLE_STATES
VALID_ANSWER_STATUSES: tuple[str, ...] = ("FULL", "PARTIAL", "DECLINED")
EPOCH_0: datetime = datetime(1970, 1, 1, tzinfo=timezone.utc)

# Exact sample UUIDs from user_campaigns.sample.json & Campaign collection PDF p.3
TENANT_DEMO_UUID: uuid.UUID = uuid.UUID("1a23b247-c9cf-43f5-a7ae-6b1ff4bdb52a")
TENANT_ACME_UUID: uuid.UUID = uuid.UUID("b2a9c1d4-0000-4000-8000-000000000001")
TENANT_GLOBEX_UUID: uuid.UUID = uuid.UUID("b2a9c1d4-0000-4000-8000-000000000002")
TENANT_INITECH_UUID: uuid.UUID = uuid.UUID("b2a9c1d4-0000-4000-8000-000000000003")

SAMPLE_CAMPAIGN_UUID: uuid.UUID = uuid.UUID("4ca564d7-4f81-4c2c-9429-6609a57d26a5")
SAMPLE_USER_EXT_UUID: uuid.UUID = uuid.UUID("24919a8d-2502-49ca-b37b-c348ee6e708c")
SAMPLE_DEVICE_EXT_UUID: uuid.UUID = uuid.UUID("97af9811-9b73-4684-94d2-647f065e28e2")

# Deterministic integer userId fixtures (20988 matches user_campaigns.sample.json)
DEMO_USER_STANDARD: int = 20988
POWER_USER_1: int = 90001
POWER_USER_2: int = 90002
SCROLL_TEST_USER: int = 80001

_KNOWN_TENANTS: dict[str, uuid.UUID] = {
    "tenant_demo": TENANT_DEMO_UUID,
    "tenant_acme": TENANT_ACME_UUID,
    "tenant_globex": TENANT_GLOBEX_UUID,
    "tenant_initech": TENANT_INITECH_UUID,
}


def resolve_tenant_uuid(tenant: str | uuid.UUID) -> uuid.UUID:
    """Resolve a tenant name or UUID string into a deterministic BinData(4) UUID."""
    if isinstance(tenant, uuid.UUID):
        return tenant
    key = str(tenant).strip()
    if key in _KNOWN_TENANTS:
        return _KNOWN_TENANTS[key]
    try:
        return uuid.UUID(key)
    except ValueError:
        return uuid.uuid5(uuid.NAMESPACE_DNS, f"nexthink.tenant.{key}")


def resolve_campaign_uuid(tenant_uuid: uuid.UUID, camp_index: int) -> uuid.UUID:
    """Deterministic BinData(4) campaign UUID per (tenant, campaign index)."""
    if tenant_uuid == TENANT_DEMO_UUID and camp_index == 1:
        return SAMPLE_CAMPAIGN_UUID
    return uuid.uuid5(uuid.NAMESPACE_DNS, f"nexthink.campaign.{tenant_uuid}.{camp_index:02d}")


def campaign_def_key(tenant_uuid: uuid.UUID, campaign_uuid: uuid.UUID, version: int) -> str:
    """Exact PDF p.6 composite `_id` for `campaign_definitions`: `<tenant>#<campaign>#<version>`."""
    return f"{tenant_uuid}#{campaign_uuid}#{version}"


def ensure_utc(dt: datetime) -> datetime:
    """Normalize a datetime to UTC-aware."""
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def default_state_details(state: str) -> str:
    """Realistic `stateDetails` matching user_campaigns.sample.json & PDF p.3-4."""
    return {
        "TARGETED": "OFFLINE",
        "ANSWERED": "FULLY",
        "DECLINED": "FULLY",
        "CANCELED": "CANCELED",
        "RETIRED": "EXPIRED",
    }.get(state, "OFFLINE")


def build_crdt_upsert_op(
    *,
    request_id: uuid.UUID,
    tenant_id: str | uuid.UUID,
    user_id: int,
    campaign_id: uuid.UUID | None = None,
    definition_version: int = 7,
    campaign_nql_id: str = "ai_usage",
    state: str = OPEN_STATE,
    state_details: str | None = None,
    update_time: datetime | None = None,
    created_at: datetime | None = None,
    expiration_timestamp: datetime | None = None,
    ttl_delete_at: datetime | None = None,
    answer_status: str | None = None,
    answers: list[dict[str, Any]] | None = None,
    answers_update_time: datetime | None = None,
    answered_at: datetime | None = None,
    device_license_uuid: uuid.UUID | None = None,
    device_id: int | None = 51794,
    parameters: list[dict[str, str]] | None = None,
    submission: dict[str, str] | None = None,
    last_source: str = "status",
) -> UpdateOne:
    """Build an atomic, key-only timestamp-guarded pipeline UpdateOne matching Nexthink's real schema.

    Fixes PDF p.5 `E11000` trap:
    - Filter matches key only: `{_id, tenantId, userId}` (NEVER puts `updateTime` in filter).
    - Uses `$ifNull` for immutable creation fields (`createdAt`, `requestTimestamp`, `campaignId`, etc.).
    - Guards `state` & `stateDetails` monotonically via `updateTime` (`$gte` / `$max`).
    - Guards `answers` array & `answerStatus` monotonically via `answersUpdateTime` (never downgrades `FULL`/`DECLINED` to `PARTIAL`).
    - Sets `ttlDeleteAt` (+0-24h jitter) to eliminate 1-year-later 13.3M/mo TTL delete bursts.
    """
    tenant_uuid = resolve_tenant_uuid(tenant_id)
    uid_int = int(user_id)
    camp_uuid = campaign_id or SAMPLE_CAMPAIGN_UUID
    now_fallback = datetime.now(timezone.utc)
    created_ts = ensure_utc(created_at or now_fallback)
    upd_ts = ensure_utc(update_time or created_ts)
    exp_ts = ensure_utc(expiration_timestamp) if expiration_timestamp is not None else (created_ts + timedelta(days=90))
    if ttl_delete_at is None:
        ttl_ts = created_ts + timedelta(days=365, seconds=random.randint(0, 86400))
    else:
        ttl_ts = ensure_utc(ttl_delete_at)

    st_details = state_details or default_state_details(state)
    params_val = (
        parameters
        if parameters is not None
        else [{"name": "tool_name", "value": "chatgpt"}, {"name": "tool_nqlid", "value": "chatgpt"}]
    )

    set_stage: dict[str, Any] = {
        "userExternalId": {"$ifNull": ["$userExternalId", SAMPLE_USER_EXT_UUID]},
        "campaignId": {"$ifNull": ["$campaignId", camp_uuid]},
        "campaignNqlId": {"$ifNull": ["$campaignNqlId", campaign_nql_id]},
        "definitionVersion": {"$ifNull": ["$definitionVersion", int(definition_version)]},
        "deviceLicenseUuid": {"$ifNull": ["$deviceLicenseUuid", device_license_uuid]},
        "deviceExternalId": {"$ifNull": ["$deviceExternalId", SAMPLE_DEVICE_EXT_UUID if device_id is not None else None]},
        "deviceId": {"$ifNull": ["$deviceId", device_id]},
        "mobileDeviceExternalId": {"$ifNull": ["$mobileDeviceExternalId", None]},
        "mobileDeviceId": {"$ifNull": ["$mobileDeviceId", None]},
        "parameters": {"$ifNull": ["$parameters", params_val]},
        "requestTimestamp": {"$ifNull": ["$requestTimestamp", created_ts]},
        "createdAt": {"$ifNull": ["$createdAt", created_ts]},
        "expirationTimestamp": {"$ifNull": ["$expirationTimestamp", exp_ts]},
        "ttlDeleteAt": {"$ifNull": ["$ttlDeleteAt", ttl_ts]},
        "displayedLanguage": {"$ifNull": ["$displayedLanguage", "en"]},
        "state": {
            "$cond": [
                {"$gte": ["$updateTime", upd_ts]},
                "$state",
                state,
            ]
        },
        "stateDetails": {
            "$cond": [
                {"$gte": ["$updateTime", upd_ts]},
                "$stateDetails",
                st_details,
            ]
        },
        "updateTime": {"$max": ["$updateTime", upd_ts]},
        "lastSource": {
            "$cond": [
                {"$gte": ["$updateTime", upd_ts]},
                {"$ifNull": ["$lastSource", last_source]},
                last_source,
            ]
        },
    }

    if answers is not None:
        ans_ts = ensure_utc(answers_update_time or upd_ts)
        set_stage["answers"] = {
            "$cond": [
                {"$gte": ["$answersUpdateTime", ans_ts]},
                {"$ifNull": ["$answers", answers]},
                answers,
            ]
        }
        set_stage["answersUpdateTime"] = {"$max": [{"$ifNull": ["$answersUpdateTime", EPOCH_0]}, ans_ts]}
        set_stage["answeredAt"] = {"$max": [{"$ifNull": ["$answeredAt", EPOCH_0]}, ensure_utc(answered_at or ans_ts)]}
        set_stage["answeredDefinitionVersion"] = {"$ifNull": ["$answeredDefinitionVersion", int(definition_version)]}
    else:
        set_stage["answersUpdateTime"] = {"$ifNull": ["$answersUpdateTime", EPOCH_0]}

    if answer_status is not None:
        if answer_status not in VALID_ANSWER_STATUSES:
            raise ValueError(f"Invalid answer_status={answer_status!r}")
        set_stage["answerStatus"] = {
            "$cond": [
                {"$in": ["$answerStatus", ["FULL", "DECLINED"]]},
                "$answerStatus",
                answer_status,
            ]
        }

    if submission is not None:
        set_stage["submission"] = {"$ifNull": ["$submission", submission]}

    return UpdateOne(
        filter={"_id": request_id, "tenantId": tenant_uuid, "userId": uid_int},
        update=[{"$set": set_stage}],
        upsert=True,
    )


def build_answer_update_op(
    *,
    request_id: uuid.UUID,
    tenant_id: str | uuid.UUID,
    answers: list[dict[str, Any]],
    answer_status: str,
    answers_update_time: datetime,
    answered_at: datetime | None = None,
    definition_version: int = 7,
    campaign_nql_id: str = "ai_usage",
) -> UpdateOne:
    """Build a 1-trip non-upsert answer update matching PDF p.6 without needing an extra findOne.

    Matches `{_id, tenantId}` only:
    - `matched_count == 0` -> document doesn't exist yet (status event hasn't arrived -> retry)
    - `matched_count == 1, modified_count == 0` -> stale answer event (safely skipped in 1 trip!)
    - `matched_count == 1, modified_count == 1` -> newer answer applied atomically.
    """
    if answer_status not in VALID_ANSWER_STATUSES:
        raise ValueError(f"Invalid answer_status={answer_status!r}")
    tenant_uuid = resolve_tenant_uuid(tenant_id)
    ans_ts = ensure_utc(answers_update_time)
    answered_ts = ensure_utc(answered_at or ans_ts)
    return UpdateOne(
        filter={"_id": request_id, "tenantId": tenant_uuid},
        update=[
            {
                "$set": {
                    "answers": {
                        "$cond": [
                            {"$gte": ["$answersUpdateTime", ans_ts]},
                            "$answers",
                            answers,
                        ]
                    },
                    "answerStatus": {
                        "$cond": [
                            {"$gte": ["$answersUpdateTime", ans_ts]},
                            "$answerStatus",
                            {
                                "$cond": [
                                    {"$in": ["$answerStatus", ["FULL", "DECLINED"]]},
                                    "$answerStatus",
                                    answer_status,
                                ]
                            },
                        ]
                    },
                    "answeredAt": {
                        "$cond": [
                            {"$gte": ["$answersUpdateTime", ans_ts]},
                            "$answeredAt",
                            answered_ts,
                        ]
                    },
                    "answeredDefinitionVersion": {"$ifNull": ["$answeredDefinitionVersion", int(definition_version)]},
                    "campaignNqlId": {"$ifNull": ["$campaignNqlId", campaign_nql_id]},
                    "answersUpdateTime": {"$max": [{"$ifNull": ["$answersUpdateTime", EPOCH_0]}, ans_ts]},
                    "lastSource": {
                        "$cond": [
                            {"$gte": ["$answersUpdateTime", ans_ts]},
                            "$lastSource",
                            "answer",
                        ]
                    },
                }
            }
        ],
        upsert=False,
    )


def encode_cursor(created_at: datetime, doc_id: uuid.UUID) -> str:
    """Encode `(createdAt, _id)` into a URL-safe base64 keyset cursor token."""
    ts_utc = ensure_utc(created_at)
    payload = {
        "ts": ts_utc.isoformat().replace("+00:00", "Z"),
        "id": str(doc_id),
    }
    raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def decode_cursor(token: str) -> tuple[datetime, uuid.UUID]:
    """Decode a base64url keyset cursor token back into `(UTC datetime, UUID)`."""
    if not token or not isinstance(token, str):
        raise ValueError("Cursor token must be a non-empty string")
    padded = token + ("=" * ((4 - len(token) % 4) % 4))
    try:
        decoded_bytes = base64.urlsafe_b64decode(padded.encode("ascii"))
        data = json.loads(decoded_bytes.decode("utf-8"))
        ts_raw = data["ts"]
        id_raw = data["id"]
    except Exception as exc:
        raise ValueError(f"Malformed cursor token: {exc}") from exc

    if isinstance(ts_raw, (int, float)):
        ts = datetime.fromtimestamp(ts_raw / 1000.0, tz=timezone.utc)
    elif isinstance(ts_raw, str):
        normalized = ts_raw[:-1] + "+00:00" if ts_raw.endswith("Z") else ts_raw
        ts = ensure_utc(datetime.fromisoformat(normalized))
    else:
        raise ValueError("Cursor 'ts' must be an ISO timestamp or epoch milliseconds")

    doc_id = id_raw if isinstance(id_raw, uuid.UUID) else uuid.UUID(str(id_raw))
    return ts, doc_id
