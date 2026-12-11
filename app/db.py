"""Singleton MongoDB client, index definitions, topology check, and LRU definition cache."""

from __future__ import annotations

import threading
from collections import OrderedDict
from typing import Any

from pymongo import ASCENDING, DESCENDING, MongoClient
from pymongo.database import Database
from pymongo.errors import PyMongoError

from app.config import get_settings, is_atlas_uri

_client_lock = threading.Lock()
_client: MongoClient | None = None
_client_uri: str | None = None


def get_client(uri: str | None = None) -> MongoClient:
    """Return a process-wide singleton MongoClient sized for 64+64 burst concurrency."""
    global _client, _client_uri
    target_uri = uri or get_settings().mongodb_uri

    if _client is not None and _client_uri == target_uri:
        return _client

    with _client_lock:
        if _client is not None and _client_uri == target_uri:
            return _client
        if _client is not None:
            _client.close()
        _client = MongoClient(
            target_uri,
            maxPoolSize=150,
            uuidRepresentation="standard",
            maxIdleTimeMS=180000,
            retryWrites=True,
            serverSelectionTimeoutMS=5000,
            connectTimeoutMS=5000,
        )
        _client_uri = target_uri
        return _client


def close_client() -> None:
    """Close and reset the singleton MongoClient (primarily for clean shutdown/tests)."""
    global _client, _client_uri
    with _client_lock:
        if _client is not None:
            _client.close()
            _client = None
            _client_uri = None


def get_db(db_name: str | None = None, uri: str | None = None) -> Database:
    """Return the configured MongoDB Database handle."""
    settings = get_settings()
    client = get_client(uri=uri)
    return client[db_name or settings.demo_db]


def ensure_indexes(db: Database) -> dict[str, list[str]]:
    """Explicitly create all 4 required demo indexes (never rely on autoIndex)."""
    user_campaigns = db["user_campaigns"]
    user_hydration = db["user_hydration"]

    # 1. Legacy POC index (with `state` ahead of sort keys) — kept for Scenario 1 A/B comparison
    idx_poc = user_campaigns.create_index(
        [
            ("tenantId", ASCENDING),
            ("userId", ASCENDING),
            ("state", ASCENDING),
            ("createdAt", DESCENDING),
            ("_id", DESCENDING),
        ],
        name="idx_poc_with_state",
    )

    # 2. Recommended ESR index (Equality -> Sort -> Range, without `state`)
    idx_esr = user_campaigns.create_index(
        [
            ("tenantId", ASCENDING),
            ("userId", ASCENDING),
            ("createdAt", DESCENDING),
            ("_id", DESCENDING),
        ],
        name="idx_esr_recommended",
    )

    # 2b. 3rd A/B/C variant: ESR with `state` appended at the end (avoids SORT_MERGE & skips FETCH,
    #     but inflates index RAM and still rewrites index keys on every status transition)
    idx_esr_state_end = user_campaigns.create_index(
        [
            ("tenantId", ASCENDING),
            ("userId", ASCENDING),
            ("createdAt", DESCENDING),
            ("_id", DESCENDING),
            ("state", ASCENDING),
        ],
        name="idx_esr_state_end",
    )

    # 2c. 4th A/B/C/D variant (Philipp's RAM optimization): drop `_id` too (tie-break ~57 docs in app)
    idx_esr_no_id = user_campaigns.create_index(
        [
            ("tenantId", ASCENDING),
            ("userId", ASCENDING),
            ("createdAt", DESCENDING),
        ],
        name="idx_esr_no_id",
    )

    # 3. Dynamic per-document TTL index (`ttlDeleteAt = logicalExpireAt + 0..24h jitter`)
    idx_ttl = user_campaigns.create_index(
        [("ttlDeleteAt", ASCENDING)],
        name="idx_dynamic_ttl",
        expireAfterSeconds=0,
    )

    # 4. Partial index for ops monitoring / stuck HYDRATING lease recovery
    idx_hydration = user_hydration.create_index(
        [("tenantId", ASCENDING), ("leaseExpiresAt", ASCENDING)],
        name="idx_hydrating_leases",
        partialFilterExpression={"status": "HYDRATING"},
    )

    # 5. campaign_definitions index from PDF p.7 (used by Mark a campaign deleted)
    idx_defs = db["campaign_definitions"].create_index(
        [("tenantId", ASCENDING), ("campaignId", ASCENDING)],
        name="campaign_definitions_by_tenant_campaign",
    )

    return {
        "user_campaigns": [idx_poc, idx_esr, idx_esr_state_end, idx_esr_no_id, idx_ttl],
        "user_hydration": [idx_hydration],
        "campaign_definitions": [idx_defs],
    }


def detect_topology(client: MongoClient, uri: str | None = None) -> str:
    """Detect whether the connected cluster is Atlas, ReplicaSet, Sharded, Standalone, or Disconnected."""
    target_uri = uri or _client_uri or get_settings().mongodb_uri
    try:
        hello = client.admin.command("hello")
    except PyMongoError:
        return "disconnected"

    if is_atlas_uri(target_uri):
        return "atlas"
    if hello.get("msg") == "isdbgrid":
        return "sharded"
    if hello.get("setName") or hello.get("isreplicaset"):
        return "replicaset"
    return "standalone"


class CampaignDefinitionCache:
    """Thread-safe LRU cache for immutable `campaign_definitions` revisions."""

    def __init__(self, maxsize: int = 2048) -> None:
        self._maxsize = max(1, maxsize)
        self._lock = threading.RLock()
        self._cache: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._hits = 0
        self._misses = 0

    def get(self, db: Database, def_id: str) -> dict[str, Any] | None:
        with self._lock:
            cached = self._cache.get(def_id)
            if cached is not None:
                self._cache.move_to_end(def_id)
                self._hits += 1
                return cached
            self._misses += 1

        doc = db["campaign_definitions"].find_one({"_id": def_id})
        if doc is not None:
            self.put(doc)
        return doc

    def get_many(self, db: Database, def_ids: list[str]) -> dict[str, dict[str, Any]]:
        result: dict[str, dict[str, Any]] = {}
        missing: list[str] = []

        with self._lock:
            for def_id in def_ids:
                cached = self._cache.get(def_id)
                if cached is not None:
                    self._cache.move_to_end(def_id)
                    self._hits += 1
                    result[def_id] = cached
                else:
                    self._misses += 1
                    if def_id not in missing:
                        missing.append(def_id)

        if missing:
            cursor = db["campaign_definitions"].find({"_id": {"$in": missing}})
            fetched = list(cursor)
            for doc in fetched:
                self.put(doc)
                result[doc["_id"]] = doc

        return result

    def put(self, doc: dict[str, Any]) -> None:
        def_id = doc.get("_id")
        if not def_id:
            return
        with self._lock:
            self._cache[def_id] = doc
            self._cache.move_to_end(def_id)
            while len(self._cache) > self._maxsize:
                self._cache.popitem(last=False)

    def clear(self) -> None:
        with self._lock:
            self._cache.clear()
            self._hits = 0
            self._misses = 0

    def reset_stats(self) -> None:
        with self._lock:
            self._hits = 0
            self._misses = 0

    def stats(self) -> dict[str, Any]:
        with self._lock:
            total = self._hits + self._misses
            hit_rate = (self._hits / total) if total > 0 else 0.0
            return {
                "hits": self._hits,
                "misses": self._misses,
                "total": total,
                "hit_rate": round(hit_rate, 4),
                "size": len(self._cache),
                "maxsize": self._maxsize,
            }


definition_cache = CampaignDefinitionCache(maxsize=2048)
