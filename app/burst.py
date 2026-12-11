"""High-throughput GIL-clean Burst Engine & concurrent SLA evaluator (100k-300k writes up to 5,000 w/s)."""

from __future__ import annotations

import collections
import random
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Literal

from pydantic import BaseModel, Field
from pymongo import WriteConcern
from pymongo.database import Database
from pymongo.errors import BulkWriteError, PyMongoError

from app.crdt import (
    ALL_STATES,
    DEMO_USER_STANDARD,
    OPEN_STATE,
    POWER_USER_1,
    SCROLL_TEST_USER,
    TENANT_ACME_UUID,
    TENANT_DEMO_UUID,
    VISIBLE_STATES,
    build_crdt_upsert_op,
    resolve_campaign_uuid,
    resolve_tenant_uuid,
)
from app.db import ensure_indexes


class BurstConfig(BaseModel):
    total_writes: int = Field(default=100_000, ge=1_000, le=500_000)
    target_rate_wps: int = Field(default=2_000, ge=100, le=15_000)
    batch_size: int = Field(default=500, ge=50, le=2_000)
    writer_workers: int = Field(default=12, ge=1, le=64)
    reader_workers: int = Field(default=8, ge=1, le=64)
    read_list_ratio: float = Field(default=0.70, ge=0.0, le=1.0)
    duplicate_ratio: float = Field(default=0.15, ge=0.0, le=0.50)
    write_concern: Literal["majority", "1"] = "majority"
    tenant_id: str = "tenant_burst"
    list_sla_ms: float = 200.0
    detail_sla_ms: float = 100.0
    cluster_tier: str = "Atlas M30"
    test_label: str = "Custom Burst"


BURST_PRESETS: dict[str, dict[str, Any]] = {
    "paced_2k": {
        "id": "paced_2k",
        "label": "Paced Wave",
        "subtitle": "150k writes @ 2,000 w/s",
        "description": "2–5 min bulk pace with concurrent Spark reads (<200 ms list / <100 ms detail).",
        "total_writes": 150_000,
        "target_rate_wps": 2_000,
        "batch_size": 500,
        "writer_workers": 12,
        "reader_workers": 8,
        "read_list_ratio": 0.70,
        "duplicate_ratio": 0.15,
        "write_concern": "majority",
        "tenant_id": "tenant_burst",
        "list_sla_ms": 200.0,
        "detail_sla_ms": 100.0,
    },
    "stress_5k": {
        "id": "stress_5k",
        "label": "Urgent Stress",
        "subtitle": "300k writes @ 5,000 w/s",
        "description": "Urgent 300k/min wave (w: majority) while serving live Spark reads.",
        "total_writes": 300_000,
        "target_rate_wps": 5_000,
        "batch_size": 1_000,
        "writer_workers": 16,
        "reader_workers": 12,
        "read_list_ratio": 0.70,
        "duplicate_ratio": 0.15,
        "write_concern": "majority",
        "tenant_id": "tenant_burst",
        "list_sla_ms": 200.0,
        "detail_sla_ms": 100.0,
    },
    "limit_max": {
        "id": "limit_max",
        "label": "Database Limit",
        "subtitle": "300k writes @ 12,000 w/s",
        "description": "Push past 5,000 w/s to find the cluster's max sustained w/s and SLA ceiling.",
        "total_writes": 300_000,
        "target_rate_wps": 12_000,
        "batch_size": 1_000,
        "writer_workers": 24,
        "reader_workers": 16,
        "read_list_ratio": 0.70,
        "duplicate_ratio": 0.15,
        "write_concern": "majority",
        "tenant_id": "tenant_burst",
        "list_sla_ms": 200.0,
        "detail_sla_ms": 100.0,
    },
}


def _percentile(sorted_vals: list[float], pct: float) -> float:
    """Compute percentile on a pre-sorted list of floats using linear interpolation."""
    n = len(sorted_vals)
    if n == 0:
        return 0.0
    if n == 1:
        return round(sorted_vals[0], 2)
    rank = (pct / 100.0) * (n - 1)
    lo = int(rank)
    hi = min(lo + 1, n - 1)
    frac = rank - lo
    val = sorted_vals[lo] + frac * (sorted_vals[hi] - sorted_vals[lo])
    return round(val, 2)


def _measure_baseline_rtt_ms(db: Database, samples: int = 5) -> float:
    """Measure minimum wire ping RTT (ms) to separate laptop/WAN latency from DB time."""
    rtts: list[float] = []
    for _ in range(samples):
        t0 = time.perf_counter()
        try:
            db.client.admin.command("ping")
            rtts.append((time.perf_counter() - t0) * 1000.0)
        except PyMongoError:
            break
    if not rtts:
        return 0.0
    return round(min(rtts), 2)


def _summarize_latencies(
    samples: list[float],
    total_count: int,
    sla_target_ms: float,
    baseline_rtt_ms: float = 0.0,
) -> dict[str, Any]:
    if not samples:
        return {
            "count": total_count,
            "sampled_count": 0,
            "p50_ms": 0.0,
            "p95_ms": 0.0,
            "p99_ms": 0.0,
            "est_db_p50_ms": 0.0,
            "est_db_p95_ms": 0.0,
            "est_db_p99_ms": 0.0,
            "sla_target_ms": sla_target_ms,
            "sla_pass": True if total_count == 0 else False,
            "est_db_sla_pass": True if total_count == 0 else False,
        }
    ordered = sorted(samples)
    p50 = _percentile(ordered, 50.0)
    p95 = _percentile(ordered, 95.0)
    p99 = _percentile(ordered, 99.0)
    db_p50 = round(max(0.0, p50 - baseline_rtt_ms), 2)
    db_p95 = round(max(0.0, p95 - baseline_rtt_ms), 2)
    db_p99 = round(max(0.0, p99 - baseline_rtt_ms), 2)
    return {
        "count": total_count,
        "sampled_count": len(ordered),
        "p50_ms": p50,
        "p95_ms": p95,
        "p99_ms": p99,
        "est_db_p50_ms": db_p50,
        "est_db_p95_ms": db_p95,
        "est_db_p99_ms": db_p99,
        "sla_target_ms": sla_target_ms,
        "sla_pass": p95 < sla_target_ms,
        "est_db_sla_pass": db_p95 < sla_target_ms,
    }


class _TokenBucket:
    """Reservation-based thread-safe token bucket for smooth multi-worker rate pacing."""

    def __init__(self, rate_per_sec: float, burst_capacity: float) -> None:
        self._rate = max(1.0, float(rate_per_sec))
        self._capacity = max(1.0, float(burst_capacity))
        self._tokens = min(self._capacity, float(rate_per_sec) * 0.25)
        self._last = time.monotonic()
        self._lock = threading.Lock()

    def acquire(self, count: int, stop_event: threading.Event) -> bool:
        need = float(max(1, count))
        with self._lock:
            now = time.monotonic()
            elapsed = max(0.0, now - self._last)
            self._last = now
            self._tokens = min(self._capacity, self._tokens + elapsed * self._rate)
            self._tokens -= need
            wait_sec = (-self._tokens) / self._rate if self._tokens < 0.0 else 0.0

        if wait_sec > 0.0:
            if stop_event.wait(wait_sec):
                return False
        return not stop_event.is_set()


class _ReaderBuffer:
    """Per-reader-worker bounded latency store to avoid cross-worker lock contention."""

    def __init__(self, maxlen: int = 10_000) -> None:
        self.lock = threading.Lock()
        self.list_all: collections.deque[float] = collections.deque(maxlen=maxlen)
        self.detail_all: collections.deque[float] = collections.deque(maxlen=maxlen)
        self.list_sec: collections.deque[float] = collections.deque(maxlen=5_000)
        self.detail_sec: collections.deque[float] = collections.deque(maxlen=5_000)
        self.list_count = 0
        self.detail_count = 0
        self.errors = 0

    def record_list(self, ms: float) -> None:
        with self.lock:
            self.list_all.append(ms)
            self.list_sec.append(ms)
            self.list_count += 1

    def record_detail(self, ms: float) -> None:
        with self.lock:
            self.detail_all.append(ms)
            self.detail_sec.append(ms)
            self.detail_count += 1

    def record_error(self) -> None:
        with self.lock:
            self.errors += 1

    def snapshot_all(self) -> tuple[list[float], list[float], int, int, int]:
        with self.lock:
            return (
                list(self.list_all),
                list(self.detail_all),
                self.list_count,
                self.detail_count,
                self.errors,
            )

    def drain_sec(self) -> tuple[list[float], list[float]]:
        with self.lock:
            ls = list(self.list_sec)
            ds = list(self.detail_sec)
            self.list_sec.clear()
            self.detail_sec.clear()
            return ls, ds


_META_TEMPLATES: tuple[dict[str, Any], ...] = tuple(
    {
        "channel": "spark_desktop",
        "priority": "URGENT" if i % 3 == 0 else "NORMAL",
        "locale": "en",
        "devicePlatform": ("macOS", "Windows", "iOS", "Android")[i % 4],
        "deliveryRegion": ("eu-west-1", "us-east-1", "ap-southeast-1")[i % 3],
        "targetingRule": f"burst_wave_{(i % 12) + 1:02d}",
        "sourceSystem": "nexthink_burst_generator",
        "traceEnvelope": (
            f"burst_envelope_{i:02d}_" + ("0123456789abcdef" * 24)
        ),
    }
    for i in range(16)
)


class BurstEngine:
    """Thread-pooled CRDT bulk write burst engine with concurrent SLA readers."""

    def __init__(
        self,
        db: Database,
        on_complete: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        self._db = db
        self._on_complete = on_complete
        self._state_lock = threading.Lock()
        self._status: str = "idle"
        self._config: BurstConfig | None = None
        self._stop_event = threading.Event()
        self._done_event = threading.Event()
        self._done_event.set()
        self._coordinator_thread: threading.Thread | None = None

        self._started_at: float = 0.0
        self._finished_at: float = 0.0
        self._writes_completed: int = 0
        self._write_errors: int = 0
        self._counter_lock = threading.Lock()
        self._reader_buffers: list[_ReaderBuffer] = []
        self._history: collections.deque[dict[str, Any]] = collections.deque(maxlen=600)
        self._baseline_rtt_ms: float = 0.0
        self._last_error: str | None = None

    @property
    def is_running(self) -> bool:
        with self._state_lock:
            return self._status == "running"

    def start(self, config: BurstConfig) -> dict[str, Any]:
        with self._state_lock:
            if self._status == "running":
                raise RuntimeError("Burst test is already running")
            self._status = "running"
            self._config = config
            self._stop_event = threading.Event()
            self._done_event = threading.Event()
            self._started_at = time.perf_counter()
            self._finished_at = 0.0
            self._writes_completed = 0
            self._write_errors = 0
            self._reader_buffers = [_ReaderBuffer() for _ in range(config.reader_workers)]
            self._history.clear()
            self._baseline_rtt_ms = 0.0
            self._last_error = None

        self._baseline_rtt_ms = _measure_baseline_rtt_ms(self._db)
        ensure_indexes(self._db)
        self._coordinator_thread = threading.Thread(
            target=self._run_coordinator,
            args=(config,),
            name="burst-coordinator",
            daemon=True,
        )
        self._coordinator_thread.start()
        return self.get_status()

    def stop(self) -> dict[str, Any]:
        with self._state_lock:
            if self._status == "running":
                self._stop_event.set()
        if self._coordinator_thread and self._coordinator_thread.is_alive():
            self._done_event.wait(timeout=10.0)
        return self.get_status()

    def run_sync(self, config: BurstConfig) -> dict[str, Any]:
        self.start(config)
        self._done_event.wait()
        return self.get_status()

    def cleanup(self, tenant_id: str = "tenant_burst") -> int:
        if self.is_running:
            raise RuntimeError("Cannot cleanup while burst test is running")
        t_uuid = resolve_tenant_uuid(tenant_id)
        res = self._db["user_campaigns"].delete_many({"tenantId": {"$in": [t_uuid, tenant_id]}})
        return int(res.deleted_count)

    def _assess_tier(
        self,
        *,
        status: str,
        avg_wps: float,
        error_count: int,
        overall_sla_pass: bool,
        config: BurstConfig | None,
    ) -> str:
        if status == "idle" or config is None:
            return "Idle — select a preset or configure parameters to run"
        if error_count > 0 or not overall_sla_pass:
            return (
                "SLA Breach / Errors — pace target_rate_wps lower "
                "or step up cluster tier (M30 → M40 → M50)"
            )
        if avg_wps >= 6_000.0 and config.target_rate_wps >= 6_500:
            return "High-Ceiling Burst Passed (M40 / M50 headroom verified)"
        if avg_wps >= 4_000.0 and config.target_rate_wps >= 4_500:
            return "5,000 w/s Urgent Burst Passed (M30 / M40 strict SLA verified)"
        if avg_wps >= 1_400.0:
            return "Paced Burst Passed (M30 Baseline / Local Ready)"
        return "Baseline SLA Passed"

    def get_status(self) -> dict[str, Any]:
        with self._state_lock:
            status = self._status
            config = self._config
            started_at = self._started_at
            finished_at = self._finished_at
            reader_buffers = list(self._reader_buffers)
            history = list(self._history)
            baseline_rtt_ms = self._baseline_rtt_ms
            last_error = self._last_error

        with self._counter_lock:
            writes_completed = self._writes_completed
            write_errors = self._write_errors

        if config is None:
            return {
                "status": "idle",
                "elapsed_sec": 0.0,
                "writes_completed": 0,
                "target_writes": 0,
                "current_wps": 0.0,
                "avg_wps": 0.0,
                "error_count": 0,
                "baseline_rtt_ms": 0.0,
                "history": [],
                "list_reads": _summarize_latencies([], 0, 200.0),
                "detail_reads": _summarize_latencies([], 0, 100.0),
                "overall_sla_pass": True,
                "tier_assessment": self._assess_tier(
                    status="idle",
                    avg_wps=0.0,
                    error_count=0,
                    overall_sla_pass=True,
                    config=None,
                ),
                "config": None,
                "last_error": None,
            }

        now = time.perf_counter()
        end_ts = finished_at if finished_at > 0.0 else now
        elapsed_sec = max(0.001, end_ts - started_at) if started_at > 0.0 else 0.0
        avg_wps = round(writes_completed / elapsed_sec, 1) if elapsed_sec > 0 else 0.0
        current_wps = history[-1]["wps"] if history else avg_wps
        if status in ("completed", "stopped", "failed"):
            current_wps = 0.0 if status != "completed" else avg_wps

        list_samples: list[float] = []
        detail_samples: list[float] = []
        list_count = 0
        detail_count = 0
        read_errors = 0

        for rb in reader_buffers:
            ls, ds, lc, dc, errs = rb.snapshot_all()
            list_samples.extend(ls)
            detail_samples.extend(ds)
            list_count += lc
            detail_count += dc
            read_errors += errs

        total_errors = write_errors + read_errors
        list_summary = _summarize_latencies(list_samples, list_count, config.list_sla_ms, baseline_rtt_ms)
        detail_summary = _summarize_latencies(detail_samples, detail_count, config.detail_sla_ms, baseline_rtt_ms)
        overall_sla_pass = (
            total_errors == 0
            and list_summary["sla_pass"]
            and detail_summary["sla_pass"]
        )

        return {
            "status": status,
            "elapsed_sec": round(elapsed_sec, 2),
            "writes_completed": writes_completed,
            "target_writes": config.total_writes,
            "current_wps": round(float(current_wps), 1),
            "avg_wps": avg_wps,
            "error_count": total_errors,
            "write_errors": write_errors,
            "read_errors": read_errors,
            "baseline_rtt_ms": baseline_rtt_ms,
            "history": history,
            "list_reads": list_summary,
            "detail_reads": detail_summary,
            "overall_sla_pass": overall_sla_pass,
            "tier_assessment": self._assess_tier(
                status=status,
                avg_wps=avg_wps,
                error_count=total_errors,
                overall_sla_pass=overall_sla_pass,
                config=config,
            ),
            "config": config.model_dump(),
            "last_error": last_error,
        }

    def _gather_read_targets(self, config: BurstConfig) -> list[tuple[uuid.UUID, uuid.UUID, int]]:
        """Pre-fetch real `(doc_id, tenantId UUID, userId int)` tuples before timing readers."""
        coll = self._db["user_campaigns"]
        targets: list[tuple[uuid.UUID, uuid.UUID, int]] = []
        burst_tenant_uuid = resolve_tenant_uuid(config.tenant_id)
        cursor = coll.find(
            {"tenantId": {"$in": [TENANT_DEMO_UUID, TENANT_ACME_UUID, burst_tenant_uuid]}},
            projection={"_id": 1, "tenantId": 1, "userId": 1},
        ).limit(800)
        for doc in cursor:
            doc_id = doc.get("_id")
            t_id = doc.get("tenantId")
            u_id = doc.get("userId")
            if isinstance(doc_id, uuid.UUID) and isinstance(t_id, uuid.UUID) and isinstance(u_id, int):
                targets.append((doc_id, t_id, u_id))
        return targets

    def _run_coordinator(self, config: BurstConfig) -> None:
        writers_done_event = threading.Event()
        try:
            read_targets = self._gather_read_targets(config)
            live_targets: collections.deque[tuple[uuid.UUID, uuid.UUID, int]] = collections.deque(
                read_targets, maxlen=2_000
            )
            live_targets_lock = threading.Lock()

            # Pre-plan batch sizes once (minimal lock overhead during run)
            batches: list[int] = []
            rem = config.total_writes
            while rem > 0:
                sz = min(config.batch_size, rem)
                batches.append(sz)
                rem -= sz
            batch_iter_lock = threading.Lock()
            batch_index = [0]

            def next_batch_size() -> int:
                with batch_iter_lock:
                    idx = batch_index[0]
                    if idx >= len(batches):
                        return 0
                    batch_index[0] = idx + 1
                    return batches[idx]

            bucket = _TokenBucket(
                rate_per_sec=float(config.target_rate_wps),
                burst_capacity=max(float(config.batch_size) * 2.0, float(config.target_rate_wps) * 0.5),
            )

            write_coll = self._db["user_campaigns"].with_options(
                write_concern=WriteConcern(w=config.write_concern, wtimeout=10_000)
            )
            read_coll = self._db["user_campaigns"]

            burst_tenant_uuid = resolve_tenant_uuid(config.tenant_id)
            camp_uuids = tuple(resolve_campaign_uuid(burst_tenant_uuid, i) for i in range(1, 11))
            sample_answers = [
                {"questionId": "mnTIaG4Fq0pwL_QO4StDx", "optionIds": ["15hrs_"], "comment": None},
                {"questionId": "w1rtq09e_1uY0lrOoKDaH", "optionIds": [], "comment": "Burst load answer"},
            ]
            base_now = datetime.now(timezone.utc)

            def writer_fn(worker_id: int) -> None:
                rng = random.Random(20261210 + worker_id * 7919)
                user_pool = tuple(range(100_001, 100_501))
                # Worker-local recent keys for duplicate_ratio replay simulation
                recent_keys: collections.deque[tuple[uuid.UUID, int, uuid.UUID]] = collections.deque(maxlen=1_500)

                while not self._stop_event.is_set():
                    sz = next_batch_size()
                    if sz <= 0:
                        break
                    if not bucket.acquire(sz, self._stop_event):
                        break

                    now_ts = datetime.now(timezone.utc)
                    created_ts = base_now - timedelta(seconds=rng.randint(10, 3_600))
                    expire_ts = now_ts + timedelta(days=30)
                    ttl_base = expire_ts + timedelta(seconds=rng.randint(0, 86_400))
                    ops = []
                    sample_target: tuple[uuid.UUID, uuid.UUID, int] | None = None

                    for j in range(sz):
                        if recent_keys and rng.random() < config.duplicate_ratio:
                            req_id, u_id, c_uuid = recent_keys[rng.randrange(len(recent_keys))]
                            state = "ANSWERED" if (j % 3 == 0) else OPEN_STATE
                            ans_status = "FULL" if state == "ANSWERED" else None
                            answers = sample_answers if state == "ANSWERED" else None
                        else:
                            req_id = uuid.uuid4()
                            u_id = user_pool[rng.randrange(len(user_pool))]
                            c_uuid = camp_uuids[j % len(camp_uuids)]
                            state = ALL_STATES[j % len(ALL_STATES)]
                            ans_status = "FULL" if state == "ANSWERED" else ("DECLINED" if state == "DECLINED" else None)
                            answers = sample_answers if state == "ANSWERED" else None
                            recent_keys.append((req_id, u_id, c_uuid))

                        if sample_target is None:
                            sample_target = (req_id, burst_tenant_uuid, u_id)

                        ops.append(
                            build_crdt_upsert_op(
                                request_id=req_id,
                                tenant_id=burst_tenant_uuid,
                                user_id=u_id,
                                campaign_id=c_uuid,
                                definition_version=7,
                                state=state,
                                update_time=now_ts,
                                created_at=created_ts,
                                expiration_timestamp=expire_ts,
                                ttl_delete_at=ttl_base,
                                answer_status=ans_status,
                                answers=answers,
                                answers_update_time=now_ts if answers is not None else None,
                                last_source="answer" if answers is not None else "status",
                            )
                        )

                    try:
                        res = write_coll.bulk_write(ops, ordered=False)
                        done_n = sz
                        with self._counter_lock:
                            self._writes_completed += done_n
                        if sample_target is not None and len(live_targets) < 500:
                            with live_targets_lock:
                                live_targets.append(sample_target)
                        _ = res
                    except BulkWriteError as bwe:
                        write_errs = len((bwe.details or {}).get("writeErrors", [])) or 1
                        with self._counter_lock:
                            self._writes_completed += max(0, sz - write_errs)
                            self._write_errors += write_errs
                    except PyMongoError as exc:
                        with self._counter_lock:
                            self._write_errors += 1
                        with self._state_lock:
                            self._last_error = str(exc)

            def reader_fn(worker_id: int, rb: _ReaderBuffer) -> None:
                rng = random.Random(9001 + worker_id * 104729)
                fallback_users: tuple[tuple[uuid.UUID, int], ...] = (
                    (TENANT_DEMO_UUID, DEMO_USER_STANDARD),
                    (TENANT_DEMO_UUID, POWER_USER_1),
                    (TENANT_DEMO_UUID, SCROLL_TEST_USER),
                    (burst_tenant_uuid, 100_001),
                )
                local_pool: list[tuple[uuid.UUID, uuid.UUID, int]] = list(read_targets)

                while not self._stop_event.is_set() and not writers_done_event.is_set():
                    if not local_pool:
                        with live_targets_lock:
                            if live_targets:
                                local_pool = list(live_targets)

                    if local_pool:
                        doc_id, t_id, u_id = local_pool[rng.randrange(len(local_pool))]
                    else:
                        doc_id = None
                        t_id, u_id = fallback_users[rng.randrange(len(fallback_users))]

                    do_list = rng.random() < config.read_list_ratio or doc_id is None
                    window_start = datetime.now(timezone.utc) - timedelta(days=365)

                    try:
                        if do_list:
                            t0 = time.perf_counter()
                            _ = list(
                                read_coll.find(
                                    {
                                        "tenantId": t_id,
                                        "userId": u_id,
                                        "state": {"$in": list(VISIBLE_STATES)},
                                        "createdAt": {"$gte": window_start},
                                    },
                                    projection={"answers": 0},
                                )
                                .sort([("createdAt", -1), ("_id", -1)])
                                .limit(51)
                            )
                            elapsed_ms = (time.perf_counter() - t0) * 1000.0
                            rb.record_list(elapsed_ms)
                        else:
                            t0 = time.perf_counter()
                            _ = read_coll.find_one(
                                {
                                    "_id": doc_id,
                                    "tenantId": t_id,
                                    "userId": u_id,
                                    "state": {"$ne": "PLANNED"},
                                }
                            )
                            elapsed_ms = (time.perf_counter() - t0) * 1000.0
                            rb.record_detail(elapsed_ms)
                    except PyMongoError:
                        rb.record_error()

            def monitor_fn() -> None:
                prev_writes = 0
                prev_errors = 0
                prev_ts = time.perf_counter()
                sec_idx = 0

                while not writers_done_event.is_set() and not self._stop_event.is_set():
                    writers_done_event.wait(1.0)
                    now_ts = time.perf_counter()
                    dt = max(0.05, now_ts - prev_ts)
                    prev_ts = now_ts
                    sec_idx += 1

                    with self._counter_lock:
                        cur_writes = self._writes_completed
                        cur_w_errs = self._write_errors

                    delta_w = max(0, cur_writes - prev_writes)
                    prev_writes = cur_writes
                    wps = round(delta_w / dt, 1)

                    sec_list: list[float] = []
                    sec_detail: list[float] = []
                    r_errs = 0
                    for rb in self._reader_buffers:
                        ls, ds = rb.drain_sec()
                        sec_list.extend(ls)
                        sec_detail.extend(ds)
                        with rb.lock:
                            r_errs += rb.errors

                    cur_errs = cur_w_errs + r_errs
                    delta_errs = max(0, cur_errs - prev_errors)
                    prev_errors = cur_errs

                    list_p95 = _percentile(sorted(sec_list), 95.0) if sec_list else 0.0
                    detail_p95 = _percentile(sorted(sec_detail), 95.0) if sec_detail else 0.0
                    rtt = self._baseline_rtt_ms

                    bucket_entry = {
                        "sec": sec_idx,
                        "wps": wps,
                        "writes_completed": cur_writes,
                        "list_p95_ms": list_p95,
                        "detail_p95_ms": detail_p95,
                        "est_db_list_p95_ms": round(max(0.0, list_p95 - rtt), 2) if sec_list else 0.0,
                        "est_db_detail_p95_ms": round(max(0.0, detail_p95 - rtt), 2) if sec_detail else 0.0,
                        "errors": delta_errs,
                    }
                    with self._state_lock:
                        self._history.append(bucket_entry)

            writer_threads = [
                threading.Thread(target=writer_fn, args=(i,), name=f"burst-writer-{i}", daemon=True)
                for i in range(config.writer_workers)
            ]
            reader_threads = [
                threading.Thread(
                    target=reader_fn,
                    args=(i, self._reader_buffers[i]),
                    name=f"burst-reader-{i}",
                    daemon=True,
                )
                for i in range(config.reader_workers)
            ]
            monitor_thread = threading.Thread(target=monitor_fn, name="burst-monitor", daemon=True)

            for t in reader_threads:
                t.start()
            for t in writer_threads:
                t.start()
            monitor_thread.start()

            for t in writer_threads:
                t.join()
            writers_done_event.set()

            for t in reader_threads:
                t.join(timeout=5.0)
            monitor_thread.join(timeout=2.0)

            with self._state_lock:
                self._finished_at = time.perf_counter()
                self._status = "stopped" if self._stop_event.is_set() else "completed"
            if self._on_complete is not None:
                try:
                    self._on_complete(self.get_status())
                except Exception:
                    pass
        except Exception as exc:
            writers_done_event.set()
            with self._state_lock:
                self._finished_at = time.perf_counter()
                self._status = "failed"
                self._last_error = str(exc)
        finally:
            self._done_event.set()
