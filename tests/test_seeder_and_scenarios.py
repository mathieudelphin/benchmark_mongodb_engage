"""Black-box acceptance tests for seeder, indexes, deterministic fixtures, CRDT ops, URI masking, and Scenarios 1-8."""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

from app.config import mask_mongodb_uri
from app.crdt import (
    ALL_STATES,
    DEMO_USER_STANDARD,
    DONE_STATES,
    OPEN_STATE,
    POWER_USER_1,
    POWER_USER_2,
    SAMPLE_CAMPAIGN_UUID,
    SCROLL_TEST_USER,
    TENANT_DEMO_UUID,
    build_answer_update_op,
    build_crdt_upsert_op,
    decode_cursor,
    encode_cursor,
    ensure_utc,
    resolve_tenant_uuid,
)
from app.scenarios import SCENARIO_METADATA, run_all_scenarios, run_scenario


class TestSeederAndIndexes:
    """Verify the ~250k seeded dataset, 4 exact indexes, and deterministic fixtures."""

    def test_collection_counts_and_avg_doc_size(self, db) -> None:
        uc_count = db["user_campaigns"].count_documents({})
        cd_count = db["campaign_definitions"].count_documents({})
        uh_count = db["user_hydration"].count_documents({})

        assert uc_count >= 250_000, f"Expected >= 250,000 user_campaigns docs, got {uc_count}"
        assert cd_count >= 120, f"Expected >= 120 campaign_definitions docs, got {cd_count}"
        assert uh_count >= 5_000, f"Expected >= 5,000 user_hydration docs, got {uh_count}"

        stats = db.command("collStats", "user_campaigns")
        avg_bytes = float(stats.get("avgObjSize", 0.0))
        assert 500.0 <= avg_bytes <= 1_500.0, f"Unexpected avgObjSize={avg_bytes}"

    def test_exact_four_indexes(self, db) -> None:
        uc_indexes = db["user_campaigns"].index_information()
        uh_indexes = db["user_hydration"].index_information()

        assert "idx_poc_with_state" in uc_indexes
        assert uc_indexes["idx_poc_with_state"]["key"] == [
            ("tenantId", 1),
            ("userId", 1),
            ("state", 1),
            ("createdAt", -1),
            ("_id", -1),
        ]

        assert "idx_esr_recommended" in uc_indexes
        assert uc_indexes["idx_esr_recommended"]["key"] == [
            ("tenantId", 1),
            ("userId", 1),
            ("createdAt", -1),
            ("_id", -1),
        ]

        assert "idx_dynamic_ttl" in uc_indexes
        assert uc_indexes["idx_dynamic_ttl"]["key"] == [("ttlDeleteAt", 1)]
        assert uc_indexes["idx_dynamic_ttl"].get("expireAfterSeconds") == 0

        assert "idx_hydrating_leases" in uh_indexes
        assert uh_indexes["idx_hydrating_leases"]["key"] == [
            ("tenantId", 1),
            ("leaseExpiresAt", 1),
        ]
        assert uh_indexes["idx_hydrating_leases"].get("partialFilterExpression") == {
            "status": "HYDRATING"
        }

    def test_deterministic_fixtures_active_and_shaped(self, db) -> None:
        coll = db["user_campaigns"]
        now = datetime.now(timezone.utc)
        min_active = now + timedelta(days=7)

        # 100% of TENANT_DEMO_UUID deterministic fixtures must remain active (> now + 7d)
        fixture_docs = list(coll.find({"tenantId": TENANT_DEMO_UUID}))
        assert len(fixture_docs) >= 60 + 602 + 602 + 80
        for doc in fixture_docs:
            assert isinstance(doc["_id"], uuid.UUID)
            assert isinstance(doc["tenantId"], uuid.UUID)
            assert isinstance(doc["userId"], int)
            assert ensure_utc(doc["expirationTimestamp"]) > min_active

        # DEMO_USER_STANDARD (20988): 60 docs, all 5 visible states, tied createdAt timestamps
        std_docs = [d for d in fixture_docs if d["userId"] == DEMO_USER_STANDARD]
        assert len(std_docs) == 60
        assert {d["state"] for d in std_docs} == set(ALL_STATES)
        std_ts = [d["createdAt"] for d in std_docs]
        assert len(std_ts) > len(set(std_ts)), "Expected tied createdAt timestamps on DEMO_USER_STANDARD"

        # POWER_USER_1 (90001) & POWER_USER_2 (90002): 600 DONE + 2 TARGETED each
        for pu_id in (POWER_USER_1, POWER_USER_2):
            pu_docs = [d for d in fixture_docs if d["userId"] == pu_id]
            done_count = sum(1 for d in pu_docs if d["state"] in DONE_STATES)
            open_count = sum(1 for d in pu_docs if d["state"] == OPEN_STATE)
            assert done_count == 600, f"{pu_id} expected 600 DONE docs, got {done_count}"
            assert open_count == 2, f"{pu_id} expected 2 TARGETED docs, got {open_count}"

        # SCROLL_TEST_USER (80001): 80 docs with tied createdAt spanning Page 1 / Page 2 (limit=20) boundary
        scroll_docs = list(
            coll.find({"tenantId": TENANT_DEMO_UUID, "userId": SCROLL_TEST_USER})
            .sort([("createdAt", -1), ("_id", -1)])
        )
        assert len(scroll_docs) == 80
        assert scroll_docs[19]["createdAt"] == scroll_docs[20]["createdAt"], (
            "SCROLL_TEST_USER must have tied createdAt across index 19 | 20 page boundary"
        )


class TestScenariosExecution:
    """Verify all 8 scenarios pass all assertions and leave DB counts clean."""

    def test_run_all_scenarios_and_clean_db(self, db) -> None:
        before_uc = db["user_campaigns"].count_documents({})
        before_cd = db["campaign_definitions"].count_documents({})
        before_uh = db["user_hydration"].count_documents({})

        summary = run_all_scenarios(db=db)
        assert summary["all_passed"] is True
        results = summary["results"]
        assert len(results) == 8
        assert [r["id"] for r in results] == [m["id"] for m in SCENARIO_METADATA]

        by_id = {r["id"]: r for r in results}
        for sid, res in by_id.items():
            assert res["passed"] is True, f"{sid} failed: {res.get('assertions')}"
            assert res["assertions"], f"{sid} returned empty assertions"
            for assertion in res["assertions"]:
                assert assertion["passed"] is True, f"{sid}.{assertion['name']} failed: {assertion}"

        # Spot-check key invariants per scenario
        assert by_id["scenario_1"]["raw_details"]["power_user_1"]["esr"]["totalDocsExamined"] <= 60
        assert by_id["scenario_2"]["raw_details"]["keyset_duplicates"] == 0
        assert by_id["scenario_2"]["ab_comparison"]["right_metrics"]["boundary_tie_safe"] is True
        assert by_id["scenario_2"]["raw_details"]["naive_duplicates"] >= 1
        assert by_id["scenario_3"]["raw_details"]["part_b_bulk"]["crdt_e11000_count"] == 0
        assert by_id["scenario_3"]["raw_details"]["part_b_bulk"]["naive_e11000_count"] > 0
        assert by_id["scenario_4"]["raw_details"]["error_count"] == 0
        assert by_id["scenario_4"]["raw_details"]["overall_sla_pass"] is True
        assert by_id["scenario_5"]["raw_details"]["naive_queries"] == 1000
        assert by_id["scenario_5"]["raw_details"]["batched_cold_queries"] == 1
        assert by_id["scenario_5"]["raw_details"]["batched_warm_queries"] == 0
        assert by_id["scenario_5"]["raw_details"]["final_state"] == "ANSWERED"
        assert by_id["scenario_6"]["raw_details"]["api_list_expired_count"] == 0
        assert by_id["scenario_6"]["raw_details"]["detail_status_code"] == 410
        assert by_id["scenario_6"]["raw_details"]["guarded_resurrected_count"] == 0
        assert by_id["scenario_6"]["raw_details"]["unguarded_resurrected_count"] == 1
        assert by_id["scenario_7"]["raw_details"]["shared_reload_state"] == OPEN_STATE
        assert by_id["scenario_7"]["raw_details"]["fast_reload_state"] == "ANSWERED"
        assert by_id["scenario_7"]["raw_details"]["definition_cache_stats"]["hit_rate"] >= 0.99
        assert by_id["scenario_7"]["raw_details"]["etag_304_matched"] is True
        assert by_id["scenario_8"]["raw_details"]["benchmarks"]["one_year_power_user"]["p95_ms"] < 200.0

        # Ensure zero leftover test docs in any collection
        assert db["user_campaigns"].count_documents({}) == before_uc
        assert db["campaign_definitions"].count_documents({}) == before_cd
        assert db["user_hydration"].count_documents({}) == before_uh

    def test_run_single_scenario_dispatch(self, db) -> None:
        res = run_scenario("1", db=db)
        assert res["id"] == "scenario_1"
        assert res["passed"] is True


class TestCrdtAndSecurityHelpers:
    """Verify CRDT pipeline invariants, cursor encoding, and URI credential masking."""

    def test_build_crdt_upsert_op_omits_nulls_and_preserves_monotonic_state(self, db) -> None:
        now = datetime.now(timezone.utc)
        t1 = now - timedelta(minutes=10)
        t2 = now - timedelta(minutes=5)
        t3 = now - timedelta(minutes=1)
        req_id = uuid.uuid4()
        tenant_id = resolve_tenant_uuid(f"tenant_crdt_test_{uuid.uuid4().hex[:8]}")
        user_id = 777_001

        op_initial = build_crdt_upsert_op(
            request_id=req_id,
            tenant_id=tenant_id,
            user_id=user_id,
            campaign_id=SAMPLE_CAMPAIGN_UUID,
            state=OPEN_STATE,
            update_time=t1,
            created_at=t1,
            expiration_timestamp=now + timedelta(days=30),
            answer_status=None,
            answers=None,
        )
        set_stage = op_initial._doc[0]["$set"]
        assert "answerStatus" not in set_stage
        assert "answers" not in set_stage
        assert "updatedAt" not in set_stage

        coll = db["user_campaigns"]
        try:
            # 1. Insert initial TARGETED without answers/answerStatus -> no null keys persisted
            coll.bulk_write([op_initial], ordered=False)
            doc_0 = coll.find_one({"_id": req_id, "tenantId": tenant_id, "userId": user_id})
            assert doc_0 is not None
            assert isinstance(doc_0["tenantId"], uuid.UUID)
            assert isinstance(doc_0["userId"], int)
            assert "answerStatus" not in doc_0
            assert "answers" not in doc_0

            # 2. Apply ANSWERED + FULL + answers array at T2
            op_t2 = build_crdt_upsert_op(
                request_id=req_id,
                tenant_id=tenant_id,
                user_id=user_id,
                campaign_id=SAMPLE_CAMPAIGN_UUID,
                state="ANSWERED",
                update_time=t2,
                created_at=t1,
                expiration_timestamp=now + timedelta(days=30),
                answer_status="FULL",
                answers=[{"questionId": "q1", "optionIds": ["a2"], "comment": "T2"}],
                answers_update_time=t2,
            )
            coll.bulk_write([op_t2], ordered=False)

            # 3. Replay stale TARGETED / PARTIAL / older answers at T1 -> must NOT regress
            op_stale = build_crdt_upsert_op(
                request_id=req_id,
                tenant_id=tenant_id,
                user_id=user_id,
                campaign_id=SAMPLE_CAMPAIGN_UUID,
                state=OPEN_STATE,
                update_time=t1,
                created_at=t1,
                expiration_timestamp=now + timedelta(days=30),
                answer_status="PARTIAL",
                answers=[{"questionId": "q1", "optionIds": ["a1"], "comment": "Stale T1"}],
                answers_update_time=t1,
            )
            coll.bulk_write([op_stale], ordered=False)

            # 4. Apply newer answers array at T3 via 1-trip build_answer_update_op -> FULL stays FULL
            op_t3 = build_answer_update_op(
                request_id=req_id,
                tenant_id=tenant_id,
                answers=[{"questionId": "q1", "optionIds": ["a2"], "comment": "Solid T3"}],
                answer_status="PARTIAL",
                answers_update_time=t3,
            )
            res_t3 = coll.bulk_write([op_t3], ordered=False)
            assert res_t3.matched_count == 1

            final_doc = coll.find_one({"_id": req_id, "tenantId": tenant_id, "userId": user_id})
            assert final_doc is not None
            assert final_doc["state"] == "ANSWERED"
            assert final_doc["answerStatus"] == "FULL"
            assert final_doc["answers"][0]["comment"] == "Solid T3"
        finally:
            coll.delete_many({"tenantId": tenant_id})

    def test_cursor_round_trip(self) -> None:
        ts = datetime(2026, 12, 9, 10, 30, 45, 123000, tzinfo=timezone.utc)
        doc_id = uuid.uuid4()
        token = encode_cursor(ts, doc_id)
        decoded_ts, decoded_id = decode_cursor(token)
        assert decoded_ts == ts
        assert decoded_id == doc_id

    def test_mask_mongodb_uri(self) -> None:
        atlas_uri = "mongodb+srv://workshop_user:Sup3rS3cret!@cluster0.abcde.mongodb.net/?retryWrites=true&w=majority"
        masked = mask_mongodb_uri(atlas_uri)
        assert "workshop_user" not in masked
        assert "Sup3rS3cret!" not in masked
        assert masked == "mongodb+srv://***@cluster0.abcde.mongodb.net/?retryWrites=true&w=majority"

        std_uri = "mongodb://admin:p%40ssw0rd@10.0.1.25:27017/engage?authSource=admin"
        masked_std = mask_mongodb_uri(std_uri)
        assert "admin:" not in masked_std
        assert "p%40ssw0rd" not in masked_std
        assert masked_std == "mongodb://***@10.0.1.25:27017/engage?authSource=admin"

        local_uri = "mongodb://localhost:27017/?directConnection=true"
        assert mask_mongodb_uri(local_uri) == local_uri
        assert mask_mongodb_uri("") == ""
