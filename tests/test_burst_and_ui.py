"""Black-box acceptance tests for BurstEngine SLA execution and FastAPI UI/API endpoints."""

from __future__ import annotations

import re
import shutil
import subprocess
import time
import uuid
from pathlib import Path

from app.burst import BURST_PRESETS, BurstConfig, BurstEngine
from app.config import Settings
from app.crdt import resolve_tenant_uuid
import web_app


class TestBurstEngineSLA:
    """Verify BurstEngine runs concurrent CRDT writes + list/detail reads and cleans up."""

    def test_fast_local_burst_sla_and_cleanup(self, db) -> None:
        tenant_id = f"tenant_burst_pytest_{uuid.uuid4().hex[:8]}"
        engine = BurstEngine(db)
        cfg = BurstConfig(
            total_writes=6_000,
            target_rate_wps=2_000,
            batch_size=500,
            writer_workers=6,
            reader_workers=6,
            read_list_ratio=0.70,
            duplicate_ratio=0.15,
            write_concern="majority",
            tenant_id=tenant_id,
        )
        try:
            result = engine.run_sync(cfg)
            assert result["status"] == "completed", f"Unexpected status: {result}"
            assert result["writes_completed"] == 6_000
            assert result["error_count"] == 0
            assert result["list_reads"]["count"] > 0
            assert result["detail_reads"]["count"] > 0
            assert result["list_reads"]["p95_ms"] < 200.0
            assert result["detail_reads"]["p95_ms"] < 100.0
            assert result["overall_sla_pass"] is True
        finally:
            if engine.is_running:
                engine.stop()
            deleted = engine.cleanup(tenant_id)
            assert deleted > 0
            assert db["user_campaigns"].count_documents({"tenantId": resolve_tenant_uuid(tenant_id)}) == 0


class TestFastAPIEndpoints:
    """Verify all FastAPI presenter UI & API endpoints via TestClient."""

    def test_static_ui_assets(self, client) -> None:
        res_index = client.get("/")
        assert res_index.status_code == 200
        assert "Nexthink Engage" in res_index.text

        res_css = client.get("/static/styles.css")
        assert res_css.status_code == 200
        assert len(res_css.text) > 100

        res_js = client.get("/static/app.js")
        assert res_js.status_code == 200
        assert "/api/overview" in res_js.text

    def test_frontend_js_syntax_and_run_all_error_recovery(self, demo_dir: Path) -> None:
        app_js_path = demo_dir / "static" / "app.js"
        assert app_js_path.is_file()
        js_src = app_js_path.read_text(encoding="utf-8")

        node_bin = shutil.which("node")
        if node_bin:
            proc = subprocess.run(
                [node_bin, "--check", str(app_js_path)],
                capture_output=True,
                text=True,
                check=False,
            )
            assert proc.returncode == 0, f"node --check failed on app.js: {proc.stderr}"

        # Regression test: #btn-run-all-scenarios catch block must clear _running and re-render cards
        match = re.search(
            r'#btn-run-all-scenarios"\)\.addEventListener\("click".*?catch\s*\([^)]*\)\s*\{(?P<catch>.*?)\}\s*finally\s*\{(?P<finally>.*?)\}',
            js_src,
            flags=re.DOTALL,
        )
        assert match is not None, "Could not locate #btn-run-all-scenarios try/catch/finally block"
        catch_block = match.group("catch")
        finally_block = match.group("finally")
        assert "_running" in catch_block
        assert "renderScenarios()" in catch_block
        assert "btn.disabled = false" in finally_block

    def test_health_and_overview_mask_credentials(self, client, monkeypatch) -> None:
        res_health = client.get("/api/health")
        assert res_health.status_code == 200
        health = res_health.json()
        assert health["ok"] is True
        assert health["db_connected"] is True
        assert health["topology"] in ("replicaset", "standalone", "atlas", "sharded")
        assert health["db_name"]

        res_overview = client.get("/api/overview")
        assert res_overview.status_code == 200
        overview = res_overview.json()
        assert overview["db_connected"] is True
        assert overview["collections"]["user_campaigns"] >= 250_000
        assert overview["collections"]["campaign_definitions"] >= 120
        assert overview["collections"]["user_hydration"] >= 5_000
        assert len(overview["indexes"]["user_campaigns"]) >= 4  # _id_ + 3 custom
        assert len(overview["indexes"]["user_hydration"]) >= 2  # _id_ + 1 partial

        # Verify credentials are masked if MONGODB_URI contains userinfo (without closing singleton client)
        masked_settings = Settings(
            mongodb_uri="mongodb://secret_user:top_secret_pw@localhost:27017/?directConnection=true",
            demo_db=overview["db_name"],
        )
        monkeypatch.setattr(web_app, "get_settings", lambda: masked_settings)
        res_masked = client.get("/api/overview")
        assert res_masked.status_code == 200
        masked_body = res_masked.json()
        assert "secret_user" not in masked_body["masked_uri"]
        assert "top_secret_pw" not in masked_body["masked_uri"]
        assert masked_body["masked_uri"].startswith("mongodb://***@")

    def test_scenarios_and_critique_and_seed_endpoints(self, client) -> None:
        res_list = client.get("/api/scenarios")
        assert res_list.status_code == 200
        scenarios = res_list.json()
        assert len(scenarios) == 8
        assert [s["id"] for s in scenarios] == [f"scenario_{i}" for i in range(1, 9)]

        res_s1 = client.post("/api/scenarios/scenario_1/run")
        assert res_s1.status_code == 200
        s1 = res_s1.json()
        assert s1["id"] == "scenario_1"
        assert s1["passed"] is True
        assert len(s1["assertions"]) >= 3

        res_404 = client.post("/api/scenarios/scenario_99/run")
        assert res_404.status_code == 404

        res_critique = client.get("/api/critique")
        assert res_critique.status_code == 200
        critique = res_critique.json()
        assert len(critique["gaps"]) == 6
        assert len(critique["audience_profiles"]) == 4
        assert len(critique["mongodb_vs_dynamodb"]) >= 4
        assert len(critique["clickhouse_vs_mongodb"]) >= 3
        assert "Time Series" in critique["standard_vs_timeseries"]["verdict"]
        assert len(critique["raw_markdown"]) > 500

        # Safe idempotent seed check (if_empty=True preserves the 250k dataset)
        res_seed = client.post(
            "/api/seed",
            json={"count": 250_000, "drop": False, "if_empty": True},
        )
        assert res_seed.status_code == 200
        seed_body = res_seed.json()
        assert seed_body["skipped"] is True
        assert seed_body["user_campaigns"] >= 250_000

    def test_burst_api_lifecycle_and_409_guard(self, client, db) -> None:
        res_presets = client.get("/api/burst/presets")
        assert res_presets.status_code == 200
        presets = res_presets.json()
        assert set(presets["by_id"].keys()) == set(BURST_PRESETS.keys())

        tenant_id = f"tenant_burst_api_{uuid.uuid4().hex[:8]}"
        payload = {
            "total_writes": 20_000,
            "target_rate_wps": 1_000,
            "batch_size": 500,
            "writer_workers": 4,
            "reader_workers": 4,
            "read_list_ratio": 0.70,
            "duplicate_ratio": 0.15,
            "write_concern": "majority",
            "tenant_id": tenant_id,
        }

        try:
            res_start = client.post("/api/burst/start", json=payload)
            assert res_start.status_code == 200
            assert res_start.json()["status"] == "running"

            # Duplicate start while running must return 409 Conflict
            res_dup = client.post("/api/burst/start", json=payload)
            assert res_dup.status_code == 409

            time.sleep(0.3)
            res_status = client.get("/api/burst/status")
            assert res_status.status_code == 200
            status_body = res_status.json()
            assert status_body["status"] in ("running", "completed")
            assert "list_reads" in status_body
            assert "detail_reads" in status_body

            res_stop = client.post("/api/burst/stop")
            assert res_stop.status_code == 200
            assert res_stop.json()["status"] in ("stopped", "completed")
        finally:
            client.post("/api/burst/stop")
            res_cleanup = client.post("/api/burst/cleanup", json={"tenant_id": tenant_id})
            assert res_cleanup.status_code == 200
            assert res_cleanup.json()["tenant_id"] == tenant_id
            assert db["user_campaigns"].count_documents({"tenantId": resolve_tenant_uuid(tenant_id)}) == 0

    def test_connection_switch_and_reset_endpoints(self, client) -> None:
        # Test active connection ping endpoint
        res_ping = client.post("/api/connection/test", json={})
        assert res_ping.status_code == 200
        ping_body = res_ping.json()
        assert ping_body["ok"] is True
        assert ping_body["ping_ms"] >= 0
        assert ping_body["tested_active"] is True

        # Invalid URI scheme must return 400
        res_bad = client.post("/api/connection", json={"uri": "http://not-mongo:27017"})
        assert res_bad.status_code == 400

        # Switching to the live local URI + resetting must succeed cleanly
        cur_settings = web_app.get_settings()
        try:
            res_ok = client.post(
                "/api/connection",
                json={
                    "uri": cur_settings.mongodb_uri,
                    "db_name": cur_settings.demo_db,
                    "ensure_indexes_now": True,
                },
            )
            assert res_ok.status_code == 200
            body = res_ok.json()
            assert body["db_connected"] is True
            assert body["db_name"] == cur_settings.demo_db
        finally:
            res_reset = client.post("/api/connection/reset")
            assert res_reset.status_code == 200
            assert res_reset.json()["db_connected"] is True
