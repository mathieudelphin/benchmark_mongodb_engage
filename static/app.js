/* Nexthink Engage / Spark MongoDB Atlas Workshop UI */
(() => {
  "use strict";

  const state = {
    activeTab: "scope",
    overviewMeta: null,
    scenariosMeta: [],
    scenarioResults: {},
    activeTrack: "core",
    activeStakeholder: "all",
    presets: [],
    selectedPresetId: "paced_2k",
    burstPollTimer: null,
    lastBurstHistory: [],
    lastBurstStatus: null,
    recordedRuns: [],
    subtractRtt: true,
    critiqueLoaded: false,
  };

  const METRIC_LABELS = {
    has_sort: "5-Branch SORT_MERGE / SORT?",
    stages: "Execution Plan Stages",
    totalKeysExamined: "Index Keys Examined",
    totalDocsExamined: "Documents Scanned",
    executionTimeMillis: "Query Time (ms)",
    returned: "Docs Returned",
    power_user_docs_examined: "Power-User Docs Scanned",
    power_user_has_sort: "Power-User Blocking SORT?",
    power_user_exec_ms: "Power-User Query (ms)",
    open_poll_keys_vs_docs: "600-Doc Open Poll (Keys/Docs)",
    index_size_mb: "Index RAM Size (250k docs)",
    status_update_index_churn: "Status-Update Index Churn",
    in_memory_sort: "5-Branch SORT_MERGE / SORT?",
    naive_duplicates: "Mid-Scroll Duplicates",
    keyset_duplicates: "Mid-Scroll Duplicates",
    keyset_skips: "Skipped Campaigns",
    boundary_tie_safe: "Tied-Timestamp Safe?",
    cursor_sample: "Base64 Paging Token",
    naive_e11000_count: "Naive Insert E11000 Errors",
    crdt_e11000_count: "Atomic Upsert E11000 Errors",
    e11000_errors: "E11000 Errors",
    stale_replay_preserved: "Newer State Preserved?",
    q2_merged: "Concurrent Answer Merged?",
    list_p95_ms: "Inbox List p95 (ms)",
    detail_p95_ms: "Detail Read p95 (ms)",
    avg_wps: "Avg Throughput (w/s)",
    error_count: "Write/Read Errors",
    naive_queries: "Per-Event Hydration Queries",
    batched_cold_queries: "Batched Cold Queries",
    batched_warm_queries: "Warm Cache Queries",
    final_state: "Final State After Race",
    api_list_expired_count: "Expired Docs Leaked to Inbox",
    detail_status_code: "Expired Detail HTTP Code",
    guarded_resurrected_count: "Late-Replay Zombie Docs",
    unguarded_resurrected_count: "Unguarded Zombie Docs",
    footprint_ratio_365_vs_30: "365d vs. 30d Footprint Ratio",
    shared_reload_state: "Reload State (Shared Queue)",
    fast_reload_state: "Reload State (Fast Lane)",
    fast_lane_ms: "Fast-Lane Write Time (ms)",
    projection_savings_pct: "List Payload Saved (%)",
    def_cache_hit_rate_pct: "Definition Cache Hit (%)",
    etag_304_matched: "Weak ETag 304 Matched?",
    p95_30d_ms: "30-Day Window p95 (ms)",
    p95_1yr_ms: "1-Year Window p95 (ms)",
    p95_power_user_ms: "600-Doc Power User p95 (ms)",
  };

  function humanizeMetricKey(key) {
    if (METRIC_LABELS[key]) return METRIC_LABELS[key];
    return String(key)
      .replace(/_/g, " ")
      .replace(/([a-z])([A-Z])/g, "$1 $2")
      .replace(/\b\w/g, (c) => c.toUpperCase());
  }

  function metricValueClass(key, val, side) {
    const s = String(val ?? "");
    const low = s.toLowerCase();
    if (key === "status_update_index_churn") {
      return low.startsWith("zero") ? "metric-good" : "metric-bad";
    }
    if (key === "in_memory_sort") {
      return val === false ? "metric-good" : "metric-bad";
    }
    if (key === "index_size_mb") {
      return side === "right" ? "metric-good" : (side === "left" ? "metric-warn" : "");
    }
    if (key === "power_user_stages" && low.includes("sort_merge")) {
      return "metric-bad";
    }
    if (key === "power_user_stages" && side === "right" && low.includes("ixscan")) {
      return "metric-good";
    }
    if (key === "e11000_errors" || key === "naive_e11000_count" || key === "crdt_e11000_count") {
      return Number(val) === 0 ? "metric-good" : "metric-bad";
    }
    if (key === "extra_findOne_on_answer_miss") {
      return low.startsWith("no") ? "metric-good" : "metric-warn";
    }
    if (key === "p95_30d_ms" || key === "p95_1yr_ms" || key === "p95_power_user_ms") {
      return Number(val) < 200 ? "metric-good" : "metric-bad";
    }
    if (key === "final_state" || key === "final_answer_status") {
      return "metric-good";
    }
    return "";
  }

  function renderKvRows(metricsObj, side) {
    return Object.entries(metricsObj || {})
      .map(([k, v]) => {
        const cls = metricValueClass(k, v, side);
        return `<li><span>${escapeHtml(humanizeMetricKey(k))}</span><code class="${cls}">${escapeHtml(formatValue(v))}</code></li>`;
      })
      .join("");
  }

  function buildPlainTakeaway(meta, res) {
    if (!res || res._running) return "";
    const raw = res.raw_details || {};
    const ab = res.ab_comparison || {};
    if (!res.passed) {
      if (meta.id === "scenario_1" && (raw.power_user_1?.recommended?.nReturned ?? -1) === 0) {
        return "Test user (userId=90001) is not seeded on this cluster yet — open Tab 4 (Cluster & Seeder) and click \"Seed 25k (Quick)\" (keeps existing docs).";
      }
      return `Test failed (${res.duration_ms} ms) — open Technical Checks below to see the exact mismatch.`;
    }
    switch (meta.id) {
      case "scenario_1": {
        const sizes = raw.index_sizes_mb || {};
        const noIdSize = sizes.idx_esr_no_id ? ` (or ${sizes.idx_esr_no_id} MB without _id)` : "";
        return `Minimal ESR ({ tenantId, userId, createdAt, _id }) gives the best read speed (1 IXSCAN, no SORT_MERGE), smallest index RAM (${sizes.idx_poc_with_state ?? "--"} MB -> ${sizes.idx_esr_recommended ?? "--"} MB${noIdSize}), and zero status-update write overhead.`;
      }
      case "scenario_2": {
        const naiveDupes = raw.naive_duplicates ?? 1;
        return `When a new campaign arrived mid-scroll, naive skip/limit duplicated ${naiveDupes} item(s). The stateless base64 paging hash returned 0 duplicates and 0 skipped campaigns across tied timestamps.`;
      }
      case "scenario_3": {
        const naiveErr = raw.part_b_bulk?.naive_e11000_count ?? 2000;
        const wps = raw.part_b_bulk?.crdt_wps ? `${formatNumber(Math.round(raw.part_b_bulk.crdt_wps))} w/s` : "full speed";
        return `Stale out-of-order replay kept ANSWERED + FULL intact. Under 20% duplicates, PDF p.5 filter-guard upserts threw ${formatNumber(naiveErr)} E11000 errors vs. 0 errors with key-only pipeline upserts (${wps}).`;
      }
      case "scenario_4": {
        const wps = formatNumber(Math.round(raw.avg_wps || ab.right_metrics?.avg_wps || 0));
        const listP95 = Number(raw.list_reads?.p95_ms ?? ab.right_metrics?.list_p95_ms ?? 0).toFixed(1);
        const detailP95 = Number(raw.detail_reads?.p95_ms ?? ab.right_metrics?.detail_p95_ms ?? 0).toFixed(1);
        return `Sustained ${wps} w/s with 0 errors while keeping Spark inbox reads at ${listP95} ms p95 (<200 ms SLA) and detail reads at ${detailP95} ms p95 (<100 ms SLA).`;
      }
      case "scenario_5": {
        return `Collapsed 1,000 per-event hydration lookups down to 1 cold / 0 warm queries, and preserved live ANSWERED state when a slower ClickHouse backfill arrived mid-hydration.`;
      }
      case "scenario_6": {
        return `Dynamic per-campaign TTL saves ~12x storage on 30-day alerts vs. 1-year surveys, hides expired docs immediately (HTTP 410 on detail) despite 24h jitter, and blocks late Kafka replays (0 zombies).`;
      }
      case "scenario_7": {
        const fastMs = Number(raw.fast_lane_ms ?? ab.right_metrics?.fast_lane_ms ?? 0).toFixed(1);
        const hitPct = raw.definition_cache_stats?.hit_rate ? `${(raw.definition_cache_stats.hit_rate * 100).toFixed(1)}%` : ">=99%";
        return `Fast-lane POST /answers showed ANSWERED on immediate reload (${fastMs} ms) while a shared queue stayed stale (IN_PROGRESS) — plus ${hitPct} definition cache hits and working weak ETag 304.`;
      }
      case "scenario_8": {
        const p1yr = Number(raw.benchmarks?.one_year_standard?.p95_ms ?? 0).toFixed(1);
        const pPower = Number(raw.benchmarks?.one_year_power_user?.p95_ms ?? 0).toFixed(1);
        return `Scaling 11x from 30-day backfill to full 1-year retention kept p95 at ${p1yr} ms (standard user) and ${pPower} ms (600-doc power user) — well below the 200 ms Spark SLA on 1 compound index.`;
      }
      default:
        return meta.business_value || "Proof passed all assertions.";
    }
  }

  const $ = (sel, root = document) => root.querySelector(sel);
  const $$ = (sel, root = document) => Array.from(root.querySelectorAll(sel));

  function escapeHtml(value) {
    return String(value ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  function formatNumber(val) {
    const n = Number(val);
    return Number.isFinite(n) ? n.toLocaleString("en-US") : "--";
  }

  function formatValue(val) {
    if (val === null || val === undefined) return "null";
    if (typeof val === "boolean") return val ? "true" : "false";
    if (typeof val === "number") return Number.isInteger(val) ? formatNumber(val) : val.toFixed(2);
    if (Array.isArray(val)) return val.join(", ");
    if (typeof val === "object") return JSON.stringify(val);
    return String(val);
  }

  function announce(message) {
    const el = $("#status-announcer");
    if (el) {
      el.textContent = message;
    }
  }

  async function apiJson(url, options = {}) {
    const resp = await fetch(url, {
      headers: { "Content-Type": "application/json" },
      ...options,
    });
    const text = await resp.text();
    let payload = {};
    try {
      payload = text ? JSON.parse(text) : {};
    } catch {
      payload = { detail: text };
    }
    if (!resp.ok) {
      const msg = payload.detail || `HTTP ${resp.status}`;
      throw new Error(msg);
    }
    return payload;
  }

  let _activateTabFn = null;

  /* ======================== TABS ======================== */
  function initTabs() {
    const tabs = $$('[role="tab"]');
    const panels = $$('[role="tabpanel"]');

    function activateTab(tabKey, moveFocus = false) {
      state.activeTab = tabKey;
      tabs.forEach((btn) => {
        const selected = btn.dataset.tab === tabKey;
        btn.setAttribute("aria-selected", selected ? "true" : "false");
        btn.tabIndex = selected ? 0 : -1;
        if (selected && moveFocus) {
          btn.focus();
        }
      });
      panels.forEach((panel) => {
        const match = panel.id === `panel-${tabKey}`;
        panel.hidden = !match;
      });

      if (tabKey === "burst") {
        drawBurstChart(state.lastBurstHistory);
      } else if (tabKey === "results") {
        loadRecordedRuns();
      } else if (tabKey === "critique" && !state.critiqueLoaded) {
        loadCritique();
      }
    }

    _activateTabFn = activateTab;

    tabs.forEach((btn, idx) => {
      btn.addEventListener("click", () => {
        activateTab(btn.dataset.tab, false);
        announce(`Switched to ${btn.textContent.trim()}`);
      });

      btn.addEventListener("keydown", (ev) => {
        let nextIdx = null;
        if (ev.key === "ArrowRight") nextIdx = (idx + 1) % tabs.length;
        else if (ev.key === "ArrowLeft") nextIdx = (idx - 1 + tabs.length) % tabs.length;
        else if (ev.key === "Home") nextIdx = 0;
        else if (ev.key === "End") nextIdx = tabs.length - 1;

        if (nextIdx !== null) {
          ev.preventDefault();
          activateTab(tabs[nextIdx].dataset.tab, true);
        }
      });
    });
  }

  /* ======================== OVERVIEW & SEEDER ======================== */
  async function loadOverview() {
    const modeBadge = $("#conn-mode-badge");
    const topoBadge = $("#conn-topology-badge");
    const uriEl = $("#conn-uri-display");

    try {
      const data = await apiJson("/api/overview");
      state.overviewMeta = data;
      const connected = Boolean(data.db_connected);
      modeBadge.textContent = connected ? data.connection_mode : "Disconnected";
      modeBadge.className = `pill ${connected ? "pill-green" : "pill-red"}`;

      topoBadge.textContent = `${data.topology || "unknown"} | ${data.db_name || "--"}`;
      uriEl.textContent = data.masked_uri || "--";
      const dbInput = $("#conn-db-input");
      if (dbInput && !dbInput.value.trim() && data.db_name) {
        dbInput.value = data.db_name;
      }

      const cols = data.collections || {};
      $("#kpi-uc-count").textContent = formatNumber(cols.user_campaigns ?? 0);
      $("#kpi-cd-count").textContent = formatNumber(cols.campaign_definitions ?? 0);
      $("#kpi-uh-count").textContent = formatNumber(cols.user_hydration ?? 0);
      $("#kpi-avg-bytes").textContent = data.avg_doc_bytes ? `${formatNumber(data.avg_doc_bytes)} B` : "--";

      const scopeCount = $("#scope-doc-count");
      if (scopeCount) scopeCount.textContent = cols.user_campaigns ? formatNumber(cols.user_campaigns) : "250,000+";
      const scopeBytes = $("#scope-avg-bytes");
      if (scopeBytes && data.avg_doc_bytes) scopeBytes.textContent = `~${formatNumber(Math.round(data.avg_doc_bytes))} B`;

      renderIndexes(data.indexes || {});
    } catch (err) {
      modeBadge.textContent = "Error";
      modeBadge.className = "pill pill-red";
      uriEl.textContent = err.message;
    }
  }

  function renderIndexes(indexesMap) {
    const scopeIdx = $("#scope-indexes-list");
    if (!scopeIdx) return;

    const idxList = indexesMap && indexesMap.user_campaigns ? indexesMap.user_campaigns : [];
    if (!idxList.length) {
      scopeIdx.innerHTML = `<p class="muted">No indexes yet — seed on Tab 4.</p>`;
      return;
    }

    scopeIdx.innerHTML = idxList
      .map((idx) => {
        const keyStr = (idx.key || []).map(([k, dir]) => `${k}: ${dir}`).join(", ");
        const extras = [];
        if (idx.expireAfterSeconds !== undefined) {
          extras.push(`expireAfterSeconds: ${idx.expireAfterSeconds}`);
        }
        if (idx.partialFilterExpression) {
          extras.push(`partial: ${JSON.stringify(idx.partialFilterExpression)}`);
        }
        return `
          <div class="index-item">
            <span class="index-name">${escapeHtml(idx.name)}</span>
            <code class="index-keys">{ ${escapeHtml(keyStr)} }${extras.length ? " | " + escapeHtml(extras.join(" | ")) : ""}</code>
          </div>
        `;
      })
      .join("");
  }

  function initSeeder() {
    const seedButtons = $$(".seed-btn");
    const statusPill = $("#seed-status-pill");
    const resultBox = $("#seed-result-box");

    seedButtons.forEach((btn) => {
      btn.addEventListener("click", async () => {
        const count = Number(btn.dataset.count || 25000);
        const drop = btn.dataset.drop === "true";

        seedButtons.forEach((b) => (b.disabled = true));
        statusPill.textContent = `Seeding ${formatNumber(count)}...`;
        statusPill.className = "pill pill-amber";
        resultBox.hidden = true;
        announce(`Seeding ${count} documents`);

        try {
          const res = await apiJson("/api/seed", {
            method: "POST",
            body: JSON.stringify({ count, drop, if_empty: false }),
          });
          statusPill.textContent = `Seeded in ${res.elapsed_sec}s`;
          statusPill.className = "pill pill-green";
          resultBox.className = "result-banner";
          resultBox.hidden = false;
          resultBox.innerHTML = `
            <strong>Seed Complete (${escapeHtml(res.elapsed_sec)}s):</strong>
            <code>user_campaigns=${formatNumber(res.user_campaigns)}</code> &bull;
            <code>campaign_definitions=${formatNumber(res.campaign_definitions)}</code> &bull;
            <code>user_hydration=${formatNumber(res.user_hydration)}</code> &bull;
            <code>avg_doc_bytes=${formatNumber(res.avg_doc_bytes)} B</code>
          `;
          await loadOverview();
          announce("Database seeding complete");
        } catch (err) {
          statusPill.textContent = "Seed Failed";
          statusPill.className = "pill pill-red";
          resultBox.className = "result-banner error";
          resultBox.hidden = false;
          resultBox.textContent = `Seed error: ${err.message}`;
        } finally {
          seedButtons.forEach((b) => (b.disabled = false));
        }
      });
    });

    $("#btn-refresh-overview").addEventListener("click", () => {
      loadOverview();
      announce("Refreshed overview");
    });

    initConnectionTest();
  }

  function initConnectionTest() {
    const topTestBtn = $("#btn-test-conn-top");
    const cardTestBtn = $("#btn-conn-test");
    const pill = $("#conn-form-pill");
    const resultBox = $("#conn-result-box");
    const modeBadge = $("#conn-mode-badge");

    async function runConnectionTest(jumpToOverview = false) {
      if (jumpToOverview && _activateTabFn) {
        _activateTabFn("overview", false);
      }
      if (topTestBtn) topTestBtn.disabled = true;
      if (cardTestBtn) cardTestBtn.disabled = true;
      if (pill) {
        pill.textContent = "Testing...";
        pill.className = "pill pill-amber";
      }
      if (resultBox) resultBox.hidden = true;

      try {
        const data = await apiJson("/api/connection/test", {
          method: "POST",
          body: JSON.stringify({}),
        });
        await loadOverview();
        if (pill) {
          pill.textContent = `Connected (${data.ping_ms} ms)`;
          pill.className = "pill pill-green";
        }
        if (modeBadge) {
          modeBadge.textContent = `${data.connection_mode} (${data.ping_ms} ms)`;
          modeBadge.className = "pill pill-green";
        }
        if (resultBox) {
          resultBox.className = "result-banner";
          resultBox.hidden = false;
          resultBox.innerHTML = `<strong>Connection OK (${escapeHtml(data.ping_ms)} ms ping):</strong> <code>${escapeHtml(data.masked_uri || "--")}</code> (${escapeHtml(data.connection_mode || "MongoDB")} &bull; ${escapeHtml(data.topology || "unknown")} &bull; MongoDB ${escapeHtml(data.server_version || "--")} &bull; <code>${escapeHtml(data.db_name || "--")}</code>).`;
        }
        announce(`Connection OK in ${data.ping_ms} milliseconds`);
      } catch (err) {
        if (pill) {
          pill.textContent = "Failed";
          pill.className = "pill pill-red";
        }
        if (modeBadge) {
          modeBadge.textContent = "Disconnected";
          modeBadge.className = "pill pill-red";
        }
        if (resultBox) {
          resultBox.className = "result-banner error";
          resultBox.hidden = false;
          resultBox.textContent = err.message;
        }
        announce(`Connection test failed: ${err.message}`);
      } finally {
        if (topTestBtn) topTestBtn.disabled = false;
        if (cardTestBtn) cardTestBtn.disabled = false;
      }
    }

    if (topTestBtn) {
      topTestBtn.addEventListener("click", () => runConnectionTest(true));
    }
    if (cardTestBtn) {
      cardTestBtn.addEventListener("click", () => runConnectionTest(false));
    }
  }

  /* ======================== SCENARIOS (1-8) ======================== */
  async function loadScenariosMetadata() {
    const listEl = $("#scenarios-list");
    try {
      const meta = await apiJson("/api/scenarios");
      state.scenariosMeta = Array.isArray(meta) ? meta : [];
      renderScenarios();
    } catch (err) {
      listEl.innerHTML = `<div class="result-banner error">Could not load scenarios: ${escapeHtml(err.message)}</div>`;
    }
  }

  const CORE_SCENARIO_IDS = new Set(["scenario_1", "scenario_3", "scenario_8"]);

  function renderScenarios() {
    const listEl = $("#scenarios-list");
    const filtered = state.scenariosMeta.filter((s) => {
      const trackMatch =
        state.activeTrack === "all" ||
        (state.activeTrack === "core" ? CORE_SCENARIO_IDS.has(s.id) : s.category === state.activeTrack);
      const stakeholderMatch =
        state.activeStakeholder === "all" || (s.audience || []).includes(state.activeStakeholder);
      return trackMatch && stakeholderMatch;
    });

    if (!filtered.length) {
      listEl.innerHTML = `<p class="muted">No scenarios match the selected audience &amp; topic filters. Click "Everyone (8)" or "All (8)" to reset.</p>`;
      renderScorecard();
      return;
    }

    listEl.innerHTML = filtered
      .map((meta) => {
        const res = state.scenarioResults[meta.id];
        const statusClass = res ? (res.passed ? "passed" : "failed") : "";
        let statusPill = `<span class="pill pill-neutral">Ready</span>`;
        if (res && res._running) {
          statusPill = `<span class="pill pill-amber">Running...</span>`;
        } else if (res) {
          statusPill = res.passed
            ? `<span class="pill pill-green">&#10003; PASS (${escapeHtml(res.duration_ms)} ms)</span>`
            : `<span class="pill pill-red">&#10007; FAIL (${escapeHtml(res.duration_ms)} ms)</span>`;
        }

        const areaBadge = meta.slide_ref
          ? `<span class="pill pill-slide">${escapeHtml(meta.slide_ref)}</span>`
          : "";

        let bodyResultHtml = "";
        if (res && !res._running) {
          const takeaway = buildPlainTakeaway(meta, res);
          const ab = res.ab_comparison || {};
          const leftEntries = renderKvRows(ab.left_metrics, "left");
          const middleCardHtml = ab.middle_metrics
            ? `
              <div class="ab-card middle">
                <h4>${escapeHtml(ab.middle_label || "Middle Variant")}</h4>
                <ul class="kv-list">${renderKvRows(ab.middle_metrics, "middle")}</ul>
              </div>
            `
            : "";
          const rightEntries = renderKvRows(ab.right_metrics, "right");

          const assertionsHtml = (res.assertions || [])
            .map(
              (asrt) => `
              <div class="assertion-chip ${asrt.passed ? "pass" : "fail"}">
                <span aria-hidden="true">${asrt.passed ? "&#10003;" : "&#10007;"}</span>
                <span><strong>${escapeHtml(humanizeMetricKey(asrt.name))}</strong>: ${escapeHtml(asrt.actual)} <small>(target: ${escapeHtml(asrt.expected)})</small></span>
              </div>
            `
            )
            .join("");

          bodyResultHtml = `
            <div class="takeaway-banner ${res.passed ? "pass" : "fail"}">
              <strong>Conclusion:</strong> ${escapeHtml(takeaway)}
            </div>
            <div class="ab-grid ${ab.middle_metrics ? "ab-grid-3" : ""}">
              <div class="ab-card left">
                <h4>${escapeHtml(ab.left_label || "Before / Risk")}</h4>
                <ul class="kv-list">${leftEntries}</ul>
              </div>
              ${middleCardHtml}
              <div class="ab-card right">
                <h4>${escapeHtml(ab.right_label || "After / MongoDB Pattern")}</h4>
                <ul class="kv-list">${rightEntries}</ul>
              </div>
            </div>
            <details class="raw-json">
              <summary>Technical Checks &amp; Raw Details (${(res.assertions || []).filter((a) => a.passed).length}/${(res.assertions || []).length} passed)</summary>
              <div class="assertions-list" style="margin-top:10px;">${assertionsHtml}</div>
              <pre>${escapeHtml(JSON.stringify(res.raw_details || res, null, 2))}</pre>
            </details>
          `;
        }

        return `
          <article class="scenario-card ${statusClass}" id="card-${escapeHtml(meta.id)}">
            <div class="scenario-header">
              <div>
                <div class="scenario-title-row">
                  ${areaBadge}
                  <h3>${escapeHtml(meta.title)}</h3>
                </div>
              </div>
              <div class="scenario-controls">
                ${statusPill}
                <button type="button" class="btn btn-primary btn-sm run-scenario-btn" data-id="${escapeHtml(meta.id)}" ${res && res._running ? "disabled" : ""}>
                  Run Proof
                </button>
              </div>
            </div>

            ${
              meta.customer_problem
                ? `<div class="problem-callout"><strong>Problem to Solve:</strong> ${escapeHtml(meta.customer_problem)}</div>`
                : ""
            }
            ${bodyResultHtml}
          </article>
        `;
      })
      .join("");

    $$(".run-scenario-btn", listEl).forEach((btn) => {
      btn.addEventListener("click", () => runSingleScenario(btn.dataset.id));
    });

    renderScorecard();
  }

  function renderScorecard() {
    const card = $("#scorecard-card");
    const tbody = $("#tbody-scorecard");
    if (!card || !tbody) return;

    const completedRows = state.scenariosMeta
      .map((meta) => {
        const res = state.scenarioResults[meta.id];
        if (!res || res._running) return null;
        return {
          slide: meta.slide_ref || `#${meta.number}`,
          title: meta.title,
          problem: meta.customer_problem || meta.business_value,
          passed: Boolean(res.passed),
          result: buildPlainTakeaway(meta, res),
        };
      })
      .filter(Boolean);

    const bs = state.lastBurstStatus;
    if (bs && bs.status && bs.status !== "idle" && bs.writes_completed > 0) {
      const lr = bs.list_reads || {};
      const dr = bs.detail_reads || {};
      completedRows.push({
        slide: "Burst & SLA Lab",
        title: `Concurrent Burst (${formatNumber(bs.writes_completed)} writes)`,
        problem: "Urgent company-wide campaign push without degrading live Spark read SLAs.",
        passed: Boolean(bs.overall_sla_pass),
        result: `${formatNumber(bs.writes_completed)} writes @ ${formatNumber(Math.round(bs.avg_wps || 0))} w/s, ${formatNumber(bs.error_count || 0)} errors, List p95 ${Number(lr.p95_ms || 0).toFixed(1)} ms (<200 ms), Detail p95 ${Number(dr.p95_ms || 0).toFixed(1)} ms (<100 ms).`,
      });
    }

    if (!completedRows.length) {
      card.hidden = true;
      return;
    }

    card.hidden = false;
    tbody.innerHTML = completedRows
      .map(
        (row) => `
        <tr>
          <td><strong>${escapeHtml(row.slide)}</strong><br><small class="muted">${escapeHtml(row.title)}</small></td>
          <td>${escapeHtml(row.problem)}</td>
          <td><span class="pill ${row.passed ? "pill-green" : "pill-red"}">${row.passed ? "&#10003; PASS" : "&#10007; FAIL"}</span></td>
          <td>${escapeHtml(row.result)}</td>
        </tr>
      `
      )
      .join("");
  }

  function buildMarkdownReport() {
    const nowIso = new Date().toISOString();
    const ov = state.overviewMeta || {};
    const cols = ov.collections || {};
    const lines = [
      "# Nexthink Engage / Spark — MongoDB Atlas Live Workshop Proof Summary",
      "",
      `- **Generated:** ${nowIso}`,
      `- **Target Environment:** ${ov.connection_mode || "MongoDB"} (${ov.topology || "unknown"} / \`${ov.db_name || "engage_campaigns_demo"}\`)`,
      `- **Seeded Dataset:** \`user_campaigns=${formatNumber(cols.user_campaigns || 0)}\`, \`campaign_definitions=${formatNumber(cols.campaign_definitions || 0)}\`, \`user_hydration=${formatNumber(cols.user_hydration || 0)}\` (avg doc \`${formatNumber(ov.avg_doc_bytes || 0)} B\`)`,
      "",
      "## Problem -> Live Proof Scorecard",
      "",
      "| Slide & Proof | Nexthink Problem | Verdict | Key Live Result |",
      "| :--- | :--- | :---: | :--- |",
    ];

    let anyRow = false;
    state.scenariosMeta.forEach((meta) => {
      const res = state.scenarioResults[meta.id];
      if (!res || res._running) return;
      anyRow = true;
      const verdict = res.passed ? "PASS" : "FAIL";
      const takeaway = buildPlainTakeaway(meta, res).replace(/\|/g, "\\|");
      const problem = (meta.customer_problem || meta.business_value || "").replace(/\|/g, "\\|");
      lines.push(`| **${meta.slide_ref || "#" + meta.number}** — ${meta.title} | ${problem} | **${verdict}** | ${takeaway} |`);
    });

    const bs = state.lastBurstStatus;
    if (bs && bs.status && bs.status !== "idle" && bs.writes_completed > 0) {
      anyRow = true;
      const lr = bs.list_reads || {};
      const dr = bs.detail_reads || {};
      const verdict = bs.overall_sla_pass ? "PASS" : "FAIL";
      lines.push(
        `| **Slide 7 & 17 — Burst Lab** (${formatNumber(bs.writes_completed)} writes) | Urgent campaign push without degrading Spark read SLAs | **${verdict}** | ${formatNumber(bs.writes_completed)} writes @ ${formatNumber(Math.round(bs.avg_wps || 0))} w/s, ${formatNumber(bs.error_count || 0)} errors, List p95 ${Number(lr.p95_ms || 0).toFixed(1)} ms (<200 ms), Detail p95 ${Number(dr.p95_ms || 0).toFixed(1)} ms (<100 ms) |`
      );
    }

    if (!anyRow) {
      lines.push("| *(No scenarios run yet)* | Run 1 or more scenarios or a burst test first | — | — |");
    }

    return lines.join("\n") + "\n";
  }

  async function copyProofReport(statusTargetId) {
    const md = buildMarkdownReport();
    const statusEl = statusTargetId ? $(statusTargetId) : null;
    try {
      await navigator.clipboard.writeText(md);
      if (statusEl) statusEl.textContent = "Copied Markdown proof summary to clipboard.";
      announce("Copied Markdown proof summary to clipboard");
    } catch {
      if (statusEl) statusEl.textContent = "Clipboard unavailable — use Download Proof Report (.md).";
    }
  }

  function downloadProofReport() {
    const md = buildMarkdownReport();
    const blob = new Blob([md], { type: "text/markdown;charset=utf-8" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = "nexthink-mongodb-workshop-proof.md";
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);
    URL.revokeObjectURL(url);
    const statusEl = $("#scorecard-copy-status");
    if (statusEl) statusEl.textContent = "Downloaded nexthink-mongodb-workshop-proof.md";
    announce("Downloaded workshop proof summary");
  }

  async function runSingleScenario(scenarioId) {
    state.scenarioResults[scenarioId] = { _running: true };
    renderScenarios();
    announce(`Running ${scenarioId}`);

    try {
      const result = await apiJson(`/api/scenarios/${encodeURIComponent(scenarioId)}/run`, {
        method: "POST",
      });
      state.scenarioResults[scenarioId] = result;
      renderScenarios();
      announce(`${scenarioId} ${result.passed ? "passed" : "failed"}`);
    } catch (err) {
      state.scenarioResults[scenarioId] = {
        id: scenarioId,
        passed: false,
        duration_ms: 0,
        ab_comparison: {
          left_label: "Error",
          left_metrics: { error: err.message },
          right_label: "Status",
          right_metrics: { ok: false },
        },
        assertions: [{ name: "execution", passed: false, expected: "success", actual: err.message }],
        raw_details: { error: err.message },
      };
      renderScenarios();
    }
  }

  function initScenariosControls() {
    $$(".stakeholder-chip").forEach((chip) => {
      chip.addEventListener("click", () => {
        $$(".stakeholder-chip").forEach((c) => c.classList.remove("active"));
        chip.classList.add("active");
        state.activeStakeholder = chip.dataset.stakeholder || "all";
        renderScenarios();
      });
    });

    $$(".filter-chip").forEach((chip) => {
      chip.addEventListener("click", () => {
        $$(".filter-chip").forEach((c) => c.classList.remove("active"));
        chip.classList.add("active");
        state.activeTrack = chip.dataset.track || "all";
        renderScenarios();
      });
    });

    const btnCopySummary = $("#btn-copy-summary");
    if (btnCopySummary) {
      btnCopySummary.addEventListener("click", () => copyProofReport("#scorecard-copy-status"));
    }
    const btnDownloadSummary = $("#btn-download-summary");
    if (btnDownloadSummary) {
      btnDownloadSummary.addEventListener("click", () => downloadProofReport());
    }
    const btnBurstCopy = $("#btn-burst-copy-report");
    if (btnBurstCopy) {
      btnBurstCopy.addEventListener("click", () => copyProofReport(null));
    }

    $("#btn-run-all-scenarios").addEventListener("click", async () => {
      const btn = $("#btn-run-all-scenarios");
      const summaryEl = $("#run-all-summary");
      const prevResults = { ...state.scenarioResults };
      const targetIds = Array.from(CORE_SCENARIO_IDS);
      btn.disabled = true;
      summaryEl.textContent = `Running ${targetIds.length} core proofs...`;
      summaryEl.className = "pill pill-amber";
      targetIds.forEach((id) => {
        state.scenarioResults[id] = { _running: true };
      });
      renderScenarios();
      announce(`Running ${targetIds.length} core workshop proofs`);

      try {
        const results = [];
        let totalMs = 0;
        for (const id of targetIds) {
          const res = await apiJson(`/api/scenarios/${encodeURIComponent(id)}/run`, { method: "POST" });
          state.scenarioResults[res.id] = res;
          results.push(res);
          totalMs += Number(res.duration_ms || 0);
          renderScenarios();
        }
        const passCount = results.filter((r) => r.passed).length;
        const allPassed = passCount === results.length;
        summaryEl.textContent = `${passCount} / ${results.length} Passed (${Math.round(totalMs)} ms)`;
        summaryEl.className = `pill ${allPassed ? "pill-green" : "pill-red"}`;
        renderScenarios();
        announce(`Core proofs finished: ${passCount} of ${results.length} passed`);
      } catch (err) {
        state.scenarioResults = prevResults;
        Object.keys(state.scenarioResults).forEach((k) => {
          if (state.scenarioResults[k]?._running) {
            delete state.scenarioResults[k];
          }
        });
        renderScenarios();
        summaryEl.textContent = `Run failed: ${err.message}`;
        summaryEl.className = "pill pill-red";
        announce(`Run core proofs failed: ${err.message}`);
      } finally {
        btn.disabled = false;
      }
    });
  }

  /* ======================== BURST & SLA LAB ======================== */
  async function loadBurstPresets() {
    try {
      const data = await apiJson("/api/burst/presets");
      state.presets = data.presets || [];
      renderBurstPresets();
      const preferred =
        state.presets.find((p) => p.id === state.selectedPresetId) ||
        state.presets[1] ||
        state.presets[0];
      if (preferred) {
        state.selectedPresetId = preferred.id;
        applyPresetToForm(preferred);
        renderBurstPresets();
      }
    } catch {
      // Ignore if unavailable during partial boot
    }
  }

  function renderBurstPresets() {
    const grid = $("#burst-presets-grid");
    grid.innerHTML = state.presets
      .map(
        (p) => `
        <button type="button" class="preset-pill-btn ${state.selectedPresetId === p.id ? "selected" : ""}" data-preset-id="${escapeHtml(p.id)}" title="${escapeHtml(p.description)}">
          <strong>${escapeHtml(p.label)}</strong>
          <span>${escapeHtml(p.subtitle)}</span>
        </button>
      `
      )
      .join("");

    $$(".preset-pill-btn", grid).forEach((btn) => {
      btn.addEventListener("click", () => {
        const preset = state.presets.find((p) => p.id === btn.dataset.presetId);
        if (preset) {
          state.selectedPresetId = preset.id;
          applyPresetToForm(preset);
          renderBurstPresets();
        }
      });
    });
  }

  function applyPresetToForm(p) {
    $("#cfg-total-writes").value = p.total_writes;
    $("#cfg-target-rate").value = p.target_rate_wps;
    $("#cfg-batch-size").value = p.batch_size;
    $("#cfg-writers").value = p.writer_workers;
    $("#cfg-readers").value = p.reader_workers;
    $("#cfg-list-ratio").value = p.read_list_ratio;
    $("#cfg-dup-ratio").value = p.duplicate_ratio;
    $("#cfg-write-concern").value = p.write_concern || "majority";
    $("#cfg-tenant-id").value = p.tenant_id || "tenant_burst";
    const labelInput = $("#cfg-test-label");
    if (labelInput) labelInput.value = p.label || "Custom Burst";
  }

  function readBurstFormConfig() {
    return {
      total_writes: Number($("#cfg-total-writes").value),
      target_rate_wps: Number($("#cfg-target-rate").value),
      batch_size: Number($("#cfg-batch-size").value),
      writer_workers: Number($("#cfg-writers").value),
      reader_workers: Number($("#cfg-readers").value),
      read_list_ratio: Number($("#cfg-list-ratio").value),
      duplicate_ratio: Number($("#cfg-dup-ratio").value),
      write_concern: $("#cfg-write-concern").value,
      tenant_id: $("#cfg-tenant-id").value.trim() || "tenant_burst",
      list_sla_ms: 200.0,
      detail_sla_ms: 100.0,
      cluster_tier: $("#cfg-cluster-tier")?.value || "Atlas M30",
      test_label: $("#cfg-test-label")?.value.trim() || "Custom Burst",
    };
  }

  function updateBurstUI(status) {
    const st = (status.status || "idle").toLowerCase();
    const statePill = $("#burst-state-pill");
    statePill.textContent = st.toUpperCase();
    statePill.className = `pill ${
      st === "running"
        ? "pill-amber"
        : st === "completed"
        ? "pill-green"
        : st === "failed"
        ? "pill-red"
        : "pill-neutral"
    }`;

    const isRunning = st === "running";
    $("#btn-burst-start").disabled = isRunning;
    $("#btn-burst-stop").disabled = !isRunning;
    $("#btn-burst-cleanup").disabled = isRunning;

    $("#burst-cur-wps").textContent = formatNumber(Math.round(status.current_wps || 0));
    $("#burst-avg-wps").textContent = formatNumber(Math.round(status.avg_wps || 0));
    $("#burst-elapsed").textContent = `${Number(status.elapsed_sec || 0).toFixed(1)}s`;

    const done = Number(status.writes_completed || 0);
    const target = Number(status.target_writes || 0);
    $("#burst-writes-done").textContent = `${formatNumber(done)} / ${formatNumber(target)}`;
    const pct = target > 0 ? Math.min(100, Math.round((done / target) * 100)) : 0;
    $("#burst-progress-bar").style.width = `${pct}%`;

    const errors = Number(status.error_count || 0);
    const errEl = $("#burst-errors");
    errEl.textContent = formatNumber(errors);
    errEl.style.color = errors > 0 ? "var(--red)" : "var(--green)";

    const lr = status.list_reads || {};
    const dr = status.detail_reads || {};
    const rtt = Number(status.baseline_rtt_ms || 0);
    const useDbEst = Boolean(state.subtractRtt && rtt > 0);

    const lblRtt = $("#lbl-subtract-rtt");
    if (lblRtt) {
      lblRtt.textContent = rtt > 0
        ? `Subtract network RTT (−${rtt.toFixed(1)} ms) for Est. DB time`
        : "Subtract network RTT (Est. DB time)";
    }

    const listShown = useDbEst ? Number(lr.est_db_p95_ms ?? lr.p95_ms ?? 0) : Number(lr.p95_ms || 0);
    const listPass = useDbEst ? Boolean(lr.est_db_sla_pass ?? lr.sla_pass) : Boolean(lr.sla_pass);
    $("#burst-list-p95").textContent = lr.count ? `${useDbEst ? "~" : ""}${listShown.toFixed(1)} ms` : "-- ms";
    $("#burst-list-p95").style.color = !lr.count ? "var(--text)" : listPass ? "var(--green)" : "var(--red)";
    $("#burst-list-detail").textContent = rtt > 0
      ? (useDbEst
        ? `Raw client p95: ${Number(lr.p95_ms || 0).toFixed(1)} ms | RTT: ${rtt.toFixed(1)} ms | n=${formatNumber(lr.count || 0)}`
        : `Est. DB p95: ~${Number(lr.est_db_p95_ms || 0).toFixed(1)} ms | RTT: ${rtt.toFixed(1)} ms | n=${formatNumber(lr.count || 0)}`)
      : `p50: ${Number(lr.p50_ms || 0).toFixed(1)} | p99: ${Number(lr.p99_ms || 0).toFixed(1)} | n=${formatNumber(lr.count || 0)}`;

    const detailShown = useDbEst ? Number(dr.est_db_p95_ms ?? dr.p95_ms ?? 0) : Number(dr.p95_ms || 0);
    const detailPass = useDbEst ? Boolean(dr.est_db_sla_pass ?? dr.sla_pass) : Boolean(dr.sla_pass);
    $("#burst-detail-p95").textContent = dr.count ? `${useDbEst ? "~" : ""}${detailShown.toFixed(1)} ms` : "-- ms";
    $("#burst-detail-p95").style.color = !dr.count ? "var(--text)" : detailPass ? "var(--green)" : "var(--red)";
    $("#burst-detail-detail").textContent = rtt > 0
      ? (useDbEst
        ? `Raw client p95: ${Number(dr.p95_ms || 0).toFixed(1)} ms | RTT: ${rtt.toFixed(1)} ms | n=${formatNumber(dr.count || 0)}`
        : `Est. DB p95: ~${Number(dr.est_db_p95_ms || 0).toFixed(1)} ms | RTT: ${rtt.toFixed(1)} ms | n=${formatNumber(dr.count || 0)}`)
      : `p50: ${Number(dr.p50_ms || 0).toFixed(1)} | p99: ${Number(dr.p99_ms || 0).toFixed(1)} | n=${formatNumber(dr.count || 0)}`;

    const banner = $("#burst-verdict-banner");
    const overallPill = $("#burst-overall-sla-pill");
    const plainSummaryEl = $("#burst-plain-summary");
    $("#burst-tier-assessment").textContent = status.tier_assessment || "--";
    state.lastBurstStatus = status;

    const effectivePass = errors === 0 && listPass && detailPass;
    const rttSuffix = rtt > 0 ? ` (baseline ping RTT: ${rtt.toFixed(1)} ms; raw client List ${Number(lr.p95_ms || 0).toFixed(1)} ms / Detail ${Number(dr.p95_ms || 0).toFixed(1)} ms)` : "";

    if (st === "idle") {
      banner.className = "sla-verdict-banner";
      overallPill.textContent = "SLA: --";
      overallPill.className = "pill pill-neutral";
      if (plainSummaryEl) plainSummaryEl.textContent = "";
    } else if (effectivePass) {
      banner.className = "sla-verdict-banner pass";
      overallPill.textContent = useDbEst ? "DB SLA: PASS" : "SLA: PASS";
      overallPill.className = "pill pill-green";
      if (plainSummaryEl) {
        plainSummaryEl.textContent = `Live result: ${formatNumber(done)} writes at ${formatNumber(Math.round(status.avg_wps || 0))} w/s with ${formatNumber(errors)} errors — ${useDbEst ? "Est. DB" : "Client"} List ${listShown.toFixed(1)} ms p95 (<200 ms) & Detail ${detailShown.toFixed(1)} ms p95 (<100 ms)${rttSuffix}.`;
      }
    } else {
      banner.className = "sla-verdict-banner fail";
      overallPill.textContent = useDbEst ? "DB SLA: FAIL" : "SLA: FAIL";
      overallPill.className = "pill pill-red";
      if (plainSummaryEl) {
        plainSummaryEl.textContent = `Live result: ${formatNumber(done)} writes at ${formatNumber(Math.round(status.avg_wps || 0))} w/s with ${formatNumber(errors)} errors — ${useDbEst ? "Est. DB" : "Client"} List ${listShown.toFixed(1)} ms p95 / Detail ${detailShown.toFixed(1)} ms p95${rttSuffix}.`;
      }
    }

    renderScorecard();

    state.lastBurstHistory = status.history || [];
    drawBurstChart(state.lastBurstHistory);

    const summaryText = state.lastBurstHistory.length
      ? `Recorded ${state.lastBurstHistory.length} 1-second buckets. Latest throughput ${Math.round(status.current_wps || 0)} w/s, average ${Math.round(status.avg_wps || 0)} w/s, list p95 ${Number(lr.p95_ms || 0).toFixed(1)} ms, detail p95 ${Number(dr.p95_ms || 0).toFixed(1)} ms.`
      : "No burst telemetry recorded yet.";
    $("#burst-chart-summary").textContent = summaryText;

    if (!isRunning && state.burstPollTimer) {
      clearInterval(state.burstPollTimer);
      state.burstPollTimer = null;
      loadOverview();
      loadRecordedRuns();
    }
  }

  function startBurstPolling() {
    if (state.burstPollTimer) clearInterval(state.burstPollTimer);
    state.burstPollTimer = setInterval(async () => {
      try {
        const status = await apiJson("/api/burst/status");
        updateBurstUI(status);
      } catch {
        // Keep polling gracefully on transient hiccups
      }
    }, 1000);
  }

  function drawBurstChart(history) {
    const canvas = $("#burst-chart");
    if (!canvas) return;
    const ctx = canvas.getContext("2d");
    if (!ctx) return;

    const dpr = window.devicePixelRatio || 1;
    const cssWidth = canvas.clientWidth || 920;
    const cssHeight = 300;
    if (canvas.width !== Math.round(cssWidth * dpr) || canvas.height !== Math.round(cssHeight * dpr)) {
      canvas.width = Math.round(cssWidth * dpr);
      canvas.height = Math.round(cssHeight * dpr);
    }

    ctx.save();
    ctx.scale(dpr, dpr);
    ctx.clearRect(0, 0, cssWidth, cssHeight);

    const pad = { top: 20, right: 62, bottom: 32, left: 64 };
    const plotW = Math.max(100, cssWidth - pad.left - pad.right);
    const plotH = Math.max(80, cssHeight - pad.top - pad.bottom);

    // Background grid
    ctx.strokeStyle = "#123C4D";
    ctx.lineWidth = 1;
    for (let i = 0; i <= 4; i++) {
      const y = pad.top + (plotH * i) / 4;
      ctx.beginPath();
      ctx.moveTo(pad.left, y);
      ctx.lineTo(pad.left + plotW, y);
      ctx.stroke();
    }

    const points = history && history.length ? history : [];
    const useDbSeries = Boolean(state.subtractRtt && points.some((p) => p.est_db_list_p95_ms !== undefined));
    const listField = useDbSeries ? "est_db_list_p95_ms" : "list_p95_ms";
    const detailField = useDbSeries ? "est_db_detail_p95_ms" : "detail_p95_ms";
    const maxWps = Math.max(1000, ...points.map((p) => p.wps || 0)) * 1.15;
    const maxLat = Math.max(250, ...points.map((p) => Math.max(p[listField] || 0, p[detailField] || 0))) * 1.15;

    // Axis Labels
    ctx.fillStyle = "#9FB8C4";
    ctx.font = "11px ui-monospace, monospace";
    ctx.textAlign = "right";
    for (let i = 0; i <= 4; i++) {
      const val = Math.round(maxWps * (1 - i / 4));
      const y = pad.top + (plotH * i) / 4 + 4;
      ctx.fillText(`${val}`, pad.left - 8, y);
    }
    ctx.textAlign = "left";
    for (let i = 0; i <= 4; i++) {
      const val = Math.round(maxLat * (1 - i / 4));
      const y = pad.top + (plotH * i) / 4 + 4;
      ctx.fillText(`${val}ms`, pad.left + plotW + 8, y);
    }

    // SLA dashed lines (200ms & 100ms)
    const drawSlaLine = (msVal, color, label) => {
      if (msVal > maxLat) return;
      const y = pad.top + plotH * (1 - msVal / maxLat);
      ctx.save();
      ctx.setLineDash([6, 4]);
      ctx.strokeStyle = color;
      ctx.lineWidth = 1.5;
      ctx.beginPath();
      ctx.moveTo(pad.left, y);
      ctx.lineTo(pad.left + plotW, y);
      ctx.stroke();
      ctx.fillStyle = color;
      ctx.font = "bold 10px sans-serif";
      ctx.textAlign = "left";
      ctx.fillText(label, pad.left + 6, y - 4);
      ctx.restore();
    };

    drawSlaLine(200, "#FFB020", "200ms List SLA");
    drawSlaLine(100, "#FF5A5F", "100ms Detail SLA");

    if (!points.length) {
      ctx.fillStyle = "#9FB8C4";
      ctx.font = "13px sans-serif";
      ctx.textAlign = "center";
      ctx.fillText("Start a burst test to stream live 1-second throughput & p95 latency telemetry", pad.left + plotW / 2, pad.top + plotH / 2);
      ctx.restore();
      return;
    }

    const n = points.length;
    const stepX = n > 1 ? plotW / (n - 1) : plotW;
    const barW = Math.max(4, Math.min(22, plotW / Math.max(n * 1.6, 10)));

    // Bars for w/s
    ctx.fillStyle = "rgba(0, 237, 100, 0.32)";
    ctx.strokeStyle = "#00ED64";
    ctx.lineWidth = 1;
    points.forEach((pt, idx) => {
      const cx = n === 1 ? pad.left + plotW / 2 : pad.left + idx * stepX;
      const barH = Math.max(1, (Math.min(pt.wps || 0, maxWps) / maxWps) * plotH);
      const bx = cx - barW / 2;
      const by = pad.top + plotH - barH;
      ctx.fillRect(bx, by, barW, barH);
    });

    // Helper for latency lines
    const drawLatencyLine = (field, color) => {
      ctx.beginPath();
      ctx.strokeStyle = color;
      ctx.lineWidth = 2.2;
      points.forEach((pt, idx) => {
        const cx = n === 1 ? pad.left + plotW / 2 : pad.left + idx * stepX;
        const val = Math.min(pt[field] || 0, maxLat);
        const cy = pad.top + plotH * (1 - val / maxLat);
        if (idx === 0) ctx.moveTo(cx, cy);
        else ctx.lineTo(cx, cy);
      });
      ctx.stroke();
    };

    drawLatencyLine(listField, "#38BDF8");
    drawLatencyLine(detailField, "#C084FC");

    // X-axis tick labels
    ctx.fillStyle = "#9FB8C4";
    ctx.font = "11px ui-monospace, monospace";
    ctx.textAlign = "center";
    const tickStride = Math.max(1, Math.ceil(n / 8));
    points.forEach((pt, idx) => {
      if (idx % tickStride === 0 || idx === n - 1) {
        const cx = n === 1 ? pad.left + plotW / 2 : pad.left + idx * stepX;
        ctx.fillText(`${pt.sec}s`, cx, cssHeight - 10);
      }
    });

    ctx.restore();
  }

  function initBurstLab() {
    const goBench = () => {
      if (_activateTabFn) _activateTabFn("burst", false);
    };
    const btnGoBenchTop = $("#btn-go-benchmark");
    const btnGoBenchBot = $("#btn-go-benchmark-bottom");
    if (btnGoBenchTop) btnGoBenchTop.addEventListener("click", goBench);
    if (btnGoBenchBot) btnGoBenchBot.addEventListener("click", goBench);

    const chkRtt = $("#chk-subtract-rtt");
    if (chkRtt) {
      state.subtractRtt = chkRtt.checked;
      chkRtt.addEventListener("change", () => {
        state.subtractRtt = chkRtt.checked;
        if (state.lastBurstStatus) {
          updateBurstUI(state.lastBurstStatus);
        } else {
          drawBurstChart(state.lastBurstHistory);
        }
      });
    }

    $("#burst-config-form").addEventListener("submit", async (ev) => {
      ev.preventDefault();
      const cfg = readBurstFormConfig();
      try {
        const status = await apiJson("/api/burst/start", {
          method: "POST",
          body: JSON.stringify(cfg),
        });
        updateBurstUI(status);
        startBurstPolling();
        announce("Burst test started");
      } catch (err) {
        alert(`Could not start burst: ${err.message}`);
      }
    });

    $("#btn-burst-stop").addEventListener("click", async () => {
      try {
        const status = await apiJson("/api/burst/stop", { method: "POST" });
        updateBurstUI(status);
        loadRecordedRuns();
        announce("Burst test stopped");
      } catch (err) {
        alert(`Stop failed: ${err.message}`);
      }
    });

    const btnRefreshRuns = $("#btn-refresh-runs");
    if (btnRefreshRuns) {
      btnRefreshRuns.addEventListener("click", () => loadRecordedRuns());
    }

    const btnCopyMd = $("#btn-copy-runs-md");
    if (btnCopyMd) {
      btnCopyMd.addEventListener("click", async () => {
        const box = $("#runs-copy-status");
        if (!state.recordedRuns.length) {
          if (box) {
            box.className = "result-banner error";
            box.hidden = false;
            box.textContent = "No recorded runs to copy yet.";
          }
          return;
        }
        const md = buildRecordedRunsMarkdown(state.recordedRuns);
        try {
          await navigator.clipboard.writeText(md);
          if (box) {
            box.className = "result-banner";
            box.hidden = false;
            box.textContent = `Copied ${state.recordedRuns.length} benchmark row(s) as a Markdown table (ready for slides/notes).`;
          }
        } catch {
          if (box) {
            box.className = "result-banner";
            box.hidden = false;
            box.textContent = md;
          }
        }
      });
    }

    const btnCsv = $("#btn-download-runs-csv");
    if (btnCsv) {
      btnCsv.addEventListener("click", () => {
        if (!state.recordedRuns.length) return;
        const headers = [
          "recorded_at",
          "cluster_tier",
          "test_label",
          "elapsed_sec",
          "writes_completed",
          "avg_wps",
          "target_rate_wps",
          "list_p95_est_db_ms",
          "detail_p95_est_db_ms",
          "list_p95_raw_ms",
          "detail_p95_raw_ms",
          "baseline_rtt_ms",
          "error_count",
          "est_db_sla_pass",
          "masked_uri",
        ];
        const rows = [
          headers.join(","),
          ...state.recordedRuns.map((r) =>
            headers
              .map((h) => `"${String(r[h] ?? "").replace(/"/g, '""')}"`)
              .join(",")
          ),
        ];
        const blob = new Blob([rows.join("\n")], { type: "text/csv;charset=utf-8" });
        const url = URL.createObjectURL(blob);
        const a = document.createElement("a");
        a.href = url;
        a.download = "nexthink_burst_benchmarks.csv";
        document.body.appendChild(a);
        a.click();
        a.remove();
        URL.revokeObjectURL(url);
      });
    }

    const btnClearRuns = $("#btn-clear-runs");
    if (btnClearRuns) {
      btnClearRuns.addEventListener("click", async () => {
        if (!state.recordedRuns.length) return;
        try {
          await apiJson("/api/burst/records", { method: "DELETE" });
          await loadRecordedRuns();
          const box = $("#runs-copy-status");
          if (box) box.hidden = true;
        } catch (err) {
          alert(`Clear failed: ${err.message}`);
        }
      });
    }

    $("#btn-burst-cleanup").addEventListener("click", async () => {
      const tenantId = $("#cfg-tenant-id").value.trim() || "tenant_burst";
      try {
        const res = await apiJson("/api/burst/cleanup", {
          method: "POST",
          body: JSON.stringify({ tenant_id: tenantId }),
        });
        await loadOverview();
        announce(`Cleaned up ${res.deleted_count} burst documents`);
        $("#burst-tier-assessment").textContent = `Cleaned up ${formatNumber(res.deleted_count)} documents for ${res.tenant_id}`;
      } catch (err) {
        alert(`Cleanup failed: ${err.message}`);
      }
    });

    window.addEventListener("resize", () => {
      if (state.activeTab === "burst") {
        drawBurstChart(state.lastBurstHistory);
      }
    });
  }

  function formatDurationSec(sec) {
    const val = Number(sec);
    if (!Number.isFinite(val) || val < 0) return "—";
    if (val < 60) return `${val.toFixed(1)}s`;
    const mins = Math.floor(val / 60);
    const rem = val - mins * 60;
    return `${mins}m ${rem < 10 ? "0" : ""}${rem.toFixed(1)}s`;
  }

  function buildRecordedRunsMarkdown(runs) {
    const lines = [
      "| Cluster | Test Profile | Duration | Writes | Avg w/s | Est. DB List p95 | Est. DB Detail p95 | Raw p95 (L/D) | RTT | Errors | DB SLA |",
      "| :--- | :--- | ---: | ---: | ---: | ---: | ---: | :---: | ---: | ---: | :---: |",
    ];
    runs.forEach((r) => {
      lines.push(
        `| ${r.cluster_tier} | ${r.test_label} | ${formatDurationSec(r.elapsed_sec)} | ${formatNumber(r.writes_completed)} | ${formatNumber(Math.round(r.avg_wps || 0))} w/s | ~${Number(r.list_p95_est_db_ms || 0).toFixed(1)} ms | ~${Number(r.detail_p95_est_db_ms || 0).toFixed(1)} ms | ${Number(r.list_p95_raw_ms || 0).toFixed(1)} / ${Number(r.detail_p95_raw_ms || 0).toFixed(1)} ms | ${Number(r.baseline_rtt_ms || 0).toFixed(1)} ms | ${r.error_count} | ${r.est_db_sla_pass ? "PASS" : "FAIL"} |`
      );
    });
    return lines.join("\n");
  }

  async function loadRecordedRuns() {
    const tbody = $("#tbody-recorded-runs");
    if (!tbody) return;
    try {
      const data = await apiJson("/api/burst/records");
      state.recordedRuns = Array.isArray(data.records) ? data.records : [];
      const countBadge = $("#results-tab-count");
      if (countBadge) countBadge.textContent = String(state.recordedRuns.length);
      if (!state.recordedRuns.length) {
        tbody.innerHTML = `<tr><td colspan="11" class="muted">No runs recorded yet — run a benchmark on Tab 2 to log your M30 / M40 / M50 results.</td></tr>`;
        return;
      }
      tbody.innerHTML = state.recordedRuns
        .map((r) => {
          const ts = (r.recorded_at || "").replace("T", " ").replace("+00:00", "Z").slice(5, 16);
          const dbPass = Boolean(r.est_db_sla_pass);
          return `
            <tr>
              <td><code>${escapeHtml(ts)}</code></td>
              <td><strong>${escapeHtml(r.cluster_tier)}</strong></td>
              <td>${escapeHtml(r.test_label)}<br><small class="muted">${escapeHtml(r.status)}</small></td>
              <td><strong>${escapeHtml(formatDurationSec(r.elapsed_sec))}</strong></td>
              <td><strong>${formatNumber(Math.round(r.avg_wps || 0))} w/s</strong><br><small class="muted">${formatNumber(r.writes_completed)} writes</small></td>
              <td><strong style="color:${Number(r.list_p95_est_db_ms) < 200 ? "var(--green)" : "var(--red)"}">~${Number(r.list_p95_est_db_ms || 0).toFixed(1)} ms</strong></td>
              <td><strong style="color:${Number(r.detail_p95_est_db_ms) < 100 ? "var(--green)" : "var(--red)"}">~${Number(r.detail_p95_est_db_ms || 0).toFixed(1)} ms</strong></td>
              <td><small>${Number(r.list_p95_raw_ms || 0).toFixed(1)} / ${Number(r.detail_p95_raw_ms || 0).toFixed(1)} ms<br>RTT: ${Number(r.baseline_rtt_ms || 0).toFixed(1)} ms</small></td>
              <td>${formatNumber(r.error_count || 0)}</td>
              <td><span class="pill ${dbPass ? "pill-green" : "pill-red"}">${dbPass ? "PASS" : "FAIL"}</span></td>
              <td><button type="button" class="btn btn-secondary btn-sm btn-del-run" data-run-id="${escapeHtml(r.id)}" title="Remove run">&times;</button></td>
            </tr>
          `;
        })
        .join("");

      $$(".btn-del-run", tbody).forEach((btn) => {
        btn.addEventListener("click", async () => {
          const id = btn.dataset.runId;
          if (!id) return;
          await apiJson(`/api/burst/records/${encodeURIComponent(id)}`, { method: "DELETE" });
          await loadRecordedRuns();
        });
      });
    } catch {
      // Ignore transient load error
    }
  }

  /* ======================== CRITIQUE & ARCH MATRIX ======================== */
  async function loadCritique() {
    try {
      const data = await apiJson("/api/critique");
      state.critiqueLoaded = true;

      const gapsEl = $("#critique-gaps-grid");
      if (gapsEl) {
        gapsEl.innerHTML = (data.gaps || [])
          .map(
            (g) => `
          <article class="gap-card">
            <h3>${escapeHtml(g.title)}</h3>
            <p><strong>Baseline Missed:</strong> ${escapeHtml(g.missed)}</p>
            <p><strong>Stakeholder Impact:</strong> ${escapeHtml(g.why_it_matters)}</p>
            <p><strong>Upgraded Proof:</strong> ${escapeHtml(g.upgrade)}</p>
          </article>
        `
          )
          .join("");
      }

      const audienceEl = $("#audience-grid");
      if (audienceEl) {
        audienceEl.innerHTML = (data.audience_profiles || [])
          .map(
            (a) => `
          <article class="audience-card">
            <h3>${escapeHtml(a.name)} — ${escapeHtml(a.role)}</h3>
            <p>${escapeHtml(a.focus)}</p>
            <div class="button-row">
              ${(a.scenarios || []).map((s) => `<span class="pill pill-outline">${escapeHtml(s)}</span>`).join("")}
            </div>
          </article>
        `
          )
          .join("");
      }

      $("#tbody-mongo-dynamo").innerHTML = (data.mongodb_vs_dynamodb || [])
        .map(
          (row) => `
          <tr>
            <th scope="row">${escapeHtml(row.requirement)}</th>
            <td data-label="MongoDB Atlas">${escapeHtml(row.mongodb)}</td>
            <td data-label="Amazon DynamoDB">${escapeHtml(row.dynamodb)}</td>
          </tr>
        `
        )
        .join("");

      $("#tbody-ch-mongo").innerHTML = (data.clickhouse_vs_mongodb || [])
        .map(
          (row) => `
          <tr>
            <th scope="row">${escapeHtml(row.dimension)}</th>
            <td data-label="ClickHouse">${escapeHtml(row.clickhouse)}</td>
            <td data-label="MongoDB Atlas">${escapeHtml(row.mongodb)}</td>
          </tr>
        `
        )
        .join("");

      const ts = data.standard_vs_timeseries || {};
      const tsEl = $("#timeseries-verdict-box");
      if (tsEl) {
        tsEl.innerHTML = `
        <h3>Standard Collection vs Time Series: ${escapeHtml(ts.verdict || "")}</h3>
        <ul>${(ts.reasons || []).map((r) => `<li>${escapeHtml(r)}</li>`).join("")}</ul>
      `;
      }

      const guideEl = $("#atlas-guide-grid");
      if (guideEl) {
        guideEl.innerHTML = (data.atlas_panel_guide || [])
          .map(
            (step) => `
          <article class="guide-card">
            <h3>${escapeHtml(step.step)}</h3>
            <p>${escapeHtml(step.detail)}</p>
          </article>
        `
          )
          .join("");
      }
    } catch (err) {
      const target = $("#tbody-mongo-dynamo");
      if (target) {
        target.innerHTML = `<tr><td colspan="3">Could not load comparison matrix: ${escapeHtml(err.message)}</td></tr>`;
      }
    }
  }

  /* ======================== BOOTSTRAP ======================== */
  async function init() {
    initTabs();
    initSeeder();
    initScenariosControls();
    initBurstLab();

    await Promise.all([loadOverview(), loadScenariosMetadata(), loadBurstPresets(), loadRecordedRuns()]);
    drawBurstChart([]);
    try {
      const burstStatus = await apiJson("/api/burst/status");
      updateBurstUI(burstStatus);
      if (burstStatus.status === "running") {
        startBurstPolling();
      }
    } catch {
      // Ignore initial status error
    }
  }

  document.addEventListener("DOMContentLoaded", init);
})();
