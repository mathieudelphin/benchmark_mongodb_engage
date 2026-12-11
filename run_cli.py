"""Rich CLI runner for Nexthink Engage / Spark MongoDB Atlas Workshop Demo."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from rich import box
from rich.console import Console
from rich.panel import Panel
from rich.table import Table

# Ensure `demo/` is importable regardless of whether invoked from repo root or `demo/`
_DEMO_DIR = Path(__file__).resolve().parent
if str(_DEMO_DIR) not in sys.path:
    sys.path.insert(0, str(_DEMO_DIR))

from app.config import get_settings  # noqa: E402
from app.db import detect_topology, get_client, get_db  # noqa: E402
from app.scenarios import (  # noqa: E402
    SCENARIO_METADATA,
    normalize_scenario_id,
    run_all_scenarios,
    run_scenario,
)

console = Console()

_PRESET_ALIASES: dict[str, str] = {
    "local_safe": "local_safe",
    "safe": "local_safe",
    "local_scaled": "local_scaled_100k",
    "local_scaled_100k": "local_scaled_100k",
    "100k": "local_scaled_100k",
    "m40": "atlas_m40_relaxed",
    "m40_relaxed": "atlas_m40_relaxed",
    "atlas_m40_relaxed": "atlas_m40_relaxed",
    "m50": "atlas_m50_m60_5k",
    "m60": "atlas_m50_m60_5k",
    "m50_flagship": "atlas_m50_m60_5k",
    "atlas_m50_m60_5k": "atlas_m50_m60_5k",
}

_DEFAULT_PRESETS: dict[str, dict[str, Any]] = {
    "local_safe": {
        "total_writes": 25_000,
        "target_rate_wps": 1_500,
        "batch_size": 500,
        "writer_workers": 6,
        "reader_workers": 6,
    },
    "local_scaled_100k": {
        "total_writes": 100_000,
        "target_rate_wps": 2_500,
        "batch_size": 500,
        "writer_workers": 10,
        "reader_workers": 8,
    },
    "atlas_m40_relaxed": {
        "total_writes": 150_000,
        "target_rate_wps": 2_000,
        "batch_size": 500,
        "writer_workers": 12,
        "reader_workers": 8,
    },
    "atlas_m50_m60_5k": {
        "total_writes": 300_000,
        "target_rate_wps": 5_000,
        "batch_size": 1_000,
        "writer_workers": 16,
        "reader_workers": 12,
    },
}


def _print_header() -> None:
    settings = get_settings()
    client = get_client()
    topology = detect_topology(client)
    console.print(
        Panel(
            f"[bold bright_green]Nexthink Engage / Spark — MongoDB Atlas Workshop Demo[/]\n"
            f"Target: [cyan]{settings.masked_uri}[/]  |  "
            f"DB: [cyan]{settings.demo_db}[/]  |  "
            f"Topology: [magenta]{topology}[/]",
            border_style="green",
            expand=False,
        )
    )


def _render_scenario_detail(result: dict[str, Any]) -> None:
    status_badge = "[bold green]PASS[/]" if result["passed"] else "[bold red]FAIL[/]"
    console.print(
        Panel(
            f"[bold]Scenario {result['number']}: {result['title']}[/]  ({status_badge} | {result['duration_ms']:.1f} ms)\n"
            f"[dim]Audience:[/] {', '.join(result['audience'])}  |  [dim]Category:[/] {result['category']}\n"
            f"[dim]Business Value:[/] {result['business_value']}\n"
            f"[dim]Technical Proof:[/] {result['technical_proof']}",
            border_style="green" if result["passed"] else "red",
        )
    )

    ab = result.get("ab_comparison", {})
    if ab:
        ab_table = Table(title="A/B Comparison", box=box.ROUNDED, show_lines=True)
        ab_table.add_column("Metric", style="bold cyan")
        ab_table.add_column(ab.get("left_label", "Before / Anti-Pattern"), style="yellow")
        ab_table.add_column(ab.get("right_label", "After / Recommended"), style="green")
        left_m = ab.get("left_metrics", {})
        right_m = ab.get("right_metrics", {})
        keys = list(dict.fromkeys(list(left_m.keys()) + list(right_m.keys())))
        for k in keys:
            ab_table.add_row(str(k), str(left_m.get(k, "—")), str(right_m.get(k, "—")))
        console.print(ab_table)

    assert_table = Table(title="Assertions", box=box.SIMPLE_HEAVY)
    assert_table.add_column("Status", width=8)
    assert_table.add_column("Assertion", style="bold")
    assert_table.add_column("Expected", style="dim")
    assert_table.add_column("Actual")
    for a in result.get("assertions", []):
        badge = "[green]PASS[/]" if a["passed"] else "[red]FAIL[/]"
        assert_table.add_row(badge, a["name"], a["expected"], a["actual"])
    console.print(assert_table)


def _render_all_scenarios(summary: dict[str, Any]) -> None:
    table = Table(
        title=f"All 8 Workshop Scenarios ({summary['total_duration_ms']:.1f} ms total)",
        box=box.ROUNDED,
        show_lines=True,
    )
    table.add_column("#", justify="right", style="bold cyan", width=3)
    table.add_column("Scenario", style="bold")
    table.add_column("Category", style="dim")
    table.add_column("Audience", style="cyan")
    table.add_column("Time (ms)", justify="right")
    table.add_column("Assertions", justify="center")
    table.add_column("Result", justify="center", width=8)

    for res in summary["results"]:
        passed_cnt = sum(1 for a in res["assertions"] if a["passed"])
        total_cnt = len(res["assertions"])
        badge = "[bold green]PASS[/]" if res["passed"] else "[bold red]FAIL[/]"
        table.add_row(
            str(res["number"]),
            res["title"],
            res["category"],
            ", ".join(res["audience"]),
            f"{res['duration_ms']:.1f}",
            f"{passed_cnt}/{total_cnt}",
            badge,
        )
    console.print(table)

    failed = [r for r in summary["results"] if not r["passed"]]
    for res in failed:
        _render_scenario_detail(res)

    verdict = "[bold green]ALL 8 SCENARIOS PASSED[/]" if summary["all_passed"] else "[bold red]ONE OR MORE SCENARIOS FAILED[/]"
    console.print(Panel(verdict, border_style="green" if summary["all_passed"] else "red", expand=False))


def _render_burst_result(res: dict[str, Any]) -> None:
    overall_pass = bool(res.get("overall_sla_pass")) and int(res.get("error_count", 1)) == 0
    badge = "[bold green]SLA PASS[/]" if overall_pass else "[bold red]SLA FAIL[/]"

    summary_table = Table(title=f"Mixed Burst Test Summary ({badge})", box=box.ROUNDED)
    summary_table.add_column("Metric", style="bold cyan")
    summary_table.add_column("Value", style="bold")
    summary_table.add_row("Status", str(res.get("status", "unknown")))
    summary_table.add_row("Elapsed", f"{res.get('elapsed_sec', 0)} s")
    summary_table.add_row(
        "Writes Completed",
        f"{int(res.get('writes_completed', 0)):,} / {int(res.get('target_writes', 0)):,}",
    )
    summary_table.add_row("Average Throughput", f"{res.get('avg_wps', 0):,} writes/sec")
    summary_table.add_row("Write Errors", str(res.get("error_count", 0)))
    if res.get("tier_assessment"):
        summary_table.add_row("Tier Assessment", str(res["tier_assessment"]))
    console.print(summary_table)

    sla_table = Table(title="Concurrent Read Latency vs SLAs", box=box.ROUNDED)
    sla_table.add_column("Workload", style="bold cyan")
    sla_table.add_column("Count", justify="right")
    sla_table.add_column("p50 (ms)", justify="right")
    sla_table.add_column("p95 (ms)", justify="right")
    sla_table.add_column("p99 (ms)", justify="right")
    sla_table.add_column("SLA Target", justify="right")
    sla_table.add_column("Verdict", justify="center")

    for label, key in (("Inbox List Reads", "list_reads"), ("Campaign Detail Reads", "detail_reads")):
        m = res.get(key, {})
        pass_flag = bool(m.get("sla_pass"))
        v_str = "[green]PASS[/]" if pass_flag else "[red]FAIL[/]"
        sla_table.add_row(
            label,
            f"{int(m.get('count', 0)):,}",
            f"{float(m.get('p50_ms', 0.0)):.2f}",
            f"{float(m.get('p95_ms', 0.0)):.2f}",
            f"{float(m.get('p99_ms', 0.0)):.2f}",
            f"< {float(m.get('sla_target_ms', 0.0)):.0f} ms",
            v_str,
        )
    console.print(sla_table)


def _extract_preset_kwargs(preset_name: str, burst_presets: Any) -> dict[str, Any]:
    canonical = _PRESET_ALIASES.get(preset_name.strip().lower(), preset_name.strip())
    if isinstance(burst_presets, dict) and canonical in burst_presets:
        entry = burst_presets[canonical]
        if hasattr(entry, "model_dump"):
            return entry.model_dump()
        if isinstance(entry, dict):
            if "config" in entry and isinstance(entry["config"], dict):
                return dict(entry["config"])
            if "config" in entry and hasattr(entry["config"], "model_dump"):
                return entry["config"].model_dump()
            return dict(entry)
    if canonical in _DEFAULT_PRESETS:
        return dict(_DEFAULT_PRESETS[canonical])
    valid = sorted(set(list(_DEFAULT_PRESETS.keys()) + list(_PRESET_ALIASES.keys())))
    raise ValueError(f"Unknown preset={preset_name!r}. Valid presets: {', '.join(valid)}")


def _run_burst_command(args: argparse.Namespace) -> int:
    from app.burst import BURST_PRESETS, BurstConfig, BurstEngine

    db = get_db()
    engine = BurstEngine(db)

    if args.cleanup and not any(
        [
            args.preset,
            args.total_writes is not None,
            args.rate is not None,
            args.batch_size is not None,
            args.writer_workers is not None,
            args.reader_workers is not None,
        ]
    ) and not args.burst:
        deleted = engine.cleanup("tenant_burst")
        payload = {"cleanup": True, "tenant_id": "tenant_burst", "deleted_count": deleted}
        if args.json:
            print(json.dumps(payload, indent=2))
        else:
            _print_header()
            console.print(f"[green]Cleaned up {deleted:,} documents for tenant_id='tenant_burst'.[/]")
        return 0

    cfg_kwargs: dict[str, Any] = {}
    if args.preset:
        cfg_kwargs.update(_extract_preset_kwargs(args.preset, BURST_PRESETS))
    if args.total_writes is not None:
        cfg_kwargs["total_writes"] = args.total_writes
    if args.rate is not None:
        cfg_kwargs["target_rate_wps"] = args.rate
    if args.batch_size is not None:
        cfg_kwargs["batch_size"] = args.batch_size
    if args.writer_workers is not None:
        cfg_kwargs["writer_workers"] = args.writer_workers
    if args.reader_workers is not None:
        cfg_kwargs["reader_workers"] = args.reader_workers
    if args.write_concern is not None:
        cfg_kwargs["write_concern"] = args.write_concern

    config = BurstConfig(**cfg_kwargs)

    if not args.json:
        _print_header()
        console.print(
            f"[cyan]Running mixed burst:[/] {config.total_writes:,} writes @ "
            f"{config.target_rate_wps:,} w/s | batch={config.batch_size} | "
            f"writers={config.writer_workers} | readers={config.reader_workers} | "
            f"w={config.write_concern}"
        )

    cleaned_deleted = 0
    try:
        res = engine.run_sync(config)
    finally:
        if args.cleanup:
            cleaned_deleted = engine.cleanup(config.tenant_id)

    if args.cleanup:
        res["cleaned_up_docs"] = cleaned_deleted

    if args.json:
        print(json.dumps(res, indent=2, default=str))
    else:
        _render_burst_result(res)
        if args.cleanup:
            console.print(f"[dim]Cleaned up {cleaned_deleted:,} docs from {config.tenant_id}.[/]")

    ok = bool(res.get("overall_sla_pass")) and int(res.get("error_count", 1)) == 0
    return 0 if ok else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Nexthink Engage / Spark MongoDB Atlas Workshop CLI Runner"
    )
    parser.add_argument("--all", action="store_true", help="Run all 8 workshop scenarios sequentially")
    parser.add_argument(
        "--scenario",
        type=str,
        default=None,
        help="Run a single scenario (1..8 or scenario_1..scenario_8)",
    )
    parser.add_argument("--burst", action="store_true", help="Run concurrent mixed read/write burst test")
    parser.add_argument(
        "--preset",
        type=str,
        default=None,
        help="Burst preset (local_safe, local_scaled_100k, atlas_m40_relaxed, atlas_m50_m60_5k)",
    )
    parser.add_argument("--total-writes", type=int, default=None, help="Total burst writes (1,000..500,000)")
    parser.add_argument("--rate", type=int, default=None, help="Target writes/sec (100..10,000)")
    parser.add_argument("--batch-size", type=int, default=None, help="BulkWrite batch size (50..2,000)")
    parser.add_argument("--writer-workers", type=int, default=None, help="Concurrent writer threads (1..64)")
    parser.add_argument("--reader-workers", type=int, default=None, help="Concurrent reader threads (1..64)")
    parser.add_argument(
        "--write-concern",
        choices=("majority", "1"),
        default=None,
        help="MongoDB write concern for burst writes",
    )
    parser.add_argument(
        "--cleanup",
        action="store_true",
        help="Delete burst tenant documents after burst (or standalone with --cleanup)",
    )
    parser.add_argument("--json", action="store_true", help="Emit JSON output to stdout")
    parser.add_argument("--list", action="store_true", help="List available scenarios and exit")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.list:
        if args.json:
            print(json.dumps(SCENARIO_METADATA, indent=2))
        else:
            table = Table(title="Available Workshop Scenarios", box=box.ROUNDED)
            table.add_column("#", justify="right", style="cyan")
            table.add_column("ID", style="dim")
            table.add_column("Title", style="bold")
            table.add_column("Category")
            table.add_column("Audience", style="cyan")
            for m in SCENARIO_METADATA:
                table.add_row(
                    str(m["number"]),
                    m["id"],
                    m["title"],
                    m["category"],
                    ", ".join(m["audience"]),
                )
            console.print(table)
        return 0

    if args.burst or args.cleanup:
        return _run_burst_command(args)

    if args.scenario is not None:
        canonical = normalize_scenario_id(args.scenario)
        db = get_db()
        res = run_scenario(canonical, db=db)
        if args.json:
            print(json.dumps(res, indent=2, default=str))
        else:
            _print_header()
            _render_scenario_detail(res)
        return 0 if res["passed"] else 1

    if args.all:
        db = get_db()
        summary = run_all_scenarios(db=db)
        if args.json:
            print(json.dumps(summary, indent=2, default=str))
        else:
            _print_header()
            _render_all_scenarios(summary)
        return 0 if summary["all_passed"] else 1

    parser.print_help()
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
