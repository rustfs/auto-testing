"""Machine-readable validation receipts, dashboard JSON, and Markdown reports for perf_gate."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any, Mapping, Sequence

from scripts.validation_catalog import catalog_modules

PERF_CASES: tuple[str, ...] = (
    "perf.scanner-impact-abba",
    "perf.scanner-speed-budget-compliance",
    "perf.scanner-soak-6h",
    "perf.scanner-soak-24h",
)

PLANNED_PERF_CASES: tuple[str, ...] = (
    "perf.chaos-degraded-foreground-abba",
)

ALL_PERF_CASES: tuple[str, ...] = PERF_CASES + PLANNED_PERF_CASES

# Maps each canonical perf case to (source_assertion, evaluation assertion_group key).
PERF_CASE_ASSERTIONS: dict[str, tuple[tuple[str, str], ...]] = {
    "perf.scanner-impact-abba": (
        (
            "Interleaved A-B-C-C-B-A warp matrix across PUT, GET, MIXED, and LIST workloads retains Mode B/A throughput >= 0.98 and Mode C/A throughput >= 0.92 (warn < 0.95) with zero non-fault HTTP errors.",
            "throughput_and_errors",
        ),
        (
            "Tail latency ratios remain within preregistered media SLA bounds (P99 B/A <= 1.05, P99 C/A <= 1.15 flash / 1.25 hdd, P99.9 C/A <= 1.25 flash / 1.40 hdd) computed from raw warp samples.",
            "tail_latency",
        ),
        (
            "Anti-vacuity and pacing proofs confirm all six ScannerWorkSource counters advance in Mode C, throttling wait/sleep events fire under foreground load, host CPU/RSS deltas remain within limits, and per-disk ScannerDiskIoBudgetStatus stays <= 1.15x configured budget.",
            "anti_vacuity_and_pacing",
        ),
    ),
    "perf.scanner-speed-budget-compliance": (
        (
            "Scanner throughput increases strictly monotonically across RUSTFS_SCANNER_SPEED profiles (slowest < slow < default < fast < fastest).",
            "monotonicity",
        ),
        (
            "Explicit per-disk IOPS and bytes/s budgets hold <= 1.15x compliance across ScannerDiskIoBudgetStatus and /proc/diskstats telemetry.",
            "disk_io_budget",
        ),
        (
            "Under concurrent foreground load, default and slow speed profiles exhibit positive throttling ratios while keeping foreground P99 latency within SLA bounds.",
            "foreground_yield",
        ),
    ),
    "perf.scanner-soak-6h": (
        (
            "Six-hour continuous mixed workload with periodic all-six scanner perturbations maintains RSS linear regression slope <= 2.0 MiB/h and bounded file descriptors across all nodes.",
            "resource_leaks",
        ),
        (
            "Scanner cycle durations, queue depths, and late-vs-early foreground P99/P99.9 latencies exhibit no unbounded drift with zero non-fault foreground errors.",
            "drift_and_errors",
        ),
        (
            "All six ScannerWorkSource duties advance continuously and all soak buckets finish with usage_value_state == certified and clean resource teardown.",
            "certification_and_anti_vacuity",
        ),
    ),
    "perf.scanner-soak-24h": (
        (
            "Twenty-four-hour release soak with periodic all-six scanner perturbations maintains RSS linear regression slope <= 2.0 MiB/h and bounded file descriptors across all nodes.",
            "resource_leaks",
        ),
        (
            "Scanner cycle durations, queue depths, and late-vs-early foreground P99/P99.9 latencies exhibit no unbounded drift with zero non-fault foreground errors.",
            "drift_and_errors",
        ),
        (
            "All six ScannerWorkSource duties advance continuously and all soak buckets finish with usage_value_state == certified and clean resource teardown.",
            "certification_and_anti_vacuity",
        ),
    ),
    "perf.chaos-degraded-foreground-abba": (
        (
            "Interleaved A-B-B-A chaos-degraded foreground matrix across PUT, GET, HEAD, and LIST retains throughput ratio >= 0.92 (warn < 0.95) with error rate == 0.0 and zero HTTP 503 responses.",
            "throughput_and_errors",
        ),
        (
            "Foreground P99 latency ratio remains <= 1.15 flash / 1.25 hdd (P99.9 <= 1.25 flash / 1.40 hdd) and foreground I/O stalls never exceed max_stall_secs under concurrent background chaos.",
            "tail_latency_and_stalls",
        ),
        (
            "Anti-vacuity telemetry proves concurrent active Scanner, >= 20-way Admin snapshot polling, and active EC Heal under degraded-pool fault all ran without vacuity or leaked faults.",
            "concurrent_chaos_anti_vacuity",
        ),
    ),
}


def load_perf_catalog_case(catalog_path: Path, case_id: str) -> dict[str, Any]:
    catalog = json.loads(catalog_path.read_text(encoding="utf-8"))
    for module in catalog_modules(catalog):
        for case in module["cases"]:
            if case["id"] == case_id:
                return case
    raise ValueError(f"perf case not found in catalog: {case_id}")


def build_dashboard_report(
    case_id: str,
    evaluation: Mapping[str, Any],
    *,
    provenance: Mapping[str, Any] | None = None,
    metadata: Mapping[str, Any] | None = None,
    execution_mode: str = "live",
    verdict_override: str | None = None,
    offline_evaluation_passed: bool | None = None,
) -> dict[str, Any]:
    """Build a rustfs/dashboard-compatible JSON performance gate report."""

    report: dict[str, Any] = {
        "schema_version": 1,
        "report_type": "scanner-performance-gate",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "case_id": case_id,
        "execution_mode": execution_mode,
        "verdict": (
            verdict_override
            if verdict_override is not None
            else ("PASS" if evaluation.get("passed") else "FAIL")
        ),
        "provenance": dict(provenance or {}),
        "metadata": dict(metadata or {}),
        "evaluation": dict(evaluation),
    }
    if offline_evaluation_passed is not None:
        report["offline_evaluation_passed"] = bool(offline_evaluation_passed)
    return report


def build_validation_receipt(
    case_id: str,
    evaluation: Mapping[str, Any],
    *,
    catalog_path: Path,
    profile: str,
    provenance: Mapping[str, Any],
    cleanup_status: str,
    cleanup_evidence_rel: str,
    evidence_files: Sequence[str],
    started_at: str,
    finished_at: str,
    execution_mode: str = "live",
) -> dict[str, Any]:
    """Construct a schema_version=1 case receipt compatible with scripts/validation_report.py."""

    case_meta = load_perf_catalog_case(catalog_path, case_id)
    expected_assertions = [text for text, _ in PERF_CASE_ASSERTIONS[case_id]]
    if list(case_meta["assertions"]) != expected_assertions:
        raise ValueError(f"catalog assertion mismatch for {case_id}")

    groups = evaluation.get("assertion_groups") or {}
    assertion_rows: list[dict[str, Any]] = []
    for idx, (source_text, group_key) in enumerate(PERF_CASE_ASSERTIONS[case_id], 1):
        group_state = groups.get(group_key) or {"passed": False, "failures": ["missing group evaluation"]}
        row: dict[str, Any] = {
            "assertion_id": f"PERF-A{idx:02d}",
            "source_assertion": source_text,
            "status": "PASS" if group_state.get("passed") else "FAIL",
            "evidence": list(evidence_files),
        }
        if group_state.get("failures"):
            row["failures"] = list(group_state["failures"])
        assertion_rows.append(row)

    eval_passed = bool(evaluation.get("passed"))
    is_planned = case_meta["source_status"] == "planned"
    passed = eval_passed and cleanup_status == "PASS" and not is_planned
    if is_planned:
        verdict = "BLOCKED" if (eval_passed and cleanup_status == "PASS") else "FAIL"
    else:
        verdict = "PASS" if passed else "FAIL"
    receipt: dict[str, Any] = {
        "schema_version": 1,
        "case_id": case_id,
        "source_status": case_meta["source_status"],
        "execution_mode": execution_mode,
        "profile": profile,
        "migration_status": "verified" if passed else "unverified",
        "verdict": verdict,
        "started_at": started_at,
        "finished_at": finished_at,
        "cleanup_status": cleanup_status,
        "cleanup_evidence": cleanup_evidence_rel,
        "provenance": dict(provenance),
        "assertions": assertion_rows,
        "evidence": list(evidence_files),
    }
    if execution_mode == "offline-evaluator":
        receipt["offline_evaluation_passed"] = eval_passed
    if verdict == "BLOCKED":
        receipt["reason"] = (
            f"{case_id} remains BLOCKED for live qualification: offline evaluator coverage "
            f"({'passed' if eval_passed else 'failed'}) does not substitute for a separately "
            "authorized, isolated-fleet qualification receipt through a supported degraded-pool "
            "fault controller"
        )
    elif not passed:
        reasons = list(evaluation.get("failures") or [])
        if cleanup_status != "PASS":
            reasons.append("cleanup failed or fleet lease was not released")
        receipt["reason"] = "; ".join(dict.fromkeys(reasons)) or "performance gate failed"
    return receipt


def render_markdown_summary(
    results: Sequence[Mapping[str, Any]],
    evaluations: Mapping[str, Mapping[str, Any]],
) -> str:
    """Render human-readable Markdown tables plus functional_chain_evidence.py summary table."""

    lines = [
        "# RustFS Scanner Performance Gate Report",
        "",
        "| Case | Status | Assertions | Cleanup | Reason |",
        "| --- | --- | --- | --- | --- |",
    ]
    for res in results:
        status = res["verdict"]
        if status not in {"PASS", "FAIL", "BLOCKED", "SKIP", "UNSUPPORTED", "RUNNING"}:
            status = "FAIL"
        assertions = res.get("assertions") or []
        passed = sum(1 for item in assertions if item.get("status") == "PASS")
        reason = str(res.get("reason", "")).replace("|", "\\|").replace("\n", " ")
        lines.append(
            f"| {res['case_id']} | {status} | {passed}/{len(assertions)} | "
            f"{res.get('cleanup_status', 'UNKNOWN')} | {reason} |"
        )

    for case_id, ev in evaluations.items():
        lines.extend(["", f"## {case_id}", ""])
        if case_id == "perf.scanner-impact-abba" and ev.get("comparisons"):
            lines.extend(
                [
                    "| Workload | Mode B/A Tput | Mode C/A Tput | Mode B/A P99 | Mode C/A P99 | Mode C/A P99.9 |",
                    "| --- | --- | --- | --- | --- | --- |",
                ]
            )
            for wl, data in sorted(ev["comparisons"].items()):
                r = data["ratios"]
                lines.append(
                    f"| {wl} | {r['tput_b_over_a']:.3f} | {r['tput_c_over_a']:.3f} | "
                    f"{r['p99_b_over_a']:.3f}x | {r['p99_c_over_a']:.3f}x | {r['p999_c_over_a']:.3f}x |"
                )
        elif case_id == "perf.chaos-degraded-foreground-abba" and ev.get("comparisons"):
            lines.extend(
                [
                    "| Workload | Chaos/Base Tput | Chaos/Base P95 | Chaos/Base P99 | Chaos/Base P99.9 |",
                    "| --- | --- | --- | --- | --- |",
                ]
            )
            for wl, data in sorted(ev["comparisons"].items()):
                r = data["ratios"]
                lines.append(
                    f"| {wl} | {r['tput_b_over_a']:.3f} | {r['p95_b_over_a']:.3f}x | "
                    f"{r['p99_b_over_a']:.3f}x | {r['p999_b_over_a']:.3f}x |"
                )
        elif case_id == "perf.scanner-speed-budget-compliance" and ev.get("speed_rates"):
            lines.extend(["| Speed Profile | Scan Throughput (obj/s) |", "| --- | --- |"])
            for row in ev["speed_rates"]:
                lines.append(f"| {row['speed']} | {row['scan_objects_per_sec']:.2f} |")
        elif case_id.startswith("perf.scanner-soak-") and ev.get("rss_slopes"):
            lines.extend(["| Node | RSS Slope (MiB/h) | R^2 | Max FDs | FD Drift |", "| --- | --- | --- | --- | --- |"])
            fd_map = ev.get("fd_summary") or {}
            for node, reg in sorted(ev["rss_slopes"].items()):
                fd = fd_map.get(node) or {}
                lines.append(
                    f"| {node} | {reg['slope']:.3f} | {reg['r_squared']:.3f} | "
                    f"{int(fd.get('max_fd', 0))} | {fd.get('drift_ratio', 1.0):.2f}x |"
                )

        if ev.get("warnings"):
            lines.extend(["", "### Warnings", ""])
            lines.extend(f"- {w}" for w in ev["warnings"])
        if ev.get("failures"):
            lines.extend(["", "### Gate Failures", ""])
            lines.extend(f"- {f}" for f in ev["failures"])

    lines.append("")
    return "\n".join(lines)
