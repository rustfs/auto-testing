"""Preregistered acceptance gates for ABBA impact, speed budgets, and soak stability."""

from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass
import math
from typing import Any, Mapping, Sequence

from .telemetry import (
    SCANNER_WORK_SOURCES,
    _is_finite_number,
    parse_datausageinfo,
    parse_scanner_status,
)

ABBA_GROUP_ORDER: tuple[str, ...] = ("A", "B", "C", "C", "B", "A")
CHAOS_ABBA_GROUP_ORDER: tuple[str, ...] = ("A", "B", "B", "A")
CHAOS_REQUIRED_FOREGROUND_METHODS: tuple[str, ...] = ("put", "get", "head", "list")
CHAOS_MIN_ADMIN_POLL_CONCURRENCY: int = 20
SPEED_PROFILES: tuple[str, ...] = ("slowest", "slow", "default", "fast", "fastest")


@dataclass(frozen=True)
class PerfGateThresholds:
    """Preregistered scanner performance acceptance gates."""

    # Throughput retention ratios
    min_tput_ratio_b_over_a: float = 0.98
    warn_tput_ratio_c_over_a: float = 0.95
    min_tput_ratio_c_over_a: float = 0.92

    # Latency expansion ratios (Flash default / HDD relaxed)
    max_p95_ratio_b_over_a: float = 1.05
    max_p99_ratio_b_over_a: float = 1.05
    max_p999_ratio_b_over_a: float = 1.10
    max_p95_ratio_c_over_a_flash: float = 1.15
    max_p99_ratio_c_over_a_flash: float = 1.15
    max_p999_ratio_c_over_a_flash: float = 1.25
    max_p95_ratio_c_over_a_hdd: float = 1.25
    max_p99_ratio_c_over_a_hdd: float = 1.25
    max_p999_ratio_c_over_a_hdd: float = 1.40

    # Errors & host resource overheads
    max_error_rate: float = 0.0
    max_cpu_delta_pct_idle: float = 3.0
    max_cpu_delta_pct_active: float = 10.0
    max_rss_delta_mib_idle: float = 128.0
    max_rss_delta_mib_active: float = 512.0

    # Per-disk scanner I/O budget compliance
    max_disk_io_budget_ratio: float = 1.15

    # Soak drift & leak limits
    max_soak_rss_slope_mib_per_hour: float = 2.0
    max_soak_fd_count: int = 4096
    max_soak_fd_drift_ratio: float = 1.25
    max_soak_cycle_drift_ratio: float = 1.50
    max_soak_p99_drift_ratio: float = 1.15
    max_soak_p999_drift_ratio: float = 1.25
    max_soak_queue_depth: int = 10_000

    # Historical release regression guard
    max_historical_tput_drop: float = 0.05
    max_historical_p99_ratio: float = 1.15

    # Optional extended workload & soak liveness budgets (None = opt-in)
    min_delete_obj_per_s: float | None = None
    max_p50_to_ttfb_ratio: float | None = None
    max_stall_secs: float | None = None
    # Fail-closed stall ceiling for perf.chaos-degraded-foreground-abba when max_stall_secs is None
    max_chaos_stall_secs: float = 5.0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def abba_schedule(groups: int = 2) -> list[dict[str, Any]]:
    """Return the exact interleaved A-B-C-C-B-A phase schedule."""

    if groups <= 0:
        raise ValueError("abba_schedule requires at least 1 group")
    rows: list[dict[str, Any]] = []
    for group in range(1, groups + 1):
        for phase_idx, mode in enumerate(ABBA_GROUP_ORDER, 1):
            rows.append({"group": group, "phase": phase_idx, "mode": mode})
    return rows


def chaos_abba_schedule(groups: int = 2) -> list[dict[str, Any]]:
    """Return the exact interleaved A-B-B-A schedule (A=baseline, B=chaos-degraded)."""

    if groups <= 0:
        raise ValueError("chaos_abba_schedule requires at least 1 group")
    rows: list[dict[str, Any]] = []
    for group in range(1, groups + 1):
        for phase_idx, mode in enumerate(CHAOS_ABBA_GROUP_ORDER, 1):
            rows.append({"group": group, "phase": phase_idx, "mode": mode})
    return rows


def linear_regression_slope(xs: Sequence[float], ys: Sequence[float]) -> dict[str, float]:
    """Compute ordinary least-squares slope, intercept, and R^2 for drift/leak detection."""

    if len(xs) != len(ys) or len(xs) < 2:
        raise ValueError("linear regression requires at least two (x, y) points")
    if any(not math.isfinite(v) for v in (*xs, *ys)):
        raise ValueError("linear regression inputs must be finite")
    n = float(len(xs))
    mean_x = sum(xs) / n
    mean_y = sum(ys) / n
    ss_xx = sum((x - mean_x) ** 2 for x in xs)
    if ss_xx <= 0.0:
        raise ValueError("linear regression requires non-constant x values")
    ss_xy = sum((x - mean_x) * (y - mean_y) for x, y in zip(xs, ys))
    ss_yy = sum((y - mean_y) ** 2 for y in ys)
    slope = ss_xy / ss_xx
    intercept = mean_y - slope * mean_x
    r_squared = (ss_xy**2 / (ss_xx * ss_yy)) if ss_yy > 0 else 1.0
    return {"slope": slope, "intercept": intercept, "r_squared": r_squared}


def _finite_float(
    value: Any,
    label: str,
    failures: list[str],
    *,
    allow_negative: bool = False,
) -> float | None:
    if isinstance(value, bool) or value is None:
        failures.append(f"{label}: missing or invalid metric {value!r}")
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        failures.append(f"{label}: non-numeric metric {value!r}")
        return None
    if not math.isfinite(parsed):
        failures.append(f"{label}: non-finite metric {value!r}")
        return None
    if not allow_negative and parsed < 0.0:
        failures.append(f"{label}: negative metric {parsed}")
        return None
    return parsed


def _workload_key(item: Mapping[str, Any]) -> str:
    return f"{item.get('method', 'unknown')}:{item.get('object_size', 'default')}"


def _chaos_foreground_throughput_value(
    item: Mapping[str, Any],
    canon_method: str,
    failures: list[str],
    context: str,
) -> float | None:
    """Extract throughput in strict method-consistent units (MiB/s for PUT/GET, ops/s for HEAD/LIST)."""

    if canon_method in {"head", "list"}:
        ops = _finite_float(item.get("ops_per_sec"), f"{context} ops_per_sec", failures)
        if ops is None:
            return None
        if ops <= 0.0:
            failures.append(f"{context}: {canon_method} workload requires positive ops_per_sec > 0 (got {ops})")
            return None
        return ops
    if item.get("byte_throughput_measured") is False:
        failures.append(f"{context}: {canon_method} workload requires measured throughput_mib_s")
        return None
    mib_s = _finite_float(item.get("throughput_mib_s"), f"{context} throughput_mib_s", failures)
    if mib_s is None:
        return None
    if mib_s <= 0.0:
        failures.append(
            f"{context}: {canon_method} workload requires positive byte throughput_mib_s > 0 (got {mib_s})"
        )
        return None
    return mib_s


def _throughput_value(item: Mapping[str, Any], failures: list[str], context: str) -> float | None:
    # LIST and HEAD/STAT workloads have negligible payload bytes so ops/s is the primary throughput metric.
    ops = _finite_float(item.get("ops_per_sec", 0.0), f"{context} ops_per_sec", failures)
    if str(item.get("method", "")).lower() in {"list", "head", "stat"}:
        return ops
    mib_s = _finite_float(item.get("throughput_mib_s", 0.0), f"{context} throughput_mib_s", failures)
    if mib_s is None or ops is None:
        return None
    return mib_s if mib_s > 0 else ops


def _check_disk_io_budgets(
    disk_budgets: Sequence[Mapping[str, Any]],
    max_ratio: float,
    *,
    context: str,
) -> tuple[list[str], list[dict[str, Any]]]:
    failures: list[str] = []
    checks: list[dict[str, Any]] = []
    if not disk_budgets:
        failures.append(f"{context}: missing per-disk ScannerDiskIoBudgetStatus entries (empty disk_io_budget)")
        return failures, checks
    for disk in disk_budgets:
        name = str(disk.get("disk", "unknown"))
        iops_lim = _finite_float(disk.get("iops_limit", 0.0), f"{context} disk {name} iops_limit", failures)
        iops_obs = _finite_float(disk.get("observed_iops", 0.0), f"{context} disk {name} observed_iops", failures)
        bps_lim = _finite_float(
            disk.get("bytes_per_sec_limit", 0.0), f"{context} disk {name} bytes_per_sec_limit", failures
        )
        bps_obs = _finite_float(
            disk.get("observed_bytes_per_sec", 0.0), f"{context} disk {name} observed_bytes_per_sec", failures
        )
        if None in (iops_lim, iops_obs, bps_lim, bps_obs):
            checks.append({"disk": name, "passed": False})
            continue
        assert iops_lim is not None and iops_obs is not None and bps_lim is not None and bps_obs is not None
        iops_ratio = (iops_obs / iops_lim) if iops_lim > 0 else 0.0
        bps_ratio = (bps_obs / bps_lim) if bps_lim > 0 else 0.0
        ok = True
        if iops_lim > 0 and iops_ratio > max_ratio:
            ok = False
            failures.append(
                f"{context}: disk {name} IOPS budget exceeded "
                f"({iops_obs:.1f}/{iops_lim:.1f} = {iops_ratio:.2f}x > {max_ratio:.2f}x)"
            )
        if bps_lim > 0 and bps_ratio > max_ratio:
            ok = False
            failures.append(
                f"{context}: disk {name} bytes/s budget exceeded "
                f"({bps_obs:.0f}/{bps_lim:.0f} = {bps_ratio:.2f}x > {max_ratio:.2f}x)"
            )
        checks.append(
            {
                "disk": name,
                "iops_limit": iops_lim,
                "observed_iops": iops_obs,
                "iops_ratio": iops_ratio,
                "bytes_per_sec_limit": bps_lim,
                "observed_bytes_per_sec": bps_obs,
                "bytes_ratio": bps_ratio,
                "passed": ok,
            }
        )
    return failures, checks


def resolve_historical_baseline(
    historical_baseline: Mapping[str, Any],
    *,
    case_id: str,
    environment_profile: str | None = None,
    media: str | None = None,
) -> tuple[dict[str, Any] | None, list[str], str]:
    """Route a historical baseline JSON by case ID, measurement environment, and media.

    Prevents degraded chaos Mode B runs from comparing against scanner-only Mode C
    baselines when ``--baseline-json`` / ``RUSTFS_PERF_BASELINE`` is shared.
    """

    if not isinstance(historical_baseline, Mapping):
        return None, [f"historical baseline for {case_id} must be a JSON object"], "invalid"

    default_release = historical_baseline.get("release", "unknown")
    cases_map = (
        historical_baseline.get("cases")
        if isinstance(historical_baseline.get("cases"), Mapping)
        else (
            historical_baseline.get("by_case")
            if isinstance(historical_baseline.get("by_case"), Mapping)
            else None
        )
    )
    if cases_map is not None:
        if case_id not in cases_map or cases_map[case_id] is None:
            return None, [], f"not_configured_for_case:{case_id}"
        raw_case = cases_map[case_id]
        if not isinstance(raw_case, Mapping):
            return None, [f"historical baseline entry for {case_id} must be a mapping"], "invalid"
        candidate: Mapping[str, Any] = raw_case
    else:
        explicit_case = historical_baseline.get("case_id")
        if explicit_case is not None and str(explicit_case) != case_id:
            return None, [], f"not_configured_for_case:{case_id}"
        if case_id == "perf.chaos-degraded-foreground-abba":
            if "chaos_mode_b_workloads" in historical_baseline or "mode_b_workloads" in historical_baseline:
                candidate = historical_baseline
            elif explicit_case == case_id:
                candidate = historical_baseline
            else:
                # Never reuse scanner-only mode_c_workloads or untagged scanner baselines for chaos Mode B.
                return None, [], f"not_configured_for_case:{case_id}"
        else:
            if (
                ("chaos_mode_b_workloads" in historical_baseline or "mode_b_workloads" in historical_baseline)
                and "mode_c_workloads" not in historical_baseline
                and "workloads" not in historical_baseline
            ):
                return None, [], f"not_configured_for_case:{case_id}"
            candidate = historical_baseline

    release = candidate.get("release", default_release)
    envs_map = (
        candidate.get("environments")
        if isinstance(candidate.get("environments"), Mapping)
        else (
            candidate.get("by_environment")
            if isinstance(candidate.get("by_environment"), Mapping)
            else None
        )
    )
    if envs_map is not None:
        if environment_profile is None:
            return (
                None,
                [f"historical baseline for {case_id} is environment-scoped; environment_profile is required"],
                "invalid",
            )
        if environment_profile not in envs_map or envs_map[environment_profile] is None:
            return None, [], f"not_configured_for_environment:{environment_profile}"
        env_entry = envs_map[environment_profile]
        if not isinstance(env_entry, Mapping):
            return (
                None,
                [f"historical baseline for {case_id} environment {environment_profile!r} must be a mapping"],
                "invalid",
            )
        candidate = env_entry
        release = candidate.get("release", release)
    elif candidate.get("environment_profile") is not None and environment_profile is not None:
        if str(candidate.get("environment_profile")) != str(environment_profile):
            return (
                None,
                [
                    f"historical baseline environment_profile {candidate.get('environment_profile')!r} "
                    f"does not match measurement environment {environment_profile!r}"
                ],
                "environment_mismatch",
            )

    media_map = candidate.get("by_media") if isinstance(candidate.get("by_media"), Mapping) else None
    if media_map is not None and media is not None:
        media_key = media.strip().lower()
        if media_key not in media_map or media_map[media_key] is None:
            return None, [], f"not_configured_for_media:{media_key}"
        m_entry = media_map[media_key]
        if not isinstance(m_entry, Mapping):
            return None, [f"historical baseline for {case_id} media {media_key!r} must be a mapping"], "invalid"
        candidate = m_entry
        release = candidate.get("release", release)
    elif candidate.get("media") is not None and media is not None:
        if str(candidate.get("media")).strip().lower() != media.strip().lower():
            return (
                None,
                [f"historical baseline media {candidate.get('media')!r} does not match {media!r}"],
                "media_mismatch",
            )

    if case_id == "perf.chaos-degraded-foreground-abba":
        workloads = (
            candidate.get("chaos_mode_b_workloads")
            or candidate.get("mode_b_workloads")
            or candidate.get("workloads")
        )
        if workloads is None and "mode_c_workloads" not in candidate:
            workloads = candidate
    else:
        workloads = candidate.get("mode_c_workloads") or candidate.get("workloads") or candidate

    if not isinstance(workloads, Mapping):
        return None, [f"historical baseline for {case_id} contains no workload mapping"], "invalid"
    return {"release": release, "workloads": workloads}, [], "matched"


def compare_historical_baseline(
    current_mode_c: Mapping[str, Mapping[str, Any]],
    historical_baseline: Mapping[str, Any],
    *,
    max_tput_drop: float = 0.05,
    max_p99_ratio: float = 1.15,
    mode_label: str = "Mode C",
) -> dict[str, Any]:
    """Compare current workload aggregates against a pinned release baseline JSON."""

    base_workloads = (
        historical_baseline.get("mode_c_workloads")
        or historical_baseline.get("chaos_mode_b_workloads")
        or historical_baseline.get("mode_b_workloads")
        or historical_baseline.get("workloads")
        or historical_baseline
    )
    failures: list[str] = []
    comparisons: dict[str, dict[str, Any]] = {}
    matched_keys = 0
    for key, curr in current_mode_c.items():
        ref = base_workloads.get(key) if isinstance(base_workloads, Mapping) else None
        if not isinstance(ref, Mapping):
            continue
        matched_keys += 1
        ref_tput = _finite_float(
            ref.get("throughput", ref.get("throughput_mib_s")),
            f"historical baseline {key} throughput",
            failures,
        )
        curr_tput = _finite_float(curr.get("throughput"), f"current {mode_label} {key} throughput", failures)
        ref_p99 = _finite_float(ref.get("p99_ms"), f"historical baseline {key} p99_ms", failures)
        curr_p99 = _finite_float(curr.get("p99_ms"), f"current {mode_label} {key} p99_ms", failures)
        if None in (ref_tput, curr_tput, ref_p99, curr_p99):
            comparisons[key] = {"passed": False}
            continue
        assert ref_tput is not None and curr_tput is not None and ref_p99 is not None and curr_p99 is not None
        ok = True
        if ref_tput <= 0 or ref_p99 <= 0:
            ok = False
            failures.append(f"historical baseline {key}: non-positive reference throughput or p99_ms")
            tput_ratio = 0.0
            p99_ratio = float("inf")
        else:
            tput_ratio = curr_tput / ref_tput
            p99_ratio = curr_p99 / ref_p99
            if tput_ratio < (1.0 - max_tput_drop):
                ok = False
                failures.append(
                    f"historical regression on {key}: throughput ratio {tput_ratio:.3f} < {1.0 - max_tput_drop:.3f}"
                )
            if p99_ratio > max_p99_ratio:
                ok = False
                failures.append(
                    f"historical regression on {key}: P99 ratio {p99_ratio:.3f}x > {max_p99_ratio:.3f}x"
                )
        comparisons[key] = {
            "baseline_throughput": ref_tput,
            "current_throughput": curr_tput,
            "throughput_ratio": tput_ratio if _is_finite_number(tput_ratio) else None,
            "baseline_p99_ms": ref_p99,
            "current_p99_ms": curr_p99,
            "p99_ratio": p99_ratio if _is_finite_number(p99_ratio) else None,
            "passed": ok,
        }
    if matched_keys == 0:
        failures.append("historical baseline matched zero workload keys")
    return {
        "baseline_release": historical_baseline.get("release", "unknown"),
        "passed": not failures,
        "failures": failures,
        "comparisons": comparisons,
    }


def evaluate_abba_matrix(
    phases: Sequence[Mapping[str, Any]],
    *,
    thresholds: PerfGateThresholds | None = None,
    media: str = "flash",
    historical_baseline: Mapping[str, Any] | None = None,
    environment_profile: str | None = None,
) -> dict[str, Any]:
    """Evaluate 3-way interleaved A-B-C-C-B-A impact matrix with strict Anti-Vacuity."""

    limits = thresholds or PerfGateThresholds()
    media_norm = media.strip().lower()
    if media_norm not in {"flash", "hdd"}:
        raise ValueError(f"unsupported media class: {media!r}; expected 'flash' or 'hdd'")

    max_p95_c = limits.max_p95_ratio_c_over_a_hdd if media_norm == "hdd" else limits.max_p95_ratio_c_over_a_flash
    max_p99_c = limits.max_p99_ratio_c_over_a_hdd if media_norm == "hdd" else limits.max_p99_ratio_c_over_a_flash
    max_p999_c = limits.max_p999_ratio_c_over_a_hdd if media_norm == "hdd" else limits.max_p999_ratio_c_over_a_flash

    throughput_failures: list[str] = []
    latency_failures: list[str] = []
    telemetry_failures: list[str] = []
    warnings: list[str] = []

    # 1. Verify exact interleaved A-B-C-C-B-A phase ordering.
    if not phases or len(phases) % len(ABBA_GROUP_ORDER) != 0:
        throughput_failures.append(
            f"ABBA matrix requires a positive multiple of 6 phases (A-B-C-C-B-A); got {len(phases)}"
        )
    else:
        groups = len(phases) // len(ABBA_GROUP_ORDER)
        expected_seq = abba_schedule(groups)
        observed_seq = [
            {"group": p.get("group"), "phase": p.get("phase"), "mode": p.get("mode")}
            for p in phases
        ]
        if observed_seq != expected_seq:
            throughput_failures.append(
                "ABBA phase ordering violated preregistered A-B-C-C-B-A schedule"
            )

    by_mode_workloads: dict[str, dict[str, list[Mapping[str, Any]]]] = {"A": {}, "B": {}, "C": {}}
    by_mode_cpu: dict[str, list[float]] = {"A": [], "B": [], "C": []}
    by_mode_rss: dict[str, list[float]] = {"A": [], "B": [], "C": []}

    mode_c_source_totals: dict[str, dict[str, int]] = {
        src: {"checked": 0, "queued": 0, "executed": 0, "failed": 0, "missed": 0}
        for src in SCANNER_WORK_SOURCES
    }
    mode_c_objects_scanned = 0
    mode_c_throttle_events = 0
    mode_c_disk_checks: list[dict[str, Any]] = []

    for idx, phase in enumerate(phases):
        mode = str(phase.get("mode", "")).upper()
        if mode not in by_mode_workloads:
            throughput_failures.append(f"phase #{idx + 1}: unknown mode {mode!r}")
            continue
        for wl in phase.get("workloads") or []:
            key = _workload_key(wl)
            ctx = f"Mode {mode} phase {phase.get('phase')} {key}"
            err_rate = _finite_float(wl.get("error_rate", 0.0), f"{ctx} error_rate", throughput_failures)
            err_cnt_f = _finite_float(wl.get("error_count", 0), f"{ctx} error_count", throughput_failures)
            http_503_f = _finite_float(wl.get("http_503_count", 0), f"{ctx} http_503_count", throughput_failures)
            tput_check = _throughput_value(wl, throughput_failures, ctx)
            lat_map = wl.get("latency_ms") if isinstance(wl.get("latency_ms"), Mapping) else {}
            lat_vals = [
                _finite_float(lat_map.get(pk), f"{ctx} latency_ms.{pk}", latency_failures)
                for pk in ("p50", "p90", "p95", "p99", "p999")
            ]
            if err_rate is not None and err_cnt_f is not None:
                err_cnt = int(err_cnt_f)
                if err_rate > limits.max_error_rate or err_cnt > 0:
                    throughput_failures.append(
                        f"{ctx}: non-zero error rate (errors={err_cnt}, rate={err_rate:.4f})"
                    )
            if http_503_f is not None and int(http_503_f) > 0:
                throughput_failures.append(
                    f"{ctx}: namespace_lock_timeout/HTTP 503 observed"
                )
            if limits.min_delete_obj_per_s is not None:
                method_lc = str(wl.get("method", "")).strip().lower()
                raw_del = wl.get("delete_obj_per_s", wl.get("ops_per_sec") if method_lc in ("delete", "bulk_delete") else None)
                if raw_del is not None:
                    del_rate = _finite_float(raw_del, f"{ctx} delete_obj_per_s", throughput_failures)
                    if del_rate is not None and del_rate < limits.min_delete_obj_per_s:
                        throughput_failures.append(
                            f"{ctx}: bulk-delete throughput {del_rate:.1f} obj/s < min {limits.min_delete_obj_per_s:.1f} obj/s"
                        )
            if limits.max_p50_to_ttfb_ratio is not None:
                raw_ttfb = wl.get("ttfb_p50_ms", lat_map.get("ttfb_p50"))
                if raw_ttfb is not None and lat_vals[0] is not None:
                    ttfb_v = _finite_float(raw_ttfb, f"{ctx} ttfb_p50_ms", latency_failures)
                    if ttfb_v is not None:
                        if ttfb_v <= 0.0:
                            latency_failures.append(f"{ctx}: non-positive ttfb_p50_ms {ttfb_v}")
                        else:
                            ratio = lat_vals[0] / ttfb_v
                            if ratio > limits.max_p50_to_ttfb_ratio:
                                latency_failures.append(
                                    f"{ctx}: GET P50/TTFB ratio {ratio:.2f}x > max {limits.max_p50_to_ttfb_ratio:.2f}x "
                                    f"(p50={lat_vals[0]:.2f}ms, ttfb={ttfb_v:.2f}ms)"
                                )
            if tput_check is not None and all(v is not None for v in lat_vals):
                by_mode_workloads[mode].setdefault(key, []).append(wl)

        host = phase.get("host_telemetry") or {}
        if "cpu_pct_of_host" in host:
            cpu_v = _finite_float(
                host["cpu_pct_of_host"],
                f"Mode {mode} phase {phase.get('phase')} cpu_pct_of_host",
                telemetry_failures,
            )
            if cpu_v is not None:
                by_mode_cpu[mode].append(cpu_v)
        if "rss_mib" in host:
            rss_v = _finite_float(
                host["rss_mib"],
                f"Mode {mode} phase {phase.get('phase')} rss_mib",
                telemetry_failures,
            )
            if rss_v is not None and rss_v > 0:
                by_mode_rss[mode].append(rss_v)
            elif rss_v == 0.0:
                telemetry_failures.append(
                    f"Mode {mode} phase {phase.get('phase')}: non-positive host rss_mib (0.0)"
                )

        if mode == "C":
            before_raw = phase.get("scanner_status_before") or {}
            after_raw = phase.get("scanner_status_after") or phase.get("scanner_status") or {}
            try:
                before_st = parse_scanner_status(before_raw) if before_raw else None
                after_st = parse_scanner_status(after_raw)
            except ValueError as exc:
                telemetry_failures.append(
                    f"Mode C group={phase.get('group')} phase={phase.get('phase')}: invalid scanner status ({exc})"
                )
                continue
            obj_delta = after_st["objects_scanned"] - (before_st["objects_scanned"] if before_st else 0)
            mode_c_objects_scanned += max(0, obj_delta)

            for src in SCANNER_WORK_SOURCES:
                a_src = after_st["work_sources"][src]
                b_src = before_st["work_sources"][src] if before_st else {"checked": 0, "queued": 0, "executed": 0, "failed": 0, "missed": 0}
                for field in ("checked", "queued", "executed", "failed", "missed"):
                    diff = a_src[field] - b_src[field]
                    if diff < 0:
                        telemetry_failures.append(
                            f"Mode C group={phase.get('group')} phase={phase.get('phase')}: "
                            f"ScannerWorkSource '{src}' {field} regressed ({b_src[field]} -> {a_src[field]})"
                        )
                    else:
                        mode_c_source_totals[src][field] += diff

            pacing = after_st["pacing_pressure"]
            b_pacing = before_st["pacing_pressure"] if before_st else {"throttle_sleep_events": 0, "disk_io_budget_wait_events": 0}
            sleep_delta = max(0, pacing["throttle_sleep_events"] - b_pacing["throttle_sleep_events"])
            wait_delta = max(0, pacing["disk_io_budget_wait_events"] - b_pacing["disk_io_budget_wait_events"])
            disk_wait_delta = sum(
                max(0, int(d.get("wait_events", 0))) for d in after_st["disk_io_budget"]
            ) - (
                sum(max(0, int(d.get("wait_events", 0))) for d in before_st["disk_io_budget"])
                if before_st
                else 0
            )
            mode_c_throttle_events += sleep_delta + wait_delta + max(0, disk_wait_delta)

            budget_fails, budget_rows = _check_disk_io_budgets(
                after_st["disk_io_budget"],
                limits.max_disk_io_budget_ratio,
                context=f"Mode C group={phase.get('group')} phase={phase.get('phase')}",
            )
            telemetry_failures.extend(budget_fails)
            mode_c_disk_checks.extend(budget_rows)

    # 2. Compute paired Mode B/A and Mode C/A workload comparisons.
    all_keys = sorted(set(by_mode_workloads["A"]) | set(by_mode_workloads["B"]) | set(by_mode_workloads["C"]))
    if not all_keys:
        throughput_failures.append("no workload measurements recorded across ABBA phases")

    comparisons: dict[str, dict[str, Any]] = {}
    mode_c_summary: dict[str, dict[str, Any]] = {}
    for key in all_keys:
        rows_a = by_mode_workloads["A"].get(key, [])
        rows_b = by_mode_workloads["B"].get(key, [])
        rows_c = by_mode_workloads["C"].get(key, [])
        if not rows_a or not rows_b or not rows_c:
            throughput_failures.append(
                f"workload {key} missing measurements in one or more modes "
                f"(A={len(rows_a)}, B={len(rows_b)}, C={len(rows_c)})"
            )
            continue

        def _agg(rows: Sequence[Mapping[str, Any]]) -> dict[str, float]:
            n = float(len(rows))
            return {
                "throughput": sum(_throughput_value(r, [], key) or 0.0 for r in rows) / n,
                "ops_per_sec": sum(float(r.get("ops_per_sec", 0.0)) for r in rows) / n,
                "p50_ms": sum(float(r["latency_ms"]["p50"]) for r in rows) / n,
                "p90_ms": sum(float(r["latency_ms"]["p90"]) for r in rows) / n,
                "p95_ms": sum(float(r["latency_ms"]["p95"]) for r in rows) / n,
                "p99_ms": sum(float(r["latency_ms"]["p99"]) for r in rows) / n,
                "p999_ms": sum(float(r["latency_ms"]["p999"]) for r in rows) / n,
            }

        agg_a, agg_b, agg_c = _agg(rows_a), _agg(rows_b), _agg(rows_c)
        mode_c_summary[key] = agg_c

        if agg_a["throughput"] <= 0 or agg_a["p99_ms"] <= 0 or agg_a["p999_ms"] <= 0:
            throughput_failures.append(f"Mode A baseline for {key} has non-positive throughput or latency")
            continue

        tput_b_a = agg_b["throughput"] / agg_a["throughput"]
        tput_c_a = agg_c["throughput"] / agg_a["throughput"]
        p95_b_a = agg_b["p95_ms"] / agg_a["p95_ms"] if agg_a["p95_ms"] > 0 else 1.0
        p99_b_a = agg_b["p99_ms"] / agg_a["p99_ms"]
        p999_b_a = agg_b["p999_ms"] / agg_a["p999_ms"]
        p95_c_a = agg_c["p95_ms"] / agg_a["p95_ms"] if agg_a["p95_ms"] > 0 else 1.0
        p99_c_a = agg_c["p99_ms"] / agg_a["p99_ms"]
        p999_c_a = agg_c["p999_ms"] / agg_a["p999_ms"]

        if tput_b_a < limits.min_tput_ratio_b_over_a:
            throughput_failures.append(
                f"{key}: Mode B/A throughput retention {tput_b_a:.3f} < {limits.min_tput_ratio_b_over_a:.2f}"
            )
        if tput_c_a < limits.min_tput_ratio_c_over_a:
            throughput_failures.append(
                f"{key}: Mode C/A throughput retention {tput_c_a:.3f} < {limits.min_tput_ratio_c_over_a:.2f} (hard gate)"
            )
        elif tput_c_a < limits.warn_tput_ratio_c_over_a:
            warnings.append(
                f"{key}: Mode C/A throughput retention {tput_c_a:.3f} below warning threshold {limits.warn_tput_ratio_c_over_a:.2f}"
            )

        if p95_b_a > limits.max_p95_ratio_b_over_a:
            latency_failures.append(f"{key}: Mode B/A P95 ratio {p95_b_a:.3f}x > {limits.max_p95_ratio_b_over_a:.2f}x")
        if p99_b_a > limits.max_p99_ratio_b_over_a:
            latency_failures.append(f"{key}: Mode B/A P99 ratio {p99_b_a:.3f}x > {limits.max_p99_ratio_b_over_a:.2f}x")
        if p999_b_a > limits.max_p999_ratio_b_over_a:
            latency_failures.append(f"{key}: Mode B/A P99.9 ratio {p999_b_a:.3f}x > {limits.max_p999_ratio_b_over_a:.2f}x")
        if p95_c_a > max_p95_c:
            latency_failures.append(f"{key}: Mode C/A P95 ratio {p95_c_a:.3f}x > {max_p95_c:.2f}x ({media_norm})")
        if p99_c_a > max_p99_c:
            latency_failures.append(f"{key}: Mode C/A P99 ratio {p99_c_a:.3f}x > {max_p99_c:.2f}x ({media_norm})")
        if p999_c_a > max_p999_c:
            latency_failures.append(f"{key}: Mode C/A P99.9 ratio {p999_c_a:.3f}x > {max_p999_c:.2f}x ({media_norm})")

        comparisons[key] = {
            "mode_a": agg_a,
            "mode_b": agg_b,
            "mode_c": agg_c,
            "ratios": {
                "tput_b_over_a": tput_b_a,
                "tput_c_over_a": tput_c_a,
                "p95_b_over_a": p95_b_a,
                "p99_b_over_a": p99_b_a,
                "p999_b_over_a": p999_b_a,
                "p95_c_over_a": p95_c_a,
                "p99_c_over_a": p99_c_a,
                "p999_c_over_a": p999_c_a,
            },
        }

    # 3. Host CPU and RSS overhead checks (Mode B vs A, Mode C vs A).
    resource_summary: dict[str, Any] = {}
    for req_mode in ("A", "B", "C"):
        if not by_mode_cpu[req_mode]:
            telemetry_failures.append(f"missing host CPU telemetry for Mode {req_mode}")
        if not by_mode_rss[req_mode]:
            telemetry_failures.append(f"missing host RSS telemetry for Mode {req_mode}")
    if by_mode_cpu["A"] and by_mode_cpu["B"]:
        cpu_b_delta = (sum(by_mode_cpu["B"]) / len(by_mode_cpu["B"])) - (sum(by_mode_cpu["A"]) / len(by_mode_cpu["A"]))
        resource_summary["cpu_delta_pct_b_vs_a"] = cpu_b_delta
        if cpu_b_delta > limits.max_cpu_delta_pct_idle:
            telemetry_failures.append(
                f"Mode B idle CPU delta {cpu_b_delta:.2f}% > {limits.max_cpu_delta_pct_idle:.1f}%"
            )
    if by_mode_cpu["A"] and by_mode_cpu["C"]:
        cpu_c_delta = (sum(by_mode_cpu["C"]) / len(by_mode_cpu["C"])) - (sum(by_mode_cpu["A"]) / len(by_mode_cpu["A"]))
        resource_summary["cpu_delta_pct_c_vs_a"] = cpu_c_delta
        if cpu_c_delta > limits.max_cpu_delta_pct_active:
            telemetry_failures.append(
                f"Mode C active CPU delta {cpu_c_delta:.2f}% > {limits.max_cpu_delta_pct_active:.1f}%"
            )
    if by_mode_rss["A"] and by_mode_rss["B"]:
        rss_b_delta = (sum(by_mode_rss["B"]) / len(by_mode_rss["B"])) - (sum(by_mode_rss["A"]) / len(by_mode_rss["A"]))
        resource_summary["rss_delta_mib_b_vs_a"] = rss_b_delta
        if rss_b_delta > limits.max_rss_delta_mib_idle:
            telemetry_failures.append(
                f"Mode B idle RSS delta {rss_b_delta:.1f} MiB > {limits.max_rss_delta_mib_idle:.1f} MiB"
            )
    if by_mode_rss["A"] and by_mode_rss["C"]:
        rss_c_delta = (sum(by_mode_rss["C"]) / len(by_mode_rss["C"])) - (sum(by_mode_rss["A"]) / len(by_mode_rss["A"]))
        resource_summary["rss_delta_mib_c_vs_a"] = rss_c_delta
        if rss_c_delta > limits.max_rss_delta_mib_active:
            telemetry_failures.append(
                f"Mode C active RSS delta {rss_c_delta:.1f} MiB > {limits.max_rss_delta_mib_active:.1f} MiB"
            )

    # 4. Anti-Vacuity Gate: ALL 6 ScannerWorkSources MUST perform real work in Mode C with zero failed/missed!
    vacuous_sources: list[str] = []
    if mode_c_objects_scanned <= 0:
        telemetry_failures.append("vacuous-idle-scanner: Mode C scanned 0 objects")
    if not mode_c_disk_checks:
        telemetry_failures.append("missing per-disk I/O budget checks across Mode C phases")
    for src in SCANNER_WORK_SOURCES:
        row = mode_c_source_totals[src]
        if row["checked"] <= 0 or (row["queued"] + row["executed"]) <= 0:
            vacuous_sources.append(src)
            telemetry_failures.append(
                f"vacuous-idle-scanner: Mode C ScannerWorkSource '{src}' had no active work "
                f"(checked={row['checked']}, queued={row['queued']}, executed={row['executed']})"
            )
        if row["failed"] != 0:
            telemetry_failures.append(
                f"Mode C ScannerWorkSource '{src}' recorded failed={row['failed']} (expected 0)"
            )
        if row["missed"] != 0:
            telemetry_failures.append(
                f"Mode C ScannerWorkSource '{src}' recorded missed={row['missed']} (expected 0)"
            )

    # 5. Throttling activity proof under foreground load.
    if mode_c_throttle_events <= 0:
        telemetry_failures.append(
            "missing throttling proof: Mode C recorded wait_events + throttle_sleep_events == 0 under foreground load"
        )

    # 6. Optional historical release baseline regression comparison.
    historical_report = None
    if historical_baseline is not None:
        resolved_base, base_route_failures, base_status = resolve_historical_baseline(
            historical_baseline,
            case_id="perf.scanner-impact-abba",
            environment_profile=environment_profile,
            media=media_norm,
        )
        if base_route_failures:
            throughput_failures.extend(base_route_failures)
            historical_report = {
                "status": base_status,
                "passed": False,
                "failures": list(base_route_failures),
                "comparisons": {},
            }
        elif resolved_base is None:
            historical_report = {
                "status": base_status,
                "passed": True,
                "failures": [],
                "comparisons": {},
            }
        else:
            historical_report = compare_historical_baseline(
                mode_c_summary,
                resolved_base,
                max_tput_drop=limits.max_historical_tput_drop,
                max_p99_ratio=limits.max_historical_p99_ratio,
                mode_label="Mode C",
            )
            historical_report["status"] = base_status
            throughput_failures.extend(historical_report["failures"])

    all_failures = throughput_failures + latency_failures + telemetry_failures
    return {
        "gate": "perf.scanner-impact-abba",
        "media": media_norm,
        "thresholds": limits.to_dict(),
        "passed": not all_failures,
        "warnings": warnings,
        "failures": all_failures,
        "assertion_groups": {
            "throughput_and_errors": {"passed": not throughput_failures, "failures": throughput_failures},
            "tail_latency": {"passed": not latency_failures, "failures": latency_failures},
            "anti_vacuity_and_pacing": {"passed": not telemetry_failures, "failures": telemetry_failures},
        },
        "comparisons": comparisons,
        "resources": resource_summary,
        "anti_vacuity": {
            "passed": mode_c_objects_scanned > 0 and not vacuous_sources,
            "mode_c_objects_scanned": mode_c_objects_scanned,
            "vacuous_sources": vacuous_sources,
            "source_totals": mode_c_source_totals,
        },
        "throttling": {
            "mode_c_wait_and_sleep_events": mode_c_throttle_events,
            "passed": mode_c_throttle_events > 0,
        },
        "disk_io_budgets": mode_c_disk_checks,
        "historical_comparison": historical_report,
    }


def evaluate_speed_budget_compliance(
    speed_runs: Sequence[Mapping[str, Any]],
    *,
    thresholds: PerfGateThresholds | None = None,
    media: str = "flash",
) -> dict[str, Any]:
    """Evaluate monotonicity across slowest..fastest and explicit per-disk I/O budget compliance."""

    limits = thresholds or PerfGateThresholds()
    media_norm = media.strip().lower()
    if media_norm not in {"flash", "hdd"}:
        raise ValueError(f"unsupported media class: {media!r}; expected 'flash' or 'hdd'")
    max_p99_c = limits.max_p99_ratio_c_over_a_hdd if media_norm == "hdd" else limits.max_p99_ratio_c_over_a_flash

    monotonicity_failures: list[str] = []
    budget_failures: list[str] = []
    yield_failures: list[str] = []

    by_speed: dict[str, Mapping[str, Any]] = {}
    for row in speed_runs:
        profile = str(row.get("speed", "")).strip().lower()
        if profile:
            by_speed[profile] = row

    missing = [profile for profile in SPEED_PROFILES if profile not in by_speed]
    if missing:
        monotonicity_failures.append(f"missing RUSTFS_SCANNER_SPEED profile runs: {', '.join(missing)}")

    rates: list[dict[str, Any]] = []
    prev_rate: float | None = None
    prev_name: str | None = None
    for profile in SPEED_PROFILES:
        row = by_speed.get(profile)
        if row is None:
            continue
        rate = _finite_float(
            row.get("scan_objects_per_sec"), f"speed '{profile}' scan_objects_per_sec", monotonicity_failures
        )
        if rate is not None:
            if rate <= 0:
                monotonicity_failures.append(f"speed '{profile}' recorded non-positive scan rate {rate}")
            elif prev_rate is not None and rate <= prev_rate:
                monotonicity_failures.append(
                    f"non-monotonic scanner throughput: {prev_name} ({prev_rate:.2f} obj/s) >= "
                    f"{profile} ({rate:.2f} obj/s)"
                )
            rates.append({"speed": profile, "scan_objects_per_sec": rate})
            prev_rate, prev_name = rate, profile

        try:
            status = parse_scanner_status(row.get("scanner_status") or {})
        except ValueError as exc:
            budget_failures.append(f"speed={profile}: invalid scanner_status ({exc})")
            continue
        b_fails, _ = _check_disk_io_budgets(
            status["disk_io_budget"],
            limits.max_disk_io_budget_ratio,
            context=f"speed={profile}",
        )
        budget_failures.extend(b_fails)

        # Cross-check against /proc/diskstats when explicit budget & diskstats are supplied.
        diskstats = row.get("diskstats_delta") or {}
        for disk_entry in status["disk_io_budget"]:
            dev = disk_entry["disk"]
            if dev in diskstats and disk_entry["iops_limit"] > 0:
                host_iops = _finite_float(
                    diskstats[dev].get("total_iops", 0.0),
                    f"speed={profile} disk {dev} diskstats total_iops",
                    budget_failures,
                )
                if host_iops is not None and host_iops > 0 and disk_entry["observed_iops"] > 0:
                    # Background scanner IOPS must never exceed host total IOPS by more than measurement slack.
                    if disk_entry["observed_iops"] > host_iops * 1.25:
                        budget_failures.append(
                            f"speed={profile} disk {dev}: reported scanner IOPS ({disk_entry['observed_iops']:.1f}) "
                            f"inconsistent with host /proc/diskstats ({host_iops:.1f})"
                        )

        if profile in {"slow", "default"}:
            pacing = status["pacing_pressure"]
            throttle_ratio = (
                pacing["last_cycle_disk_io_budget_wait_ratio"]
                + pacing["last_cycle_throttle_sleep_ratio"]
            )
            if not _is_finite_number(throttle_ratio) or throttle_ratio <= 0.0:
                yield_failures.append(
                    f"speed='{profile}' did not yield under foreground load "
                    f"(wait_ratio + sleep_ratio == {throttle_ratio})"
                )
            fg_p99_ratio = _finite_float(
                row.get("foreground_p99_ratio"),
                f"speed='{profile}' foreground_p99_ratio",
                yield_failures,
            )
            if fg_p99_ratio is not None:
                if fg_p99_ratio <= 0.0:
                    yield_failures.append(f"speed='{profile}' missing foreground_p99_ratio observation")
                elif fg_p99_ratio > max_p99_c:
                    yield_failures.append(
                        f"speed='{profile}' foreground P99 ratio {fg_p99_ratio:.3f}x > {max_p99_c:.2f}x ({media_norm})"
                    )

    all_failures = monotonicity_failures + budget_failures + yield_failures
    return {
        "gate": "perf.scanner-speed-budget-compliance",
        "media": media_norm,
        "thresholds": limits.to_dict(),
        "passed": not all_failures,
        "failures": all_failures,
        "assertion_groups": {
            "monotonicity": {"passed": not monotonicity_failures, "failures": monotonicity_failures},
            "disk_io_budget": {"passed": not budget_failures, "failures": budget_failures},
            "foreground_yield": {"passed": not yield_failures, "failures": yield_failures},
        },
        "speed_rates": rates,
    }


def evaluate_soak_stability(
    soak_data: Mapping[str, Any],
    *,
    duration_hours_target: float = 6.0,
    thresholds: PerfGateThresholds | None = None,
) -> dict[str, Any]:
    """Evaluate 6h/24h soak RSS slope, FD stability, cycle/latency drift, and certified usage."""

    limits = thresholds or PerfGateThresholds()
    leak_failures: list[str] = []
    drift_failures: list[str] = []
    certification_failures: list[str] = []

    samples = soak_data.get("samples") or []
    if len(samples) < 4:
        leak_failures.append(f"soak requires at least 4 periodic telemetry samples; got {len(samples)}")
        return {
            "gate": f"perf.scanner-soak-{int(duration_hours_target)}h",
            "passed": False,
            "failures": leak_failures,
            "assertion_groups": {
                "resource_leaks": {"passed": False, "failures": leak_failures},
                "drift_and_errors": {"passed": False, "failures": ["insufficient soak samples"]},
                "certification_and_anti_vacuity": {"passed": False, "failures": ["insufficient soak samples"]},
            },
        }

    # 1. Per-node RSS linear regression slope (MiB/h) and FD stability.
    node_series: dict[str, list[tuple[float, float, int]]] = {}
    sample_hours: list[float] = []
    cycle_durations: list[float] = []
    p99_series: list[float] = []
    p999_series: list[float] = []
    total_fg_errors = 0
    max_queue_depths = {"mrf_depth": 0, "ilm_depth": 0, "replication_depth": 0}

    for sample_idx, row in enumerate(samples):
        hour = _finite_float(row.get("elapsed_hours"), f"soak sample #{sample_idx} elapsed_hours", drift_failures)
        if hour is None:
            continue
        sample_hours.append(hour)
        node_errors = row.get("node_errors")
        if node_errors:
            leak_failures.append(
                f"soak sample #{sample_idx} ({hour:.2f}h) recorded node scrape error(s): {node_errors}"
            )
        raw_nodes = row.get("nodes") or {}
        if not isinstance(raw_nodes, Mapping) or not raw_nodes:
            if not node_errors:
                leak_failures.append(f"soak sample #{sample_idx} ({hour:.2f}h) missing per-node telemetry")
        else:
            for node, metrics in raw_nodes.items():
                if not isinstance(metrics, Mapping) or "error" in metrics:
                    leak_failures.append(
                        f"node {node} sample #{sample_idx} ({hour:.2f}h) scrape error: "
                        f"{(metrics or {}).get('error') if isinstance(metrics, Mapping) else metrics!r}"
                    )
                    continue
                rss_v = _finite_float(
                    metrics.get("rss_mib"), f"node {node} sample #{sample_idx} rss_mib", leak_failures
                )
                fd_v = _finite_float(
                    metrics.get("fd_count"), f"node {node} sample #{sample_idx} fd_count", leak_failures
                )
                if rss_v is None or fd_v is None:
                    continue
                if rss_v <= 0.0:
                    leak_failures.append(
                        f"node {node} sample #{sample_idx} ({hour:.2f}h) recorded non-positive rss_mib={rss_v}"
                    )
                    continue
                node_series.setdefault(str(node), []).append((hour, rss_v, int(fd_v)))
        if "cycle_duration_seconds" in row:
            cyc_v = _finite_float(
                row["cycle_duration_seconds"], f"soak sample #{sample_idx} cycle_duration_seconds", drift_failures
            )
            if cyc_v is not None:
                cycle_durations.append(cyc_v)
        if "p99_ms" in row:
            p99_v = _finite_float(row["p99_ms"], f"soak sample #{sample_idx} p99_ms", drift_failures)
            if p99_v is not None:
                p99_series.append(p99_v)
        if "p999_ms" in row:
            p999_v = _finite_float(row["p999_ms"], f"soak sample #{sample_idx} p999_ms", drift_failures)
            if p999_v is not None:
                p999_series.append(p999_v)
        fg_err_v = _finite_float(
            row.get("foreground_errors", 0), f"soak sample #{sample_idx} foreground_errors", drift_failures
        )
        if fg_err_v is not None:
            total_fg_errors += int(fg_err_v)
        queues = row.get("queues") or {}
        for qk in max_queue_depths:
            q_v = _finite_float(queues.get(qk, 0), f"soak sample #{sample_idx} queues.{qk}", drift_failures)
            if q_v is not None:
                max_queue_depths[qk] = max(max_queue_depths[qk], int(q_v))

    observed_duration_hours = (max(sample_hours) - min(sample_hours)) if len(sample_hours) >= 2 else 0.0
    min_required_hours = duration_hours_target * 0.95
    if observed_duration_hours < min_required_hours:
        drift_failures.append(
            f"soak observed duration {observed_duration_hours:.2f}h < required {min_required_hours:.2f}h "
            f"(95% of {duration_hours_target:.1f}h target)"
        )

    rss_slopes: dict[str, dict[str, float]] = {}
    fd_summary: dict[str, dict[str, float]] = {}
    for node, points in sorted(node_series.items()):
        if len(points) < 4:
            leak_failures.append(f"node {node}: insufficient valid soak samples ({len(points)} < 4)")
            continue
        xs = [pt[0] for pt in points]
        ys_rss = [pt[1] for pt in points]
        fds = [pt[2] for pt in points]
        try:
            reg = linear_regression_slope(xs, ys_rss)
        except ValueError as exc:
            leak_failures.append(f"node {node}: RSS linear regression failed ({exc})")
            continue
        rss_slopes[node] = reg
        if reg["slope"] > limits.max_soak_rss_slope_mib_per_hour:
            leak_failures.append(
                f"node {node}: RSS leak slope {reg['slope']:.2f} MiB/h > "
                f"{limits.max_soak_rss_slope_mib_per_hour:.2f} MiB/h"
            )
        max_fd = max(fds)
        early_fd = sum(fds[: max(1, len(fds) // 4)]) / max(1, len(fds) // 4)
        late_fd = sum(fds[-max(1, len(fds) // 4) :]) / max(1, len(fds) // 4)
        fd_drift = (late_fd / early_fd) if early_fd > 0 else 1.0
        fd_summary[node] = {"max_fd": float(max_fd), "early_mean_fd": early_fd, "late_mean_fd": late_fd, "drift_ratio": fd_drift}
        if max_fd > limits.max_soak_fd_count:
            leak_failures.append(f"node {node}: FD count {max_fd} exceeded limit {limits.max_soak_fd_count}")
        if fd_drift > limits.max_soak_fd_drift_ratio:
            leak_failures.append(
                f"node {node}: FD leak drift ratio {fd_drift:.2f}x > {limits.max_soak_fd_drift_ratio:.2f}x"
            )

    if not node_series:
        leak_failures.append("soak samples contained no per-node RSS/FD telemetry")

    # 2. Cycle duration, queue depths, and P99/P99.9 drift.
    def _window_drift(values: Sequence[float]) -> float:
        q = max(1, len(values) // 4)
        early = sum(values[:q]) / q
        late = sum(values[-q:]) / q
        return (late / early) if early > 0 else 1.0

    cycle_drift = _window_drift(cycle_durations) if len(cycle_durations) >= 4 else 1.0
    p99_drift = _window_drift(p99_series) if len(p99_series) >= 4 else 1.0
    p999_drift = _window_drift(p999_series) if len(p999_series) >= 4 else 1.0

    if cycle_drift > limits.max_soak_cycle_drift_ratio:
        drift_failures.append(
            f"scanner cycle duration drifted {cycle_drift:.2f}x > {limits.max_soak_cycle_drift_ratio:.2f}x"
        )
    if p99_drift > limits.max_soak_p99_drift_ratio:
        drift_failures.append(f"soak P99 latency drifted {p99_drift:.2f}x > {limits.max_soak_p99_drift_ratio:.2f}x")
    if p999_drift > limits.max_soak_p999_drift_ratio:
        drift_failures.append(
            f"soak P99.9 latency drifted {p999_drift:.2f}x > {limits.max_soak_p999_drift_ratio:.2f}x"
        )
    if total_fg_errors > 0:
        drift_failures.append(f"soak recorded {total_fg_errors} non-fault foreground error(s)")
    for qk, depth in max_queue_depths.items():
        if depth > limits.max_soak_queue_depth:
            drift_failures.append(f"soak queue {qk} grew unbounded ({depth} > {limits.max_soak_queue_depth})")

    # 2b. Optional soak progress stall detection (max_stall_secs).
    max_observed_stall_secs = 0.0
    if limits.max_stall_secs is not None:
        last_progress_val: float | None = None
        stall_start_hour: float | None = None
        for sample_idx, row in enumerate(samples):
            explicit_stall = row.get("stall_secs")
            if explicit_stall is not None:
                st_v = _finite_float(explicit_stall, f"soak sample #{sample_idx} stall_secs", drift_failures)
                if st_v is not None:
                    max_observed_stall_secs = max(max_observed_stall_secs, st_v)
            prog_raw = row.get("completed_ops", row.get("progress_count"))
            hour_raw = row.get("elapsed_hours")
            if prog_raw is not None and hour_raw is not None:
                prog_v = _finite_float(prog_raw, f"soak sample #{sample_idx} completed_ops", drift_failures)
                hr_v = _finite_float(hour_raw, f"soak sample #{sample_idx} elapsed_hours", drift_failures)
                if prog_v is not None and hr_v is not None:
                    if last_progress_val is None or prog_v > last_progress_val:
                        last_progress_val = prog_v
                        stall_start_hour = hr_v
                    elif stall_start_hour is not None:
                        stall_s = max(0.0, (hr_v - stall_start_hour) * 3600.0)
                        max_observed_stall_secs = max(max_observed_stall_secs, stall_s)
        if max_observed_stall_secs > limits.max_stall_secs:
            drift_failures.append(
                f"soak progress stalled for {max_observed_stall_secs:.1f}s > max_stall_secs {limits.max_stall_secs:.1f}s"
            )

    # 3. Anti-Vacuity across all 6 sources & final certified usage.
    try:
        before_st = parse_scanner_status(soak_data.get("scanner_status_before") or {})
        after_st = parse_scanner_status(soak_data.get("scanner_status_after") or {})
    except ValueError as exc:
        certification_failures.append(f"invalid soak scanner_status telemetry: {exc}")
        before_st = None
        after_st = None

    if before_st is not None and after_st is not None:
        for src in SCANNER_WORK_SOURCES:
            c_delta = after_st["work_sources"][src]["checked"] - before_st["work_sources"][src]["checked"]
            act_delta = (
                (after_st["work_sources"][src]["queued"] + after_st["work_sources"][src]["executed"])
                - (before_st["work_sources"][src]["queued"] + before_st["work_sources"][src]["executed"])
            )
            failed_delta = after_st["work_sources"][src]["failed"] - before_st["work_sources"][src]["failed"]
            missed_delta = after_st["work_sources"][src]["missed"] - before_st["work_sources"][src]["missed"]
            if c_delta <= 0 or act_delta <= 0:
                certification_failures.append(
                    f"vacuous-soak: ScannerWorkSource '{src}' did not advance during soak "
                    f"(checked_delta={c_delta}, active_delta={act_delta})"
                )
            if failed_delta != 0:
                certification_failures.append(
                    f"soak ScannerWorkSource '{src}' recorded failed_delta={failed_delta} (expected 0)"
                )
            if missed_delta != 0:
                certification_failures.append(
                    f"soak ScannerWorkSource '{src}' recorded missed_delta={missed_delta} (expected 0)"
                )

    try:
        final_usage = parse_datausageinfo(soak_data.get("final_datausageinfo") or {})
    except ValueError as exc:
        certification_failures.append(f"invalid final /datausageinfo payload: {exc}")
        final_usage = {"buckets": {}, "all_certified": False, "complete": False, "converged": False}
    if not final_usage["buckets"]:
        certification_failures.append("missing final /datausageinfo bucket certification snapshot")
    elif not final_usage["all_certified"] or not final_usage["complete"] or not final_usage["converged"]:
        uncertified = [
            name for name, info in final_usage["buckets"].items() if not info["certified"]
        ]
        certification_failures.append(
            f"soak finished without certified usage across all buckets (uncertified={uncertified})"
        )

    all_failures = leak_failures + drift_failures + certification_failures
    return {
        "gate": f"perf.scanner-soak-{int(duration_hours_target)}h",
        "duration_hours_target": duration_hours_target,
        "thresholds": limits.to_dict(),
        "passed": not all_failures,
        "failures": all_failures,
        "assertion_groups": {
            "resource_leaks": {"passed": not leak_failures, "failures": leak_failures},
            "drift_and_errors": {"passed": not drift_failures, "failures": drift_failures},
            "certification_and_anti_vacuity": {
                "passed": not certification_failures,
                "failures": certification_failures,
            },
        },
        "rss_slopes": rss_slopes,
        "fd_summary": fd_summary,
        "drift": {
            "cycle_duration_ratio": cycle_drift,
            "p99_ratio": p99_drift,
            "p999_ratio": p999_drift,
            "foreground_errors": total_fg_errors,
            "max_queue_depths": max_queue_depths,
            "max_observed_stall_secs": max_observed_stall_secs,
        },
        "final_usage": final_usage,
    }


def evaluate_extended_perf_budgets(
    *,
    delete_obj_per_s: float | None = None,
    get_1kib_p50_ms: float | None = None,
    get_1kib_ttfb_ms: float | None = None,
    soak_progress_samples: Sequence[Mapping[str, Any]] | None = None,
    thresholds: PerfGateThresholds | None = None,
) -> dict[str, Any]:
    """Evaluate opt-in bulk-delete throughput, 1KiB GET P50/TTFB ratio, and soak stall budgets."""
    limits = thresholds or PerfGateThresholds()
    failures: list[str] = []
    details: dict[str, Any] = {}

    if limits.min_delete_obj_per_s is not None:
        del_v = _finite_float(delete_obj_per_s, "delete_obj_per_s", failures)
        if del_v is not None:
            details["delete_obj_per_s"] = del_v
            if del_v < limits.min_delete_obj_per_s:
                failures.append(
                    f"bulk-delete throughput {del_v:.1f} obj/s < min_delete_obj_per_s {limits.min_delete_obj_per_s:.1f}"
                )

    if limits.max_p50_to_ttfb_ratio is not None:
        p50_v = _finite_float(get_1kib_p50_ms, "get_1kib_p50_ms", failures)
        ttfb_v = _finite_float(get_1kib_ttfb_ms, "get_1kib_ttfb_ms", failures)
        if p50_v is not None and ttfb_v is not None:
            if ttfb_v <= 0.0:
                failures.append(f"non-positive get_1kib_ttfb_ms {ttfb_v}")
            else:
                ratio = p50_v / ttfb_v
                details["p50_to_ttfb_ratio"] = ratio
                if ratio > limits.max_p50_to_ttfb_ratio:
                    failures.append(
                        f"1KiB GET P50/TTFB ratio {ratio:.2f}x > max_p50_to_ttfb_ratio {limits.max_p50_to_ttfb_ratio:.2f}x"
                    )

    if limits.max_stall_secs is not None:
        max_stall = 0.0
        last_ops: float | None = None
        stall_start_s: float | None = None
        for idx, pt in enumerate(soak_progress_samples or ()):
            if "stall_secs" in pt:
                st_v = _finite_float(pt["stall_secs"], f"soak sample #{idx} stall_secs", failures)
                if st_v is not None:
                    max_stall = max(max_stall, st_v)
            if "completed_ops" in pt and "elapsed_secs" in pt:
                ops_v = _finite_float(pt["completed_ops"], f"soak sample #{idx} completed_ops", failures)
                ts_v = _finite_float(pt["elapsed_secs"], f"soak sample #{idx} elapsed_secs", failures)
                if ops_v is not None and ts_v is not None:
                    if last_ops is None or ops_v > last_ops:
                        last_ops = ops_v
                        stall_start_s = ts_v
                    elif stall_start_s is not None:
                        max_stall = max(max_stall, max(0.0, ts_v - stall_start_s))
        details["max_stall_secs"] = max_stall
        if max_stall > limits.max_stall_secs:
            failures.append(f"soak progress stalled for {max_stall:.1f}s > max_stall_secs {limits.max_stall_secs:.1f}s")

    return {"passed": not failures, "failures": failures, "details": details}


def _has_three_way_overlap(
    scanner: Sequence[tuple[float, float]],
    heal: Sequence[tuple[float, float]],
    polling: Sequence[tuple[float, float]],
) -> bool:
    """Find a strictly positive overlap, advancing past the earliest end each time."""
    scans, heals, polls = sorted(scanner), sorted(heal), sorted(polling)
    i = j = k = 0
    while i < len(scans) and j < len(heals) and k < len(polls):
        s0, s1 = scans[i]
        h0, h1 = heals[j]
        p0, p1 = polls[k]
        end = min(s1, h1, p1)
        if max(s0, h0, p0) < end:
            return True
        if s1 == end:
            i += 1
        if h1 == end:
            j += 1
        if p1 == end:
            k += 1
    return False


def _canonical_foreground_method(method: Any) -> str:
    raw = str(method or "").strip().lower()
    if raw == "stat":
        return "head"
    return raw


_SUMMARY_ONLY_SOURCE_FORMATS: frozenset[str] = frozenset(
    {"summary", "text-summary", "warp-summary-json"}
)


def _extract_workload_window(
    wl: Mapping[str, Any],
    label: str,
    failures: list[str],
) -> tuple[float | None, float | None, float | None]:
    """Validate and extract measured (window_start_secs, window_end_secs, duration_seconds)."""

    raw_start = wl.get("window_start_secs")
    raw_end = wl.get("window_end_secs")
    win_start: float | None = None
    win_end: float | None = None
    win_dur: float | None = None
    if (raw_start is None) != (raw_end is None):
        failures.append(f"{label}: window_start_secs and window_end_secs must both be provided")
    elif raw_start is not None and raw_end is not None:
        s_v = _finite_float(raw_start, f"{label} window_start_secs", failures)
        e_v = _finite_float(raw_end, f"{label} window_end_secs", failures)
        if s_v is not None and e_v is not None:
            if e_v <= s_v:
                failures.append(
                    f"{label}: window_end_secs ({e_v:.2f}) must exceed window_start_secs ({s_v:.2f})"
                )
            else:
                win_start, win_end = s_v, e_v
                win_dur = e_v - s_v

    dur_v: float | None = None
    if "duration_seconds" in wl and wl["duration_seconds"] is not None:
        d_raw = _finite_float(wl["duration_seconds"], f"{label} duration_seconds", failures)
        if d_raw is not None:
            if d_raw <= 0.0:
                failures.append(f"{label}: duration_seconds must be > 0 (got {d_raw:.2f})")
            else:
                dur_v = d_raw

    eff_dur: float | None = None
    if dur_v is not None and win_dur is not None:
        eff_dur = max(dur_v, win_dur)
    elif dur_v is not None:
        eff_dur = dur_v
    elif win_dur is not None:
        eff_dur = win_dur
    return win_start, win_end, eff_dur


def _check_window_coverage(
    *,
    label: str,
    observed_start: float | None,
    observed_end: float | None,
    observed_span: float | None,
    window_start_secs: float | None,
    window_end_secs: float | None,
    workload_duration_secs: float | None,
    max_sample_interval_secs: float | None,
    failures: list[str],
    require_observed_window: bool = False,
) -> bool:
    """Verify timing evidence covers the measured workload window/duration within max_sample_interval_secs."""

    if max_sample_interval_secs is None:
        return True
    if require_observed_window:
        if workload_duration_secs is None or workload_duration_secs <= 0.0:
            failures.append(
                f"{label}: timing coverage requires positive duration_seconds or measured "
                "window_start_secs/window_end_secs"
            )
            return False
        has_observed_bounds = observed_start is not None and observed_end is not None
        if window_start_secs is not None and window_end_secs is not None:
            if not has_observed_bounds:
                failures.append(
                    f"{label}: timing coverage requires observed_window_start_secs/observed_window_end_secs "
                    "matching the measured workload window"
                )
                return False
        elif not has_observed_bounds and (observed_span is None or observed_span <= 0.0):
            failures.append(
                f"{label}: timing coverage requires observed_span_secs or "
                "observed_window_start_secs/observed_window_end_secs"
            )
            return False

    ok = True
    effective_span = observed_span
    if (
        window_start_secs is not None
        and window_end_secs is not None
        and observed_start is not None
        and observed_end is not None
    ):
        overlap_start = max(observed_start, window_start_secs)
        overlap_end = min(observed_end, window_end_secs)
        if overlap_end <= overlap_start:
            failures.append(
                f"{label}: timing window [{observed_start:.2f}s, {observed_end:.2f}s] does not overlap "
                f"measured workload window [{window_start_secs:.2f}s, {window_end_secs:.2f}s]"
            )
            return False
        leading_gap = max(0.0, observed_start - window_start_secs)
        trailing_gap = max(0.0, window_end_secs - observed_end)
        if leading_gap > max_sample_interval_secs:
            ok = False
            failures.append(
                f"{label}: leading unobserved gap {leading_gap:.2f}s before first sample exceeds "
                f"max_stall_secs {max_sample_interval_secs:.2f}s"
            )
        if trailing_gap > max_sample_interval_secs:
            ok = False
            failures.append(
                f"{label}: trailing unobserved gap {trailing_gap:.2f}s after last sample exceeds "
                f"max_stall_secs {max_sample_interval_secs:.2f}s"
            )
        effective_span = max(0.0, overlap_end - overlap_start)

    if workload_duration_secs is not None and effective_span is not None:
        unobserved = workload_duration_secs - effective_span
        if unobserved > max_sample_interval_secs:
            ok = False
            failures.append(
                f"{label}: progress_samples span {effective_span:.2f}s of {workload_duration_secs:.2f}s "
                f"workload; unobserved gap {unobserved:.2f}s exceeds max_stall_secs {max_sample_interval_secs:.2f}s"
            )
    return ok


def _extract_progress_stall_secs(
    samples: Sequence[Mapping[str, Any]],
    label: str,
    failures: list[str],
    *,
    max_sample_interval_secs: float | None = None,
    workload_duration_secs: float | None = None,
    window_start_secs: float | None = None,
    window_end_secs: float | None = None,
    require_duration_for_counts: bool = False,
) -> tuple[float, bool, bool]:
    """Extract stall duration from timestamped progress samples.

    Returns ``(max_stall_secs, stall_signal_observed, adequate_for_coverage)``.
    ``adequate_for_coverage`` is True only when samples carry direct measured
    ``stall_secs`` covering the workload window (when reported) or >= 2
    monotonic ``(elapsed_secs, completed_ops)`` points backed by a valid
    workload duration/window with no gap or unobserved edge exceeding
    ``max_sample_interval_secs``.
    """

    max_stall = 0.0
    observed = False
    explicit_stall_adequate = False
    count_series: list[tuple[float, float]] = []
    first_ts: float | None = None
    prev_ts: float | None = None
    last_ops: float | None = None
    stall_start_s: float | None = None
    series_valid = True
    cadence_adequate = True

    for idx, pt in enumerate(samples):
        if not isinstance(pt, Mapping):
            failures.append(f"{label} progress sample #{idx}: expected mapping")
            series_valid = False
            continue
        if "stall_secs" in pt and pt["stall_secs"] is not None:
            st_v = _finite_float(pt["stall_secs"], f"{label} progress sample #{idx} stall_secs", failures)
            if st_v is not None:
                max_stall = max(max_stall, st_v)
                observed = True
                pt_obs_span = (
                    _finite_float(pt["observed_span_secs"], f"{label} progress sample #{idx} observed_span_secs", failures)
                    if pt.get("observed_span_secs") is not None
                    else None
                )
                raw_pt_obs_s = pt.get("observed_window_start_secs")
                raw_pt_obs_e = pt.get("observed_window_end_secs")
                pt_win_s: float | None = None
                pt_win_e: float | None = None
                pt_bounds_valid = True
                if (raw_pt_obs_s is None) != (raw_pt_obs_e is None):
                    failures.append(
                        f"{label} progress sample #{idx}: observed_window_start_secs and "
                        "observed_window_end_secs must both be provided"
                    )
                    pt_bounds_valid = False
                elif raw_pt_obs_s is not None and raw_pt_obs_e is not None:
                    pt_win_s = _finite_float(
                        raw_pt_obs_s,
                        f"{label} progress sample #{idx} observed_window_start_secs",
                        failures,
                    )
                    pt_win_e = _finite_float(
                        raw_pt_obs_e,
                        f"{label} progress sample #{idx} observed_window_end_secs",
                        failures,
                    )
                    if pt_win_s is None or pt_win_e is None or pt_win_e <= pt_win_s:
                        if pt_win_s is not None and pt_win_e is not None:
                            failures.append(
                                f"{label} progress sample #{idx}: observed_window_end_secs ({pt_win_e:.2f}) "
                                f"must exceed observed_window_start_secs ({pt_win_s:.2f})"
                            )
                        pt_bounds_valid = False
                if pt_bounds_valid and pt_win_s is not None and pt_win_e is not None and pt_obs_span is None:
                    pt_obs_span = max(0.0, pt_win_e - pt_win_s)
                if pt_bounds_valid and _check_window_coverage(
                    label=f"{label} progress sample #{idx}",
                    observed_start=pt_win_s,
                    observed_end=pt_win_e,
                    observed_span=pt_obs_span,
                    window_start_secs=window_start_secs,
                    window_end_secs=window_end_secs,
                    workload_duration_secs=workload_duration_secs,
                    max_sample_interval_secs=max_sample_interval_secs,
                    failures=failures,
                    require_observed_window=require_duration_for_counts,
                ):
                    explicit_stall_adequate = True
        if "completed_ops" in pt and "elapsed_secs" in pt:
            ops_v = _finite_float(pt["completed_ops"], f"{label} progress sample #{idx} completed_ops", failures)
            ts_v = _finite_float(pt["elapsed_secs"], f"{label} progress sample #{idx} elapsed_secs", failures)
            if ops_v is None or ts_v is None:
                series_valid = False
                continue
            count_series.append((ts_v, ops_v))
            if first_ts is None:
                first_ts = ts_v
                prev_ts = ts_v
                last_ops = ops_v
                stall_start_s = ts_v
                continue
            assert prev_ts is not None and last_ops is not None and stall_start_s is not None
            dt = ts_v - prev_ts
            if dt < 0:
                failures.append(
                    f"{label} progress sample #{idx}: non-monotonic elapsed_secs ({prev_ts:.2f} -> {ts_v:.2f})"
                )
                series_valid = False
            if ops_v < last_ops:
                failures.append(
                    f"{label} progress sample #{idx}: regressing completed_ops ({last_ops:.0f} -> {ops_v:.0f})"
                )
                series_valid = False
            if ops_v > last_ops:
                gap_since_progress = ts_v - stall_start_s
                if (
                    max_sample_interval_secs is not None
                    and gap_since_progress > max_sample_interval_secs
                ):
                    cadence_adequate = False
                    failures.append(
                        f"{label} progress sample #{idx}: sampling interval {gap_since_progress:.2f}s exceeds "
                        f"max_stall_secs {max_sample_interval_secs:.2f}s and cannot bound completion gaps"
                    )
                last_ops = ops_v
                stall_start_s = ts_v
            else:
                stall_span = max(0.0, ts_v - stall_start_s)
                max_stall = max(max_stall, stall_span)
                observed = True
            prev_ts = ts_v

    count_points = len(count_series)
    if count_points > 0 and require_duration_for_counts:
        if workload_duration_secs is None or workload_duration_secs <= 0.0:
            cadence_adequate = False
            failures.append(
                f"{label}: count-series progress_samples requires positive duration_seconds or "
                "measured window_start_secs/window_end_secs to verify full-workload coverage"
            )

    if series_valid and count_points >= 2 and first_ts is not None and prev_ts is not None:
        if not _check_window_coverage(
            label=label,
            observed_start=first_ts,
            observed_end=prev_ts,
            observed_span=max(0.0, prev_ts - first_ts),
            window_start_secs=window_start_secs,
            window_end_secs=window_end_secs,
            workload_duration_secs=workload_duration_secs,
            max_sample_interval_secs=max_sample_interval_secs,
            failures=failures,
        ):
            cadence_adequate = False

        if max_sample_interval_secs is not None:
            eff_start = window_start_secs if window_start_secs is not None else first_ts
            eff_end = (
                window_end_secs
                if window_end_secs is not None
                else (
                    first_ts + workload_duration_secs
                    if workload_duration_secs is not None
                    else prev_ts
                )
            )
            eff_end = max(eff_end, prev_ts)
            window_span = max(0.0, eff_end - eff_start)
            extra_unobserved = (
                max(0.0, workload_duration_secs - window_span)
                if workload_duration_secs is not None
                else 0.0
            )
            positive_intervals = [
                (t_a, t_b)
                for (t_a, c_a), (t_b, c_b) in zip(count_series, count_series[1:])
                if c_b > c_a
            ]
            if not positive_intervals:
                freeze_bound = max(max(0.0, prev_ts - first_ts), window_span + extra_unobserved)
                max_stall = max(max_stall, freeze_bound)
                observed = True
                cadence_adequate = False
                if freeze_bound > max_sample_interval_secs:
                    failures.append(
                        f"{label}: count-series stalled with zero progress across {freeze_bound:.2f}s > "
                        f"max_stall_secs {max_sample_interval_secs:.2f}s"
                    )
            else:
                first_pos_a, first_pos_b = positive_intervals[0]
                leading_worst_gap = max(0.0, first_pos_b - min(eff_start, first_pos_a)) + extra_unobserved
                if leading_worst_gap > max_sample_interval_secs:
                    cadence_adequate = False
                    failures.append(
                        f"{label}: leading worst-case completion gap {leading_worst_gap:.2f}s "
                        f"(start to {first_pos_b:.2f}s) exceeds max_stall_secs "
                        f"{max_sample_interval_secs:.2f}s and cannot bound completion gaps"
                    )
                for (a_prev, _b_prev), (_a_next, b_next) in zip(positive_intervals, positive_intervals[1:]):
                    pair_worst_gap = max(0.0, b_next - a_prev)
                    if pair_worst_gap > max_sample_interval_secs:
                        cadence_adequate = False
                        failures.append(
                            f"{label}: worst-case completion gap {pair_worst_gap:.2f}s across adjacent "
                            f"sampling intervals [{a_prev:.2f}s, {b_next:.2f}s] exceeds max_stall_secs "
                            f"{max_sample_interval_secs:.2f}s and cannot bound completion gaps"
                        )
                last_pos_a, last_pos_b = positive_intervals[-1]
                final_no_progress_bound = max(0.0, eff_end - last_pos_b) + extra_unobserved
                if prev_ts > last_pos_b and final_no_progress_bound > max_sample_interval_secs:
                    cadence_adequate = False
                    max_stall = max(max_stall, final_no_progress_bound)
                    observed = True
                    failures.append(
                        f"{label}: final no-progress bound {final_no_progress_bound:.2f}s from "
                        f"{last_pos_b:.2f}s through workload endpoint ({eff_end:.2f}s) exceeds "
                        f"max_stall_secs {max_sample_interval_secs:.2f}s"
                    )
                trailing_worst_gap = max(0.0, eff_end - last_pos_a) + extra_unobserved
                if trailing_worst_gap > max_sample_interval_secs:
                    cadence_adequate = False
                    failures.append(
                        f"{label}: trailing worst-case completion gap {trailing_worst_gap:.2f}s from "
                        f"{last_pos_a:.2f}s through workload endpoint ({eff_end:.2f}s) exceeds "
                        f"max_stall_secs {max_sample_interval_secs:.2f}s and cannot bound completion gaps"
                    )

    adequate_counts = (
        series_valid
        and cadence_adequate
        and count_points >= 2
        and first_ts is not None
        and prev_ts is not None
        and prev_ts > first_ts
    )
    if adequate_counts:
        observed = True
    adequate = explicit_stall_adequate or adequate_counts
    return max_stall, observed, adequate


def evaluate_chaos_degraded_foreground_abba(
    phases: Sequence[Mapping[str, Any]],
    *,
    thresholds: PerfGateThresholds | None = None,
    media: str = "flash",
    historical_baseline: Mapping[str, Any] | None = None,
    environment_profile: str | None = None,
) -> dict[str, Any]:
    """Evaluate foreground PUT/GET/HEAD/LIST ABBA gate under concurrent background chaos.

    Mode A is the healthy baseline; Mode B runs foreground S3 I/O concurrently with:
    1) Active Scanner,
    2) >= 20-way concurrent Admin snapshot polling, and
    3) Active EC Heal / degraded-pool fault.
    """

    limits = thresholds or PerfGateThresholds()
    media_norm = media.strip().lower()
    if media_norm not in {"flash", "hdd"}:
        raise ValueError(f"unsupported media class: {media!r}; expected 'flash' or 'hdd'")

    max_p95 = limits.max_p95_ratio_c_over_a_hdd if media_norm == "hdd" else limits.max_p95_ratio_c_over_a_flash
    max_p99 = limits.max_p99_ratio_c_over_a_hdd if media_norm == "hdd" else limits.max_p99_ratio_c_over_a_flash
    max_p999 = limits.max_p999_ratio_c_over_a_hdd if media_norm == "hdd" else limits.max_p999_ratio_c_over_a_flash
    effective_max_stall = (
        limits.max_stall_secs if limits.max_stall_secs is not None else limits.max_chaos_stall_secs
    )
    if not math.isfinite(effective_max_stall) or effective_max_stall <= 0.0:
        raise ValueError(f"max_stall_secs must be positive and finite; got {effective_max_stall!r}")

    throughput_failures: list[str] = []
    latency_stall_failures: list[str] = []
    chaos_failures: list[str] = []
    warnings: list[str] = []

    if not phases or len(phases) % len(CHAOS_ABBA_GROUP_ORDER) != 0:
        throughput_failures.append(
            f"chaos-degraded ABBA requires a positive multiple of 4 phases (A-B-B-A); got {len(phases)}"
        )
    else:
        groups = len(phases) // len(CHAOS_ABBA_GROUP_ORDER)
        expected_seq = chaos_abba_schedule(groups)
        observed_seq = [
            {"group": p.get("group"), "phase": p.get("phase"), "mode": str(p.get("mode", "")).upper()}
            for p in phases
        ]
        if observed_seq != expected_seq:
            throughput_failures.append(
                "chaos-degraded ABBA phase ordering violated preregistered A-B-B-A schedule"
            )

    by_mode_workloads: dict[str, dict[str, list[Mapping[str, Any]]]] = {"A": {}, "B": {}}
    methods_seen_by_mode: dict[str, set[str]] = {"A": set(), "B": set()}
    group_phase_keys: dict[int, list[tuple[int, str, set[str]]]] = {}

    max_observed_stall_secs = 0.0
    any_stall_signal_observed = False
    all_mode_b_stall_complete = True

    scanner_objects_delta_total = 0
    scanner_active_ops_total = 0
    scanner_disk_checks: list[dict[str, Any]] = []
    admin_poll_min_concurrency: int | None = None
    admin_poll_total_requests = 0
    admin_poll_total_errors = 0
    ec_heal_total_healed_delta = 0
    ec_heal_fault_phases = 0
    mode_b_phase_count = 0

    for idx, phase in enumerate(phases):
        mode = str(phase.get("mode", "")).upper()
        if mode not in by_mode_workloads:
            throughput_failures.append(f"phase #{idx + 1}: unknown chaos ABBA mode {mode!r}")
            continue
        phase_ctx = f"Mode {mode} group={phase.get('group')} phase={phase.get('phase')}"

        # Phase-level stall fields are checked for ceiling violations, but cannot
        # substitute for per-workload timestamped stall evidence in Mode B.
        for field_name in ("foreground_stall_secs", "max_stall_secs", "stall_secs"):
            if field_name in phase and phase[field_name] is not None:
                st_val = _finite_float(phase[field_name], f"{phase_ctx} {field_name}", latency_stall_failures)
                if st_val is not None:
                    max_observed_stall_secs = max(max_observed_stall_secs, st_val)
                    any_stall_signal_observed = True

        phase_workloads = list(phase.get("workloads") or [])
        method_workload_counts = Counter(
            _canonical_foreground_method(wl.get("method")) for wl in phase_workloads
        )
        workload_id_counts = Counter(
            str(wl.get("workload_id") or "").strip()
            for wl in phase_workloads
            if str(wl.get("workload_id") or "").strip()
        )
        method_size_counts = Counter(
            (_canonical_foreground_method(wl.get("method")), str(wl.get("object_size", "default")).strip())
            for wl in phase_workloads
        )
        duplicate_wl_ids = {wid for wid, cnt in workload_id_counts.items() if cnt > 1}
        for dup_wid in sorted(duplicate_wl_ids):
            latency_stall_failures.append(
                f"{phase_ctx}: duplicate workload_id {dup_wid!r} ({workload_id_counts[dup_wid]} workloads); "
                "each workload must have a unique identity"
            )
        for (m_name, m_size), cnt in sorted(method_size_counts.items()):
            if cnt > 1 and any(
                _canonical_foreground_method(wl.get("method")) == m_name
                and str(wl.get("object_size", "default")).strip() == m_size
                and not str(wl.get("workload_id") or "").strip()
                for wl in phase_workloads
            ):
                latency_stall_failures.append(
                    f"{phase_ctx}: duplicate workload identity {m_name}:{m_size} without unique workload_id"
                )
        by_workload_id: dict[str, list[Mapping[str, Any]]] = {}
        by_method_size: dict[tuple[str, str], list[Mapping[str, Any]]] = {}
        by_method_only: dict[str, list[Mapping[str, Any]]] = {}
        untagged_progress_samples: list[Mapping[str, Any]] = []
        for pt in phase.get("progress_samples") or []:
            if not isinstance(pt, Mapping):
                untagged_progress_samples.append(pt)
                continue
            pt_wl_id = str(pt.get("workload_id") or "").strip()
            if pt_wl_id:
                by_workload_id.setdefault(pt_wl_id, []).append(pt)
            elif pt.get("method"):
                pt_method = _canonical_foreground_method(pt.get("method"))
                if pt.get("object_size") is not None:
                    by_method_size.setdefault((pt_method, str(pt.get("object_size")).strip()), []).append(pt)
                else:
                    by_method_only.setdefault(pt_method, []).append(pt)
            else:
                untagged_progress_samples.append(pt)

        consumed_wl_ids: set[str] = set()
        consumed_method_sizes: set[tuple[str, str]] = set()
        consumed_methods: set[str] = set()

        phase_ident_counts: Counter[str] = Counter(
            str(wl.get("workload_id") or "").strip()
            or f"{_canonical_foreground_method(wl.get('method'))}:{str(wl.get('object_size', 'default')).strip()}"
            for wl in phase_workloads
            if isinstance(wl, Mapping)
        )
        if mode == "B":
            for dup_ident, cnt in sorted(phase_ident_counts.items()):
                if cnt > 1:
                    chaos_failures.append(
                        f"{phase_ctx}: duplicate workload identity {dup_ident!r} ({cnt} workloads); "
                        "each Mode B workload requires a unique identity for chaos overlap verification"
                    )

        phase_valid_methods: set[str] = set()
        phase_valid_keys: set[str] = set()
        phase_fg_windows: list[tuple[int, str, str, float, float]] = []
        phase_mode_b_stall_by_method: dict[str, list[bool]] = {}
        for wl_slot_idx, wl in enumerate(phase_workloads):
            canon_method = _canonical_foreground_method(wl.get("method"))
            wl_size = str(wl.get("object_size", "default")).strip()
            key = f"{canon_method}:{wl_size}"
            ctx = f"{phase_ctx} {key}"
            err_rate = _finite_float(wl.get("error_rate"), f"{ctx} error_rate", throughput_failures)
            err_cnt_f = _finite_float(wl.get("error_count"), f"{ctx} error_count", throughput_failures)
            http_503_f = _finite_float(wl.get("http_503_count"), f"{ctx} http_503_count", throughput_failures)
            sample_cnt_f = _finite_float(wl.get("sample_count"), f"{ctx} sample_count", throughput_failures)
            sample_cnt_valid = False
            if sample_cnt_f is not None:
                if sample_cnt_f < 1.0 or float(int(sample_cnt_f)) != sample_cnt_f:
                    throughput_failures.append(
                        f"{ctx}: workload requires positive integer sample_count >= 1 (got {wl.get('sample_count')!r})"
                    )
                else:
                    sample_cnt_valid = True
            tput_check = _chaos_foreground_throughput_value(wl, canon_method, throughput_failures, ctx)
            lat_map = wl.get("latency_ms") if isinstance(wl.get("latency_ms"), Mapping) else {}
            lat_vals = [
                _finite_float(lat_map.get(pk), f"{ctx} latency_ms.{pk}", latency_stall_failures)
                for pk in ("p50", "p90", "p95", "p99", "p999")
            ]
            percentiles_measured = True
            raw_synth_pcts = wl.get("synthesized_percentiles")
            raw_meas_pcts = wl.get("measured_percentiles")
            if isinstance(raw_synth_pcts, (list, tuple, set)):
                bad_synth = sorted(
                    str(p).strip().lower()
                    for p in raw_synth_pcts
                    if str(p).strip().lower() in {"p50", "p90", "p95", "p99", "p999"}
                )
                if bad_synth:
                    percentiles_measured = False
                    latency_stall_failures.append(
                        f"{ctx}: tail-latency comparison requires measured percentiles, not synthesized "
                        f"({', '.join(bad_synth)})"
                    )
            if percentiles_measured and raw_meas_pcts is not None:
                if not isinstance(raw_meas_pcts, (list, tuple, set)) or not {
                    "p50",
                    "p90",
                    "p95",
                    "p99",
                    "p999",
                }.issubset({str(p).strip().lower() for p in raw_meas_pcts}):
                    percentiles_measured = False
                    latency_stall_failures.append(
                        f"{ctx}: tail-latency comparison requires measured p50/p90/p95/p99/p999 percentiles "
                        f"(got measured_percentiles={raw_meas_pcts!r})"
                    )
            if err_rate is not None and err_cnt_f is not None:
                err_cnt = int(err_cnt_f)
                if err_rate > limits.max_error_rate or err_cnt > 0:
                    throughput_failures.append(
                        f"{ctx}: non-zero foreground error rate (errors={err_cnt}, rate={err_rate:.4f})"
                    )
            if http_503_f is not None and int(http_503_f) > 0:
                throughput_failures.append(f"{ctx}: HTTP 503 observed during foreground workload")

            wl_win_start, wl_win_end, wl_dur = _extract_workload_window(wl, ctx, latency_stall_failures)
            wl_ident = str(wl.get("workload_id") or "").strip() or key
            if wl.get("chaos_overlap_bounds_aligned") is False or wl.get("benchmark_bounds_independent") is False:
                if mode == "B":
                    chaos_failures.append(
                        f"{ctx}: missing phase-aligned independently measured Warp benchmark bounds "
                        "required to verify concurrent chaos overlap (wrapper setup/teardown bounds rejected)"
                    )
            else:
                raw_ph_ws = wl.get("benchmark_phase_start_secs", wl_win_start)
                raw_ph_we = wl.get("benchmark_phase_end_secs", wl_win_end)
                if raw_ph_ws is not None and raw_ph_we is not None:
                    ph_ws = _finite_float(raw_ph_ws, f"{ctx} benchmark_phase_start_secs", chaos_failures)
                    ph_we = _finite_float(raw_ph_we, f"{ctx} benchmark_phase_end_secs", chaos_failures)
                    if ph_ws is not None and ph_we is not None and ph_we > ph_ws:
                        if phase_ident_counts[wl_ident] == 1:
                            phase_fg_windows.append((wl_slot_idx, wl_ident, canon_method, ph_ws, ph_we))
                    elif mode == "B":
                        chaos_failures.append(
                            f"{ctx}: invalid benchmark_phase window bounds ({raw_ph_ws!r}..{raw_ph_we!r}) for chaos overlap proof"
                        )
                elif mode == "B":
                    chaos_failures.append(
                        f"{ctx}: missing benchmark_phase_start_secs/benchmark_phase_end_secs (or phase-aligned "
                        "window_start_secs/window_end_secs) required to verify concurrent chaos overlap"
                    )

            source_fmt = str(wl.get("source_format") or "").strip().lower()
            is_summary_only = source_fmt in _SUMMARY_ONLY_SOURCE_FORMATS
            wl_stall_adequate = False
            wl_obs_span = (
                _finite_float(wl["observed_span_secs"], f"{ctx} observed_span_secs", latency_stall_failures)
                if wl.get("observed_span_secs") is not None
                else None
            )
            raw_obs_s = wl.get("observed_window_start_secs")
            raw_obs_e = wl.get("observed_window_end_secs")
            wl_obs_start: float | None = None
            wl_obs_end: float | None = None
            wl_obs_bounds_valid = True
            if (raw_obs_s is None) != (raw_obs_e is None):
                latency_stall_failures.append(
                    f"{ctx}: observed_window_start_secs and observed_window_end_secs must both be provided"
                )
                wl_obs_bounds_valid = False
            elif raw_obs_s is not None and raw_obs_e is not None:
                wl_obs_start = _finite_float(raw_obs_s, f"{ctx} observed_window_start_secs", latency_stall_failures)
                wl_obs_end = _finite_float(raw_obs_e, f"{ctx} observed_window_end_secs", latency_stall_failures)
                if wl_obs_start is None or wl_obs_end is None or wl_obs_end <= wl_obs_start:
                    if wl_obs_start is not None and wl_obs_end is not None:
                        latency_stall_failures.append(
                            f"{ctx}: observed_window_end_secs ({wl_obs_end:.2f}) must exceed "
                            f"observed_window_start_secs ({wl_obs_start:.2f})"
                        )
                    wl_obs_bounds_valid = False
            if wl_obs_bounds_valid and wl_obs_start is not None and wl_obs_end is not None and wl_obs_span is None:
                wl_obs_span = max(0.0, wl_obs_end - wl_obs_start)

            for wl_stall_key in ("max_stall_secs", "stall_secs"):
                if wl_stall_key in wl and wl[wl_stall_key] is not None:
                    if is_summary_only:
                        latency_stall_failures.append(
                            f"{ctx}: summary-only workload ({source_fmt}) cannot provide per-operation {wl_stall_key}"
                        )
                        continue
                    wl_st = _finite_float(wl[wl_stall_key], f"{ctx} {wl_stall_key}", latency_stall_failures)
                    if wl_st is not None:
                        max_observed_stall_secs = max(max_observed_stall_secs, wl_st)
                        any_stall_signal_observed = True
                        if wl.get("benchmark_bounds_independent") is False:
                            if mode == "B":
                                latency_stall_failures.append(
                                    f"{ctx}: {wl_stall_key} lacks independently measured benchmark duration/window "
                                    "bounds (sample-derived window cannot prove full-workload stall coverage)"
                                )
                            continue
                        if wl_obs_bounds_valid and _check_window_coverage(
                            label=ctx,
                            observed_start=wl_obs_start,
                            observed_end=wl_obs_end,
                            observed_span=wl_obs_span,
                            window_start_secs=wl_win_start,
                            window_end_secs=wl_win_end,
                            workload_duration_secs=wl_dur,
                            max_sample_interval_secs=effective_max_stall,
                            failures=latency_stall_failures,
                            require_observed_window=True,
                        ):
                            wl_stall_adequate = True

            if wl.get("progress_samples"):
                wl_prog_stall, wl_prog_obs, wl_prog_adequate = _extract_progress_stall_secs(
                    wl["progress_samples"],
                    ctx,
                    latency_stall_failures,
                    max_sample_interval_secs=effective_max_stall,
                    workload_duration_secs=wl_dur,
                    window_start_secs=wl_win_start,
                    window_end_secs=wl_win_end,
                    require_duration_for_counts=True,
                )
                if wl_prog_obs:
                    max_observed_stall_secs = max(max_observed_stall_secs, wl_prog_stall)
                    any_stall_signal_observed = True
                if wl_prog_adequate:
                    wl_stall_adequate = True

            # Bind phase-level progress_samples to this unique workload identity and apply the
            # exact same duration and start/end window coverage checks.
            bound_phase_samples: list[Mapping[str, Any]] = []
            wl_id = str(wl.get("workload_id") or "").strip()
            if wl_id and wl_id in by_workload_id:
                if wl_id not in duplicate_wl_ids:
                    bound_phase_samples.extend(by_workload_id[wl_id])
                    consumed_wl_ids.add(wl_id)
            if (canon_method, wl_size) in by_method_size:
                if method_size_counts[(canon_method, wl_size)] == 1:
                    bound_phase_samples.extend(by_method_size[(canon_method, wl_size)])
                    consumed_method_sizes.add((canon_method, wl_size))
                else:
                    latency_stall_failures.append(
                        f"{ctx}: phase progress_samples tagged only with {canon_method}:{wl_size} are ambiguous "
                        f"across {method_size_counts[(canon_method, wl_size)]} workloads; bind via unique workload_id"
                    )
            if canon_method in by_method_only:
                if method_workload_counts[canon_method] == 1:
                    bound_phase_samples.extend(by_method_only[canon_method])
                    consumed_methods.add(canon_method)
                else:
                    latency_stall_failures.append(
                        f"{ctx}: phase progress_samples tagged only with method={canon_method!r} are ambiguous "
                        f"across {method_workload_counts[canon_method]} workloads; bind via unique workload_id"
                    )

            if bound_phase_samples:
                ph_stall, ph_obs, ph_adequate = _extract_progress_stall_secs(
                    bound_phase_samples,
                    f"{ctx} phase progress_samples",
                    latency_stall_failures,
                    max_sample_interval_secs=effective_max_stall,
                    workload_duration_secs=wl_dur,
                    window_start_secs=wl_win_start,
                    window_end_secs=wl_win_end,
                    require_duration_for_counts=True,
                )
                if ph_obs:
                    max_observed_stall_secs = max(max_observed_stall_secs, ph_stall)
                    any_stall_signal_observed = True
                if ph_adequate:
                    wl_stall_adequate = True

            if mode == "B":
                phase_mode_b_stall_by_method.setdefault(canon_method, []).append(wl_stall_adequate)

            if (
                tput_check is not None
                and all(v is not None for v in lat_vals)
                and percentiles_measured
                and err_rate is not None
                and err_cnt_f is not None
                and http_503_f is not None
                and sample_cnt_valid
            ):
                by_mode_workloads[mode].setdefault(key, []).append(wl)
                methods_seen_by_mode[mode].add(canon_method)
                phase_valid_methods.add(canon_method)
                phase_valid_keys.add(key)

        grp_id = int(phase.get("group")) if isinstance(phase.get("group"), int) else (idx // len(CHAOS_ABBA_GROUP_ORDER) + 1)
        ph_id = int(phase.get("phase")) if isinstance(phase.get("phase"), int) else (idx + 1)
        group_phase_keys.setdefault(grp_id, []).append((ph_id, mode, set(phase_valid_keys)))

        missing_phase_methods = [
            m for m in CHAOS_REQUIRED_FOREGROUND_METHODS if m not in phase_valid_methods
        ]
        if missing_phase_methods:
            throughput_failures.append(
                f"{phase_ctx}: missing required foreground S3 workload(s): {', '.join(missing_phase_methods)}"
            )

        # Check untagged or unmatched phase-level progress_samples for stall ceiling violations
        # without ever granting per-workload coverage.
        unmatched_groups: list[tuple[str, list[Mapping[str, Any]]]] = []
        if untagged_progress_samples:
            unmatched_groups.append((phase_ctx, untagged_progress_samples))
        for uid, pts in by_workload_id.items():
            if uid not in consumed_wl_ids:
                unmatched_groups.append((f"{phase_ctx} workload_id={uid}", pts))
        for mkey, pts in by_method_size.items():
            if mkey not in consumed_method_sizes:
                unmatched_groups.append((f"{phase_ctx} {mkey[0]}:{mkey[1]}", pts))
        for mname, pts in by_method_only.items():
            if mname not in consumed_methods:
                unmatched_groups.append((f"{phase_ctx} {mname}", pts))
        for u_label, u_pts in unmatched_groups:
            u_stall, u_obs, _ = _extract_progress_stall_secs(
                u_pts,
                u_label,
                latency_stall_failures,
                max_sample_interval_secs=effective_max_stall,
                require_duration_for_counts=False,
            )
            if u_obs:
                max_observed_stall_secs = max(max_observed_stall_secs, u_stall)
                any_stall_signal_observed = True

        if mode == "B":
            mode_b_phase_count += 1
            missing_stall_methods = [
                m
                for m in CHAOS_REQUIRED_FOREGROUND_METHODS
                if m not in phase_mode_b_stall_by_method or not all(phase_mode_b_stall_by_method[m])
            ]
            if missing_stall_methods:
                all_mode_b_stall_complete = False
                latency_stall_failures.append(
                    f"{phase_ctx}: missing foreground stall telemetry (adequate timestamped completion timing "
                    f"required) for workload(s): {', '.join(missing_stall_methods)}"
                )

            fg_min_start = min((ws for _, _, _, ws, _ in phase_fg_windows), default=None)
            fg_max_end = max((we for _, _, _, _, we in phase_fg_windows), default=None)
            heal_fault_map = phase.get("ec_heal_fault") or phase.get("degraded_pool_fault")
            recovery_started_secs: float | None = None
            fault_injected_at_secs: float | None = None
            if isinstance(heal_fault_map, Mapping):
                if heal_fault_map.get("recovery_started_secs") is not None:
                    recovery_started_secs = _finite_float(
                        heal_fault_map.get("recovery_started_secs"),
                        f"{phase_ctx} ec_heal_fault.recovery_started_secs",
                        chaos_failures,
                    )
                if heal_fault_map.get("fault_injected_at_secs") is not None:
                    fault_injected_at_secs = _finite_float(
                        heal_fault_map.get("fault_injected_at_secs"),
                        f"{phase_ctx} ec_heal_fault.fault_injected_at_secs",
                        chaos_failures,
                    )

            # 1) Concurrent active Scanner anti-vacuity (must overlap active foreground I/O)
            before_raw = phase.get("scanner_status_before")
            after_raw = phase.get("scanner_status_after") or phase.get("scanner_status")
            if not isinstance(before_raw, Mapping) or not before_raw or not isinstance(after_raw, Mapping) or not after_raw:
                chaos_failures.append(
                    f"{phase_ctx}: vacuous-chaos: missing scanner_status_before/scanner_status_after proof"
                )
            else:
                try:
                    before_st = parse_scanner_status(before_raw)
                    after_st = parse_scanner_status(after_raw)
                except ValueError as exc:
                    chaos_failures.append(f"{phase_ctx}: invalid scanner_status telemetry ({exc})")
                else:
                    obj_delta = after_st["objects_scanned"] - before_st["objects_scanned"]
                    if obj_delta <= 0:
                        chaos_failures.append(
                            f"{phase_ctx}: vacuous-chaos: active Scanner scanned 0 objects "
                            f"({before_st['objects_scanned']} -> {after_st['objects_scanned']})"
                        )

                    phase_active_ops = 0
                    for src in SCANNER_WORK_SOURCES:
                        b_src = before_st["work_sources"][src]
                        a_src = after_st["work_sources"][src]
                        for field in ("checked", "queued", "executed", "failed", "missed"):
                            diff = a_src[field] - b_src[field]
                            if diff < 0:
                                chaos_failures.append(
                                    f"{phase_ctx}: ScannerWorkSource '{src}' {field} regressed "
                                    f"({b_src[field]} -> {a_src[field]})"
                                )
                            elif field in ("failed", "missed") and diff > 0:
                                chaos_failures.append(
                                    f"{phase_ctx}: ScannerWorkSource '{src}' recorded {field}_delta={diff} (expected 0)"
                                )
                        phase_active_ops += max(0, a_src["queued"] - b_src["queued"]) + max(
                            0, a_src["executed"] - b_src["executed"]
                        )
                    if phase_active_ops <= 0:
                        chaos_failures.append(
                            f"{phase_ctx}: vacuous-chaos: active Scanner work_sources queued/executed delta == 0"
                        )
                    if after_st["disk_io_budget"]:
                        b_fails, b_rows = _check_disk_io_budgets(
                            after_st["disk_io_budget"],
                            limits.max_disk_io_budget_ratio,
                            context=phase_ctx,
                        )
                        chaos_failures.extend(b_fails)
                        scanner_disk_checks.extend(b_rows)

            scan_adv_intervals_by_slot: dict[int, list[tuple[float, float]]] = {
                slot_idx: [] for slot_idx, _, _, _, _ in phase_fg_windows
            }
            poll_20way_intervals_by_slot: dict[int, list[tuple[float, float]]] = {
                slot_idx: [] for slot_idx, _, _, _, _ in phase_fg_windows
            }
            slot_by_wid: dict[str, tuple[int, str, str, float, float]] = {
                wid: (slot_idx, wid, slot_m, ws, we) for slot_idx, wid, slot_m, ws, we in phase_fg_windows
            }
            raw_scan_win = phase.get("scanner_window_samples")
            if not isinstance(raw_scan_win, list) or len(raw_scan_win) < 2:
                chaos_failures.append(
                    f"{phase_ctx}: vacuous-chaos: missing timestamped scanner_window_samples "
                    "proving Scanner activity during foreground I/O"
                )
            elif phase_fg_windows:
                scan_by_slot: dict[int, list[tuple[float, float, int, int, bool]]] = {
                    slot_idx: [] for slot_idx, _, _, _, _ in phase_fg_windows
                }
                prev_scan_ts: float | None = None
                prev_scan_objs: int | None = None
                prev_scan_ops: int | None = None
                for s_idx, s_pt in enumerate(raw_scan_win):
                    if not isinstance(s_pt, Mapping):
                        chaos_failures.append(f"{phase_ctx} scanner_window_samples[{s_idx}]: expected mapping")
                        continue
                    s_end = _finite_float(
                        s_pt.get("sampled_at_secs"),
                        f"{phase_ctx} scanner_window_samples[{s_idx}].sampled_at_secs",
                        chaos_failures,
                    )
                    s_start = (
                        _finite_float(
                            s_pt.get("sampled_start_secs"),
                            f"{phase_ctx} scanner_window_samples[{s_idx}].sampled_start_secs",
                            chaos_failures,
                        )
                        if s_pt.get("sampled_start_secs") is not None
                        else s_end
                    )
                    s_objs = _finite_float(
                        s_pt.get("objects_scanned"),
                        f"{phase_ctx} scanner_window_samples[{s_idx}].objects_scanned",
                        chaos_failures,
                    )
                    s_ops = _finite_float(
                        s_pt.get("active_ops"),
                        f"{phase_ctx} scanner_window_samples[{s_idx}].active_ops",
                        chaos_failures,
                    )
                    if None in (s_start, s_end, s_objs, s_ops):
                        continue
                    assert s_start is not None and s_end is not None and s_objs is not None and s_ops is not None
                    if s_end < s_start:
                        chaos_failures.append(
                            f"{phase_ctx} scanner_window_samples[{s_idx}]: sampled_at_secs < sampled_start_secs"
                        )
                        continue
                    if prev_scan_ts is not None and s_end < prev_scan_ts:
                        chaos_failures.append(
                            f"{phase_ctx} scanner_window_samples[{s_idx}]: non-monotonic sampled_at_secs"
                        )
                    prev_scan_ts = s_end
                    cur_scan_objs = int(s_objs)
                    cur_scan_ops = int(s_ops)
                    if prev_scan_objs is not None and cur_scan_objs < prev_scan_objs:
                        chaos_failures.append(
                            f"{phase_ctx}: Scanner objects_scanned regressed ({prev_scan_objs} -> {cur_scan_objs})"
                        )
                    if prev_scan_ops is not None and cur_scan_ops < prev_scan_ops:
                        chaos_failures.append(
                            f"{phase_ctx}: Scanner active_ops regressed ({prev_scan_ops} -> {cur_scan_ops})"
                        )
                    prev_scan_objs = cur_scan_objs
                    prev_scan_ops = cur_scan_ops
                    if fault_injected_at_secs is not None and s_start + 1e-6 < fault_injected_at_secs:
                        continue
                    if recovery_started_secs is not None and s_end - 1e-6 > recovery_started_secs:
                        continue
                    # Preserve workload identity binding and match strictly within measured benchmark windows.
                    tagged_wid = str(s_pt.get("workload_id") or "").strip()
                    tagged_method = (
                        _canonical_foreground_method(s_pt.get("method")) if s_pt.get("method") is not None else ""
                    )
                    if tagged_wid:
                        if phase_ident_counts.get(tagged_wid, 0) > 1:
                            chaos_failures.append(
                                f"{phase_ctx} scanner_window_samples[{s_idx}]: ambiguous duplicate workload_id {tagged_wid!r}"
                            )
                            continue
                        target_slot = slot_by_wid.get(tagged_wid)
                        if target_slot is None:
                            chaos_failures.append(
                                f"{phase_ctx} scanner_window_samples[{s_idx}]: unknown workload_id {tagged_wid!r}"
                            )
                            continue
                        slot_idx, _wid, slot_m, ws, we = target_slot
                        if tagged_method and tagged_method != slot_m:
                            chaos_failures.append(
                                f"{phase_ctx} scanner_window_samples[{s_idx}]: method {tagged_method!r} does not "
                                f"match workload {tagged_wid!r} ({slot_m!r})"
                            )
                            continue
                        if ws - 1e-6 <= s_start and s_end <= we + 1e-6:
                            scan_by_slot[slot_idx].append(
                                (s_start, s_end, cur_scan_objs, cur_scan_ops, bool(s_pt.get("discontinuity_before")))
                            )
                    else:
                        candidates = [
                            (slot_idx, wid, slot_m, ws, we)
                            for slot_idx, wid, slot_m, ws, we in phase_fg_windows
                            if (not tagged_method or tagged_method == slot_m)
                            and ws - 1e-6 <= s_start
                            and s_end <= we + 1e-6
                        ]
                        if len(candidates) > 1:
                            chaos_failures.append(
                                f"{phase_ctx} scanner_window_samples[{s_idx}]: untagged sample [{s_start:.3f}s, "
                                f"{s_end:.3f}s] overlaps multiple workload windows; bind via explicit workload_id"
                            )
                        elif len(candidates) == 1:
                            scan_by_slot[candidates[0][0]].append(
                                (s_start, s_end, cur_scan_objs, cur_scan_ops, bool(s_pt.get("discontinuity_before")))
                            )
                phase_scan_obj_delta = 0
                phase_scan_ops_delta = 0
                for slot_idx, wid, _slot_m, _ws, _we in phase_fg_windows:
                    pts = scan_by_slot[slot_idx]
                    if len(pts) < 2:
                        chaos_failures.append(
                            f"{phase_ctx}: vacuous-chaos: foreground workload {wid!r} lacked >= 2 in-benchmark "
                            "scanner_window_samples (inter-workload and setup/teardown gaps excluded)"
                        )
                        continue
                    wl_obj_d = pts[-1][2] - pts[0][2]
                    wl_ops_d = pts[-1][3] - pts[0][3]
                    if wl_obj_d <= 0 or wl_ops_d <= 0:
                        chaos_failures.append(
                            f"{phase_ctx}: vacuous-chaos: active Scanner scanned 0 objects or did not advance "
                            f"within foreground workload {wid!r} (objects_delta={wl_obj_d}, active_ops_delta={wl_ops_d})"
                        )
                        continue
                    adv_intervals = [
                        (p_a[0], p_b[1])
                        for p_a, p_b in zip(pts, pts[1:])
                        if not p_b[4] and p_b[2] > p_a[2] and p_b[3] > p_a[3] and p_b[1] > p_a[0]
                    ]
                    if not adv_intervals:
                        chaos_failures.append(
                            f"{phase_ctx}: vacuous-chaos: foreground workload {wid!r} lacked a positive-duration "
                            "Scanner interval advancing both objects_scanned and active_ops"
                        )
                        continue
                    phase_scan_obj_delta += wl_obj_d
                    phase_scan_ops_delta += wl_ops_d
                    scan_adv_intervals_by_slot[slot_idx] = adv_intervals
                scanner_objects_delta_total += phase_scan_obj_delta
                scanner_active_ops_total += phase_scan_ops_delta

            # 2) Concurrent 20-way Admin snapshot polling anti-vacuity (measured during foreground I/O)
            admin_poll = phase.get("admin_polling")
            if not isinstance(admin_poll, Mapping):
                chaos_failures.append(
                    f"{phase_ctx}: vacuous-chaos: missing admin_polling telemetry "
                    f"(requires >= {CHAOS_MIN_ADMIN_POLL_CONCURRENCY}-way snapshot polling)"
                )
            else:
                conc_f = _finite_float(
                    admin_poll.get("concurrency"), f"{phase_ctx} admin_polling.concurrency", chaos_failures
                )
                req_f = _finite_float(
                    admin_poll.get("requests_completed", admin_poll.get("successful_polls")),
                    f"{phase_ctx} admin_polling.requests_completed",
                    chaos_failures,
                )
                poll_err_f = _finite_float(
                    admin_poll.get("error_count"), f"{phase_ctx} admin_polling.error_count", chaos_failures
                )
                if conc_f is not None and int(conc_f) < CHAOS_MIN_ADMIN_POLL_CONCURRENCY:
                    chaos_failures.append(
                        f"{phase_ctx}: vacuous-chaos: Admin snapshot polling concurrency {int(conc_f)} "
                        f"< required {CHAOS_MIN_ADMIN_POLL_CONCURRENCY}"
                    )
                if req_f is not None:
                    reqs = int(req_f)
                    admin_poll_total_requests += reqs
                    if reqs <= 0:
                        chaos_failures.append(
                            f"{phase_ctx}: vacuous-chaos: Admin snapshot polling completed 0 requests"
                        )
                if poll_err_f is not None:
                    p_errs = int(poll_err_f)
                    admin_poll_total_errors += p_errs
                    if p_errs > 0:
                        chaos_failures.append(
                            f"{phase_ctx}: Admin snapshot polling recorded {p_errs} error(s) (expected 0)"
                        )

                # Verify measured per-worker polling activity and workload-window overlap.
                worker_activity = admin_poll.get("worker_activity")
                measured_fg_workers = 0
                if not isinstance(worker_activity, list) or not worker_activity:
                    chaos_failures.append(
                        f"{phase_ctx}: vacuous-chaos: missing admin_polling.worker_activity "
                        "proving per-worker polling during foreground I/O"
                    )
                elif fg_min_start is not None and fg_max_end is not None:
                    seen_active_worker_ids: set[int] = set()
                    for w_idx, w_entry in enumerate(worker_activity):
                        if not isinstance(w_entry, Mapping):
                            chaos_failures.append(
                                f"{phase_ctx} admin_polling.worker_activity[{w_idx}]: expected mapping"
                            )
                            continue
                        wid_f = _finite_float(
                            w_entry.get("worker_id"),
                            f"{phase_ctx} admin_polling.worker_activity[{w_idx}].worker_id",
                            chaos_failures,
                        )
                        w_reqs = _finite_float(
                            w_entry.get("requests_completed"),
                            f"{phase_ctx} admin_polling.worker_activity[{w_idx}].requests_completed",
                            chaos_failures,
                        )
                        w_fg_reqs = _finite_float(
                            w_entry.get("foreground_requests_completed"),
                            f"{phase_ctx} admin_polling.worker_activity[{w_idx}].foreground_requests_completed",
                            chaos_failures,
                        )
                        if None in (wid_f, w_reqs, w_fg_reqs):
                            continue
                        assert wid_f is not None and w_reqs is not None and w_fg_reqs is not None
                        if int(w_reqs) <= 0 or int(w_fg_reqs) <= 0:
                            continue
                        w_first = _finite_float(
                            w_entry.get("first_start_secs"),
                            f"{phase_ctx} admin_polling.worker_activity[{w_idx}].first_start_secs",
                            chaos_failures,
                        )
                        w_last = _finite_float(
                            w_entry.get("last_end_secs"),
                            f"{phase_ctx} admin_polling.worker_activity[{w_idx}].last_end_secs",
                            chaos_failures,
                        )
                        if w_first is None or w_last is None or w_last < w_first:
                            continue
                        if w_first <= fg_max_end + 1e-6 and w_last >= fg_min_start - 1e-6:
                            seen_active_worker_ids.add(int(wid_f))
                    measured_fg_workers = len(seen_active_worker_ids)
                    admin_poll_min_concurrency = (
                        measured_fg_workers
                        if admin_poll_min_concurrency is None
                        else min(admin_poll_min_concurrency, measured_fg_workers)
                    )
                    if measured_fg_workers < CHAOS_MIN_ADMIN_POLL_CONCURRENCY:
                        chaos_failures.append(
                            f"{phase_ctx}: vacuous-chaos: only {measured_fg_workers} Admin polling worker(s) "
                            f"were active during foreground I/O (concurrency {measured_fg_workers} "
                            f"< required {CHAOS_MIN_ADMIN_POLL_CONCURRENCY})"
                        )

                wl_overlap = admin_poll.get("workload_overlap")
                if not isinstance(wl_overlap, Mapping):
                    chaos_failures.append(
                        f"{phase_ctx}: vacuous-chaos: missing admin_polling.workload_overlap "
                        "proving concurrent polling within each foreground workload window"
                    )
                else:
                    for _slot_idx, wl_ident, _slot_m, _ps, _pe in phase_fg_windows:
                        ov = wl_overlap.get(wl_ident)
                        if not isinstance(ov, Mapping):
                            chaos_failures.append(
                                f"{phase_ctx}: vacuous-chaos: admin_polling.workload_overlap missing {wl_ident!r}"
                            )
                            continue
                        ov_ws = _finite_float(
                            ov.get("window_start_secs"),
                            f"{phase_ctx} admin_polling.workload_overlap[{wl_ident}].window_start_secs",
                            chaos_failures,
                        )
                        ov_we = _finite_float(
                            ov.get("window_end_secs"),
                            f"{phase_ctx} admin_polling.workload_overlap[{wl_ident}].window_end_secs",
                            chaos_failures,
                        )
                        if (
                            ov_ws is None
                            or ov_we is None
                            or ov_we <= ov_ws
                            or abs(ov_ws - _ps) > 1e-3
                            or abs(ov_we - _pe) > 1e-3
                        ):
                            chaos_failures.append(
                                f"{phase_ctx}: vacuous-chaos: admin_polling.workload_overlap[{wl_ident}] "
                                f"window [{ov_ws!r}, {ov_we!r}] does not match workload benchmark phase bounds "
                                f"[{_ps:.3f}s, {_pe:.3f}s]"
                            )
                            continue
                        if ov.get("error_count") is not None:
                            ov_errs = _finite_float(
                                ov.get("error_count"),
                                f"{phase_ctx} admin_polling.workload_overlap[{wl_ident}].error_count",
                                chaos_failures,
                            )
                            if ov_errs is not None and int(ov_errs) > 0:
                                chaos_failures.append(
                                    f"{phase_ctx}: Admin snapshot polling recorded {int(ov_errs)} error(s) "
                                    f"during foreground workload {wl_ident!r}"
                                )
                        ov_reqs = _finite_float(
                            ov.get("requests_completed"),
                            f"{phase_ctx} admin_polling.workload_overlap[{wl_ident}].requests_completed",
                            chaos_failures,
                        )
                        ov_workers = _finite_float(
                            ov.get("active_workers"),
                            f"{phase_ctx} admin_polling.workload_overlap[{wl_ident}].active_workers",
                            chaos_failures,
                        )
                        ov_peak = _finite_float(
                            ov.get("peak_in_flight"),
                            f"{phase_ctx} admin_polling.workload_overlap[{wl_ident}].peak_in_flight",
                            chaos_failures,
                        )
                        if ov_reqs is not None and int(ov_reqs) <= 0:
                            chaos_failures.append(
                                f"{phase_ctx}: vacuous-chaos: 0 Admin snapshot polls completed during foreground workload {wl_ident!r}"
                            )
                        if ov_workers is not None:
                            w_cnt = int(ov_workers)
                            admin_poll_min_concurrency = (
                                w_cnt
                                if admin_poll_min_concurrency is None
                                else min(admin_poll_min_concurrency, w_cnt)
                            )
                            if w_cnt < CHAOS_MIN_ADMIN_POLL_CONCURRENCY:
                                chaos_failures.append(
                                    f"{phase_ctx}: vacuous-chaos: foreground workload {wl_ident!r} had only "
                                    f"{w_cnt} active Admin poller(s) (concurrency {w_cnt} < required "
                                    f"{CHAOS_MIN_ADMIN_POLL_CONCURRENCY})"
                                )
                        if ov_peak is not None:
                            p_cnt = int(ov_peak)
                            admin_poll_min_concurrency = (
                                p_cnt
                                if admin_poll_min_concurrency is None
                                else min(admin_poll_min_concurrency, p_cnt)
                            )
                            if p_cnt < CHAOS_MIN_ADMIN_POLL_CONCURRENCY:
                                chaos_failures.append(
                                    f"{phase_ctx}: vacuous-chaos: foreground workload {wl_ident!r} measured "
                                    f"peak_in_flight {p_cnt} < required {CHAOS_MIN_ADMIN_POLL_CONCURRENCY}-way "
                                    "concurrent Admin polling"
                                )
                        raw_20way = ov.get("concurrent_20way_intervals")
                        valid_20way: list[tuple[float, float]] = []
                        if not isinstance(raw_20way, list) or not raw_20way:
                            chaos_failures.append(
                                f"{phase_ctx}: vacuous-chaos: foreground workload {wl_ident!r} missing "
                                f"positive-duration concurrent_20way_intervals"
                            )
                        else:
                            for i_idx, iv in enumerate(raw_20way):
                                if not isinstance(iv, (list, tuple)) or len(iv) != 2:
                                    chaos_failures.append(
                                        f"{phase_ctx} admin_polling.workload_overlap[{wl_ident}]"
                                        f".concurrent_20way_intervals[{i_idx}]: expected [start, end] pair"
                                    )
                                    continue
                                p0 = _finite_float(
                                    iv[0],
                                    f"{phase_ctx} workload_overlap[{wl_ident}].concurrent_20way_intervals[{i_idx}][0]",
                                    chaos_failures,
                                )
                                p1 = _finite_float(
                                    iv[1],
                                    f"{phase_ctx} workload_overlap[{wl_ident}].concurrent_20way_intervals[{i_idx}][1]",
                                    chaos_failures,
                                )
                                if p0 is None or p1 is None:
                                    continue
                                if p1 <= p0 or p0 < _ps - 1e-3 or p1 > _pe + 1e-3:
                                    chaos_failures.append(
                                        f"{phase_ctx}: invalid concurrent_20way_intervals[{i_idx}]=[{p0}, {p1}] "
                                        f"outside [{_ps:.3f}s, {_pe:.3f}s]"
                                    )
                                    continue
                                valid_20way.append((p0, p1))
                            poll_20way_intervals_by_slot[_slot_idx] = valid_20way

                dangling_f = _finite_float(
                    admin_poll.get("dangling_threads", 0),
                    f"{phase_ctx} admin_polling.dangling_threads",
                    chaos_failures,
                )
                if dangling_f is not None and int(dangling_f) > 0:
                    chaos_failures.append(
                        f"{phase_ctx}: Admin snapshot polling left {int(dangling_f)} hung thread(s) alive after stop "
                        "(cannot rule out Mode A contamination)"
                    )
                elif admin_poll.get("stopped_cleanly") is False:
                    chaos_failures.append(
                        f"{phase_ctx}: Admin snapshot polling did not stop cleanly before the next phase"
                    )
                if admin_poll.get("max_stall_secs") is not None:
                    p_st = _finite_float(
                        admin_poll["max_stall_secs"],
                        f"{phase_ctx} admin_polling.max_stall_secs",
                        latency_stall_failures,
                    )
                    if p_st is not None and p_st > effective_max_stall:
                        latency_stall_failures.append(
                            f"{phase_ctx}: Admin snapshot polling stalled for {p_st:.2f}s > "
                            f"max_stall_secs {effective_max_stall:.2f}s"
                        )

            # 3) Concurrent active EC Heal / degraded-pool fault anti-vacuity (in-window, separate from recovery)
            heal_fault = heal_fault_map
            if not isinstance(heal_fault, Mapping):
                chaos_failures.append(
                    f"{phase_ctx}: vacuous-chaos: missing ec_heal_fault/degraded_pool_fault telemetry"
                )
            else:
                injected = heal_fault.get("fault_injected")
                if injected is not True:
                    chaos_failures.append(
                        f"{phase_ctx}: vacuous-chaos: degraded-pool fault was not injected (fault_injected={injected!r})"
                    )
                else:
                    ec_heal_fault_phases += 1
                deg_pools_f = _finite_float(
                    heal_fault.get("degraded_pools", 0), f"{phase_ctx} ec_heal_fault.degraded_pools", chaos_failures
                )
                deg_drives_f = _finite_float(
                    heal_fault.get("degraded_drives", 0), f"{phase_ctx} ec_heal_fault.degraded_drives", chaos_failures
                )
                if deg_pools_f is not None and deg_drives_f is not None:
                    if int(deg_pools_f) <= 0 and int(deg_drives_f) <= 0:
                        chaos_failures.append(
                            f"{phase_ctx}: vacuous-chaos: neither degraded_pools nor degraded_drives > 0 during fault"
                        )

                heal_err_f = _finite_float(
                    heal_fault.get("heal_errors"), f"{phase_ctx} ec_heal_fault.heal_errors", chaos_failures
                )
                if heal_err_f is not None and int(heal_err_f) > 0:
                    chaos_failures.append(
                        f"{phase_ctx}: EC Heal recorded {int(heal_err_f)} unrecoverable heal error(s)"
                    )

                raw_heal_win = heal_fault.get("heal_window_samples")
                qualified_overlap_slots: set[int] = set()
                qualified_overlap_methods: set[str] = set()
                if not isinstance(raw_heal_win, list) or len(raw_heal_win) < 2:
                    chaos_failures.append(
                        f"{phase_ctx}: vacuous-chaos: missing timestamped ec_heal_fault.heal_window_samples "
                        "proving active EC Heal during foreground I/O (pre-recovery)"
                    )
                elif phase_fg_windows:
                    heal_by_slot: dict[int, list[tuple[float, float, int, bool]]] = {
                        slot_idx: [] for slot_idx, _, _, _, _ in phase_fg_windows
                    }
                    prev_heal_ts: float | None = None
                    prev_healed_items: int | None = None
                    for h_idx, h_pt in enumerate(raw_heal_win):
                        if not isinstance(h_pt, Mapping):
                            chaos_failures.append(
                                f"{phase_ctx} ec_heal_fault.heal_window_samples[{h_idx}]: expected mapping"
                            )
                            continue
                        h_end = _finite_float(
                            h_pt.get("sampled_at_secs"),
                            f"{phase_ctx} ec_heal_fault.heal_window_samples[{h_idx}].sampled_at_secs",
                            chaos_failures,
                        )
                        h_start = (
                            _finite_float(
                                h_pt.get("sampled_start_secs"),
                                f"{phase_ctx} ec_heal_fault.heal_window_samples[{h_idx}].sampled_start_secs",
                                chaos_failures,
                            )
                            if h_pt.get("sampled_start_secs") is not None
                            else h_end
                        )
                        h_items = _finite_float(
                            h_pt.get("healed_items"),
                            f"{phase_ctx} ec_heal_fault.heal_window_samples[{h_idx}].healed_items",
                            chaos_failures,
                        )
                        h_errs = _finite_float(
                            h_pt.get("heal_errors"),
                            f"{phase_ctx} ec_heal_fault.heal_window_samples[{h_idx}].heal_errors",
                            chaos_failures,
                        )
                        h_deg_pools = _finite_float(
                            h_pt.get("degraded_pools"),
                            f"{phase_ctx} ec_heal_fault.heal_window_samples[{h_idx}].degraded_pools",
                            chaos_failures,
                        )
                        h_deg_drives = _finite_float(
                            h_pt.get("degraded_drives"),
                            f"{phase_ctx} ec_heal_fault.heal_window_samples[{h_idx}].degraded_drives",
                            chaos_failures,
                        )
                        if None in (h_start, h_end, h_items, h_errs, h_deg_pools, h_deg_drives):
                            continue
                        assert (
                            h_start is not None
                            and h_end is not None
                            and h_items is not None
                            and h_errs is not None
                            and h_deg_pools is not None
                            and h_deg_drives is not None
                        )
                        if h_end < h_start:
                            chaos_failures.append(
                                f"{phase_ctx} ec_heal_fault.heal_window_samples[{h_idx}]: "
                                "sampled_at_secs < sampled_start_secs"
                            )
                            continue
                        if prev_heal_ts is not None and h_end < prev_heal_ts:
                            chaos_failures.append(
                                f"{phase_ctx} ec_heal_fault.heal_window_samples[{h_idx}]: non-monotonic sampled_at_secs"
                            )
                        prev_heal_ts = h_end
                        if prev_healed_items is not None and int(h_items) < prev_healed_items:
                            chaos_failures.append(
                                f"{phase_ctx}: EC heal healed_items regressed ({prev_healed_items} -> {int(h_items)})"
                            )
                        prev_healed_items = int(h_items)
                        if int(h_errs) > 0:
                            chaos_failures.append(
                                f"{phase_ctx}: EC Heal recorded {int(h_errs)} unrecoverable heal error(s)"
                            )
                        if fault_injected_at_secs is not None and h_start + 1e-6 < fault_injected_at_secs:
                            continue
                        if recovery_started_secs is not None and h_end - 1e-6 > recovery_started_secs:
                            continue
                        # Preserve workload identity binding, match strictly within measured benchmark windows,
                        # and require current pool/drive degradation on every foreground heal sample.
                        tagged_wid = str(h_pt.get("workload_id") or "").strip()
                        tagged_method = (
                            _canonical_foreground_method(h_pt.get("method")) if h_pt.get("method") is not None else ""
                        )
                        target_slot: tuple[int, str, str, float, float] | None = None
                        if tagged_wid:
                            if phase_ident_counts.get(tagged_wid, 0) > 1:
                                chaos_failures.append(
                                    f"{phase_ctx} ec_heal_fault.heal_window_samples[{h_idx}]: "
                                    f"ambiguous duplicate workload_id {tagged_wid!r}"
                                )
                                continue
                            cand_slot = slot_by_wid.get(tagged_wid)
                            if cand_slot is None:
                                chaos_failures.append(
                                    f"{phase_ctx} ec_heal_fault.heal_window_samples[{h_idx}]: "
                                    f"unknown workload_id {tagged_wid!r}"
                                )
                                continue
                            if tagged_method and tagged_method != cand_slot[2]:
                                chaos_failures.append(
                                    f"{phase_ctx} ec_heal_fault.heal_window_samples[{h_idx}]: "
                                    f"method {tagged_method!r} does not match workload {tagged_wid!r} ({cand_slot[2]!r})"
                                )
                                continue
                            if cand_slot[3] - 1e-6 <= h_start and h_end <= cand_slot[4] + 1e-6:
                                target_slot = cand_slot
                        else:
                            candidates = [
                                (slot_idx, wid, slot_m, ws, we)
                                for slot_idx, wid, slot_m, ws, we in phase_fg_windows
                                if (not tagged_method or tagged_method == slot_m)
                                and ws - 1e-6 <= h_start
                                and h_end <= we + 1e-6
                            ]
                            if len(candidates) > 1:
                                chaos_failures.append(
                                    f"{phase_ctx} ec_heal_fault.heal_window_samples[{h_idx}]: untagged sample "
                                    f"[{h_start:.3f}s, {h_end:.3f}s] overlaps multiple workload windows; "
                                    "bind via explicit workload_id"
                                )
                                continue
                            if len(candidates) == 1:
                                target_slot = candidates[0]
                        if target_slot is not None:
                            if int(h_deg_pools) <= 0 and int(h_deg_drives) <= 0:
                                chaos_failures.append(
                                    f"{phase_ctx} ec_heal_fault.heal_window_samples[{h_idx}]: "
                                    "foreground heal sample reported neither degraded_pools nor degraded_drives > 0"
                                )
                            else:
                                heal_by_slot[target_slot[0]].append(
                                    (h_start, h_end, int(h_items), bool(h_pt.get("discontinuity_before")))
                                )
                    phase_heal_delta = 0
                    for slot_idx, wid, slot_m, _ws, _we in phase_fg_windows:
                        h_pts = heal_by_slot[slot_idx]
                        if len(h_pts) < 2:
                            chaos_failures.append(
                                f"{phase_ctx}: vacuous-chaos: foreground workload {wid!r} lacked >= 2 degraded "
                                "in-benchmark heal_window_samples (inter-workload and setup/teardown gaps excluded)"
                            )
                            continue
                        wl_heal_d = h_pts[-1][2] - h_pts[0][2]
                        if wl_heal_d <= 0:
                            chaos_failures.append(
                                f"{phase_ctx}: vacuous-chaos: active EC Heal healed 0 items during degraded-pool fault "
                                f"within foreground workload {wid!r}"
                            )
                            continue
                        heal_adv_intervals = [
                            (p_a[0], p_b[1])
                            for p_a, p_b in zip(h_pts, h_pts[1:])
                            if not p_b[3] and p_b[2] > p_a[2] and p_b[1] > p_a[0]
                        ]
                        if not heal_adv_intervals:
                            chaos_failures.append(
                                f"{phase_ctx}: vacuous-chaos: foreground workload {wid!r} lacked a positive-duration "
                                "degraded EC Heal advancing interval"
                            )
                            continue
                        phase_heal_delta += wl_heal_d
                        scan_adv_intervals = scan_adv_intervals_by_slot.get(slot_idx) or []
                        poll_20way_intervals = poll_20way_intervals_by_slot.get(slot_idx) or []
                        if not _has_three_way_overlap(scan_adv_intervals, heal_adv_intervals, poll_20way_intervals):
                            chaos_failures.append(
                                f"{phase_ctx}: vacuous-chaos: 20-way Admin polling, advancing Scanner and degraded EC Heal "
                                f"intervals did not overlap within foreground workload {wid!r}"
                            )
                        else:
                            qualified_overlap_slots.add(slot_idx)
                            qualified_overlap_methods.add(slot_m)
                    ec_heal_total_healed_delta += phase_heal_delta

                missing_overlap_methods = [
                    m for m in CHAOS_REQUIRED_FOREGROUND_METHODS if m not in qualified_overlap_methods
                ]
                if missing_overlap_methods or len(qualified_overlap_slots) < len(phase_workloads):
                    if missing_overlap_methods:
                        chaos_failures.append(
                            f"{phase_ctx}: vacuous-chaos: missing overlapping advancing Scanner and degraded EC Heal "
                            f"evidence for required Mode B workload(s): {', '.join(missing_overlap_methods)}"
                        )

                if heal_fault.get("fault_recovered") is not True:
                    chaos_failures.append(
                        f"{phase_ctx}: degraded-pool fault was not confirmed recovered (fault_recovered={heal_fault.get('fault_recovered')!r})"
                    )

    # Check foreground stall ceiling globally across observed phases
    mode_b_stall_observed = mode_b_phase_count > 0 and all_mode_b_stall_complete
    if mode_b_phase_count > 0 and any_stall_signal_observed and max_observed_stall_secs > effective_max_stall:
        latency_stall_failures.append(
            f"foreground I/O stalled for {max_observed_stall_secs:.2f}s > max_stall_secs {effective_max_stall:.2f}s"
        )

    # Verify all 4 foreground S3 operations (PUT, GET, HEAD, LIST) were measured in both modes
    for req_mode in ("A", "B"):
        missing_methods = [m for m in CHAOS_REQUIRED_FOREGROUND_METHODS if m not in methods_seen_by_mode[req_mode]]
        if missing_methods:
            throughput_failures.append(
                f"Mode {req_mode} missing required foreground S3 workload(s): {', '.join(missing_methods)}"
            )

    # Verify identical method/size workload matrix across every phase of each A-B-B-A group.
    for grp_id in sorted(group_phase_keys):
        grp_rows = group_phase_keys[grp_id]
        if grp_rows:
            ref_ph_id, _ref_mode, ref_keys = grp_rows[0]
            for ph_id, ph_mode, ph_keys in grp_rows[1:]:
                if ph_keys != ref_keys:
                    throughput_failures.append(
                        f"group={grp_id}: inconsistent method/size workload matrix across ABBA phases "
                        f"(phase {ref_ph_id}={sorted(ref_keys)} vs Mode {ph_mode} phase {ph_id}={sorted(ph_keys)})"
                    )

    all_keys = sorted(set(by_mode_workloads["A"]) | set(by_mode_workloads["B"]))
    if not all_keys:
        throughput_failures.append("no foreground workload measurements recorded across chaos-degraded ABBA phases")

    comparisons: dict[str, dict[str, Any]] = {}
    mode_b_summary: dict[str, dict[str, Any]] = {}
    for key in all_keys:
        rows_a = by_mode_workloads["A"].get(key, [])
        rows_b = by_mode_workloads["B"].get(key, [])
        if not rows_a or not rows_b:
            throughput_failures.append(
                f"workload {key} missing measurements in baseline or chaos-degraded mode (A={len(rows_a)}, B={len(rows_b)})"
            )
            continue
        key_method = key.split(":", 1)[0]

        def _agg(rows: Sequence[Mapping[str, Any]], m_name: str = key_method) -> dict[str, float]:
            n = float(len(rows))
            return {
                "throughput": sum(_chaos_foreground_throughput_value(r, m_name, [], key) or 0.0 for r in rows) / n,
                "ops_per_sec": sum(float(r.get("ops_per_sec", 0.0)) for r in rows) / n,
                "p50_ms": sum(float(r["latency_ms"]["p50"]) for r in rows) / n,
                "p90_ms": sum(float(r["latency_ms"]["p90"]) for r in rows) / n,
                "p95_ms": sum(float(r["latency_ms"]["p95"]) for r in rows) / n,
                "p99_ms": sum(float(r["latency_ms"]["p99"]) for r in rows) / n,
                "p999_ms": sum(float(r["latency_ms"]["p999"]) for r in rows) / n,
            }

        agg_a, agg_b = _agg(rows_a), _agg(rows_b)
        mode_b_summary[key] = agg_b
        if agg_a["throughput"] <= 0 or agg_a["p99_ms"] <= 0 or agg_a["p999_ms"] <= 0:
            throughput_failures.append(f"Mode A baseline for {key} has non-positive throughput or latency")
            continue

        tput_ratio = agg_b["throughput"] / agg_a["throughput"]
        p95_ratio = agg_b["p95_ms"] / agg_a["p95_ms"] if agg_a["p95_ms"] > 0 else 1.0
        p99_ratio = agg_b["p99_ms"] / agg_a["p99_ms"]
        p999_ratio = agg_b["p999_ms"] / agg_a["p999_ms"]

        if tput_ratio < limits.min_tput_ratio_c_over_a:
            throughput_failures.append(
                f"{key}: chaos-degraded/baseline throughput ratio {tput_ratio:.3f} < "
                f"{limits.min_tput_ratio_c_over_a:.2f} (hard gate)"
            )
        elif tput_ratio < limits.warn_tput_ratio_c_over_a:
            warnings.append(
                f"{key}: chaos-degraded/baseline throughput ratio {tput_ratio:.3f} below warning threshold "
                f"{limits.warn_tput_ratio_c_over_a:.2f}"
            )
        if p95_ratio > max_p95:
            latency_stall_failures.append(
                f"{key}: chaos-degraded/baseline P95 ratio {p95_ratio:.3f}x > {max_p95:.2f}x ({media_norm})"
            )
        if p99_ratio > max_p99:
            latency_stall_failures.append(
                f"{key}: chaos-degraded/baseline P99 ratio {p99_ratio:.3f}x > {max_p99:.2f}x ({media_norm})"
            )
        if p999_ratio > max_p999:
            latency_stall_failures.append(
                f"{key}: chaos-degraded/baseline P99.9 ratio {p999_ratio:.3f}x > {max_p999:.2f}x ({media_norm})"
            )

        comparisons[key] = {
            "mode_a": agg_a,
            "mode_b": agg_b,
            "ratios": {
                "tput_b_over_a": tput_ratio,
                "p95_b_over_a": p95_ratio,
                "p99_b_over_a": p99_ratio,
                "p999_b_over_a": p999_ratio,
            },
        }

    if mode_b_phase_count == 0:
        chaos_failures.append("vacuous-chaos: zero Mode B chaos-degraded phases observed")

    historical_report = None
    if historical_baseline is not None:
        resolved_base, base_route_failures, base_status = resolve_historical_baseline(
            historical_baseline,
            case_id="perf.chaos-degraded-foreground-abba",
            environment_profile=environment_profile,
            media=media_norm,
        )
        if base_route_failures:
            throughput_failures.extend(base_route_failures)
            historical_report = {
                "status": base_status,
                "passed": False,
                "failures": list(base_route_failures),
                "comparisons": {},
            }
        elif resolved_base is None:
            historical_report = {
                "status": base_status,
                "passed": True,
                "failures": [],
                "comparisons": {},
            }
        else:
            historical_report = compare_historical_baseline(
                mode_b_summary,
                resolved_base,
                max_tput_drop=limits.max_historical_tput_drop,
                max_p99_ratio=limits.max_historical_p99_ratio,
                mode_label="Mode B",
            )
            historical_report["status"] = base_status
            throughput_failures.extend(historical_report["failures"])

    all_failures = throughput_failures + latency_stall_failures + chaos_failures
    return {
        "gate": "perf.chaos-degraded-foreground-abba",
        "media": media_norm,
        "thresholds": {**limits.to_dict(), "effective_max_stall_secs": effective_max_stall},
        "passed": not all_failures,
        "warnings": warnings,
        "failures": all_failures,
        "assertion_groups": {
            "throughput_and_errors": {"passed": not throughput_failures, "failures": throughput_failures},
            "tail_latency_and_stalls": {"passed": not latency_stall_failures, "failures": latency_stall_failures},
            "concurrent_chaos_anti_vacuity": {"passed": not chaos_failures, "failures": chaos_failures},
        },
        "comparisons": comparisons,
        "stall_summary": {
            "max_observed_stall_secs": max_observed_stall_secs,
            "max_stall_secs_limit": effective_max_stall,
            "stall_telemetry_present": mode_b_stall_observed,
        },
        "chaos_anti_vacuity": {
            "passed": not chaos_failures,
            "mode_b_phases": mode_b_phase_count,
            "scanner_objects_scanned_delta": scanner_objects_delta_total,
            "scanner_active_ops_delta": scanner_active_ops_total,
            "admin_poll_min_concurrency": admin_poll_min_concurrency,
            "admin_poll_requests_completed": admin_poll_total_requests,
            "admin_poll_error_count": admin_poll_total_errors,
            "ec_heal_fault_phases": ec_heal_fault_phases,
            "ec_heal_healed_items_delta": ec_heal_total_healed_delta,
        },
        "disk_io_budgets": scanner_disk_checks,
        "historical_comparison": historical_report,
    }
