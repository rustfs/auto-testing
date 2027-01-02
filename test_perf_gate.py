#!/usr/bin/env python3
"""Unit tests for the scanner performance impact, speed-budget, and soak gate suite."""

from __future__ import annotations

import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.perf_gate.gates import (
    SPEED_PROFILES,
    PerfGateThresholds,
    abba_schedule,
    chaos_abba_schedule,
    compare_historical_baseline,
    evaluate_abba_matrix,
    evaluate_chaos_degraded_foreground_abba,
    evaluate_extended_perf_budgets,
    evaluate_soak_stability,
    evaluate_speed_budget_compliance,
    linear_regression_slope,
    resolve_historical_baseline,
)
from scripts.perf_gate.report import ALL_PERF_CASES, PERF_CASES, PLANNED_PERF_CASES
from scripts.perf_gate.runner import AdminSnapshotPoller, LivePerfGateDriver, main as perf_runner_main
from scripts.perf_gate.telemetry import (
    SCANNER_WORK_SOURCES,
    TelemetryCollector,
    compute_diskstats_delta,
    compute_net_dev_delta,
    compute_process_delta,
    parse_datausageinfo,
    parse_proc_diskstats,
    parse_proc_io,
    parse_proc_net_dev,
    parse_proc_stat,
    parse_proc_status,
    parse_prometheus_text,
    parse_scanner_status,
)
from scripts.perf_gate.warp_runner import (
    WORKLOAD_PROFILES,
    _extract_sample_duration_ms,
    _extract_sample_ttfb_ms,
    build_deep_namespace_seed_plan,
    build_warp_command,
    compute_percentiles,
    load_warp_samples_file,
    parse_duration_ms,
    parse_size_bytes,
    parse_warp_csv_samples,
    parse_warp_json_samples,
    parse_warp_summary_json,
    parse_warp_text_report,
    run_warp_workload,
)
from scripts.validation_report import validate_results


def _scanner_status_fixture(
    *,
    multiplier: int = 1,
    zero_source: str | None = None,
    sleep_events: int = 15,
    wait_events: int = 12,
    disk_iops_obs: float = 40.0,
    disk_iops_lim: float = 50.0,
    disk_bps_obs: float = 20_000_000.0,
    disk_bps_lim: float = 25_000_000.0,
    wait_ratio: float = 0.08,
    sleep_ratio: float = 0.12,
) -> dict:
    sources = {}
    for src in SCANNER_WORK_SOURCES:
        if src == zero_source:
            sources[src] = {"checked": 0, "queued": 0, "executed": 0, "failed": 0, "skipped": 0, "missed": 0}
        else:
            sources[src] = {
                "checked": 100 * multiplier,
                "queued": 25 * multiplier,
                "executed": 25 * multiplier,
                "failed": 0,
                "skipped": 0,
                "missed": 0,
            }
    return {
        "scanner_cycle": 5 * multiplier,
        "leader_epoch": 1,
        "last_cycle_duration_seconds": 12.5,
        "objects_scanned": 600 * multiplier if zero_source is None else 500 * multiplier,
        "work_sources": sources,
        "pacing_pressure": {
            "throttle_sleep_events": sleep_events,
            "disk_io_budget_wait_events": wait_events,
            "yield_events": 10,
            "last_cycle_throttle_sleep_ratio": sleep_ratio,
            "last_cycle_disk_io_budget_wait_ratio": wait_ratio,
            "concurrency": 4,
        },
        "disk_io_budget": [
            {
                "disk": "nvme0n1",
                "media": "flash",
                "iops_limit": disk_iops_lim,
                "bytes_per_sec_limit": disk_bps_lim,
                "charged_ops": 1200,
                "charged_bytes": 600_000_000,
                "wait_events": wait_events,
                "wait_seconds": 1.2,
                "observed_iops": disk_iops_obs,
                "observed_bytes_per_sec": disk_bps_obs,
            }
        ],
    }


def _workload_entry(
    method: str,
    size: str,
    *,
    tput: float,
    ops: float,
    p95: float,
    p99: float,
    p999: float,
    errors: int = 0,
) -> dict:
    return {
        "method": method,
        "object_size": size,
        "concurrency": 64,
        "sample_count": 1000,
        "error_count": errors,
        "http_503_count": 0,
        "error_rate": errors / 1000.0,
        "throughput_mib_s": tput,
        "ops_per_sec": ops,
        "latency_ms": {
            "avg": p95 * 0.5,
            "min": 0.5,
            "p50": p95 * 0.45,
            "p90": p95 * 0.85,
            "p95": p95,
            "p99": p99,
            "p999": p999,
            "max": p999 * 1.1,
        },
    }


def _healthy_abba_phases(
    *,
    groups: int = 2,
    c_tput_scale: float = 0.96,
    c_p99_scale: float = 1.08,
    c_p999_scale: float = 1.15,
    b_tput_scale: float = 0.99,
    b_p99_scale: float = 1.02,
    zero_source: str | None = None,
    c_sleep_events: int = 15,
    c_wait_events: int = 12,
    c_cpu_pct: float = 36.0,
    c_rss_mib: float = 1350.0,
    c_disk_iops_obs: float = 42.0,
) -> list[dict]:
    phases = []
    for spec in abba_schedule(groups):
        mode = spec["mode"]
        if mode == "A":
            ts, ps, p999s, cpu, rss = 1.0, 1.0, 1.0, 30.0, 1024.0
        elif mode == "B":
            ts, ps, p999s, cpu, rss = b_tput_scale, b_p99_scale, 1.04, 31.5, 1080.0
        else:
            ts, ps, p999s, cpu, rss = c_tput_scale, c_p99_scale, c_p999_scale, c_cpu_pct, c_rss_mib

        workloads = [
            _workload_entry("put", "4KiB", tput=120.0 * ts, ops=30000.0 * ts, p95=4.0 * ps, p99=6.0 * ps, p999=10.0 * p999s),
            _workload_entry("get", "256KiB", tput=850.0 * ts, ops=3400.0 * ts, p95=8.0 * ps, p99=12.0 * ps, p999=18.0 * p999s),
            _workload_entry("mixed", "4MiB", tput=920.0 * ts, ops=230.0 * ts, p95=20.0 * ps, p99=30.0 * ps, p999=45.0 * p999s),
            _workload_entry("list", "4KiB", tput=0.0, ops=1500.0 * ts, p95=5.0 * ps, p99=8.0 * ps, p999=12.0 * p999s),
        ]
        phase = {
            **spec,
            "workloads": workloads,
            "host_telemetry": {"cpu_pct_of_host": cpu, "rss_mib": rss},
        }
        if mode == "C":
            phase["scanner_status_before"] = _scanner_status_fixture(
                multiplier=1, sleep_events=0, wait_events=0, disk_iops_obs=c_disk_iops_obs
            )
            phase["scanner_status_after"] = _scanner_status_fixture(
                multiplier=2,
                zero_source=zero_source,
                sleep_events=c_sleep_events,
                wait_events=c_wait_events,
                disk_iops_obs=c_disk_iops_obs,
            )
        phases.append(phase)
    return phases


def _healthy_speed_runs() -> list[dict]:
    rates = {
        "slowest": 250.0,
        "slow": 600.0,
        "default": 1400.0,
        "fast": 2800.0,
        "fastest": 5200.0,
    }
    runs = []
    for speed in SPEED_PROFILES:
        runs.append(
            {
                "speed": speed,
                "scan_objects_per_sec": rates[speed],
                "foreground_p99_ratio": 1.06 if speed in {"slow", "default"} else 1.12,
                "scanner_status": _scanner_status_fixture(
                    disk_iops_obs=45.0,
                    disk_iops_lim=50.0,
                    wait_ratio=0.05 if speed in {"slow", "default"} else 0.01,
                    sleep_ratio=0.10 if speed in {"slow", "default"} else 0.0,
                ),
                "diskstats_delta": {"nvme0n1": {"total_iops": 120.0}},
            }
        )
    return runs


def _healthy_soak_data(
    *,
    rss_slope_per_hour: float = 0.25,
    certified: bool = True,
    zero_source: str | None = None,
    duration_hours: float = 6.0,
) -> dict:
    samples = []
    for idx in range(12):
        hour = idx * (duration_hours / 11.0)
        samples.append(
            {
                "elapsed_hours": hour,
                "nodes": {
                    "vm000": {"rss_mib": 1024.0 + rss_slope_per_hour * hour, "fd_count": 320 + (idx % 4)},
                    "vm001": {"rss_mib": 1030.0 + rss_slope_per_hour * hour, "fd_count": 318 + (idx % 3)},
                },
                "cycle_duration_seconds": 14.0 + (idx % 3) * 0.2,
                "p99_ms": 11.5 + (idx % 2) * 0.2,
                "p999_ms": 18.0 + (idx % 2) * 0.3,
                "foreground_errors": 0,
                "queues": {"mrf_depth": 5, "ilm_depth": 12, "replication_depth": 8},
            }
        )
    return {
        "samples": samples,
        "scanner_status_before": _scanner_status_fixture(multiplier=1),
        "scanner_status_after": _scanner_status_fixture(multiplier=5, zero_source=zero_source),
        "final_datausageinfo": {
            "scanner_cycle": 120,
            "scanner_epoch": 1,
            "usage_snapshot_complete": True,
            "usage_snapshot_converged": True,
            "buckets_usage": {
                "soak-bucket-a": {
                    "objects_count": 50000,
                    "versions_count": 65000,
                    "delete_markers_count": 1200,
                    "size": 50000 * 4096,
                    "usage_value_state": "certified" if certified else "carried",
                }
            },
        },
        "cleanup": {"status": "PASS"},
    }


def _healthy_chaos_degraded_phases(
    *,
    groups: int = 2,
    b_tput_scale: float = 0.96,
    b_p99_scale: float = 1.09,
    b_p999_scale: float = 1.15,
    b_errors: int = 0,
    b_http_503: int = 0,
    b_stall_secs: float = 0.8,
    omit_method: str | None = None,
    admin_concurrency: int = 20,
    admin_requests: int = 400,
    admin_errors: int = 0,
    scanner_multiplier_after: int = 2,
    fault_injected: bool = True,
    degraded_pools: int = 1,
    healed_items_delta: int = 48,
    heal_errors: int = 0,
    fault_recovered: bool = True,
    include_stall_telemetry: bool = True,
) -> list[dict]:
    phases = []
    for spec in chaos_abba_schedule(groups):
        mode = spec["mode"]
        ts = 1.0 if mode == "A" else b_tput_scale
        ps = 1.0 if mode == "A" else b_p99_scale
        p999s = 1.0 if mode == "A" else b_p999_scale
        errs = 0 if mode == "A" else b_errors
        wls = []
        phase_progress: list[dict] = []
        for idx, (method, size, tput, ops, p95, p99, p999) in enumerate(
            (
                ("put", "4KiB", 120.0, 30000.0, 4.0, 6.0, 10.0),
                ("get", "256KiB", 850.0, 3400.0, 8.0, 12.0, 18.0),
                ("head", "4KiB", 0.0, 42000.0, 2.0, 3.0, 5.0),
                ("list", "4KiB", 0.0, 1500.0, 5.0, 8.0, 12.0),
            )
        ):
            if method == omit_method:
                continue
            wl_id = f"g{spec['group']}-p{spec['phase']}-{mode.lower()}-{method}-{size}"
            win_start = float(idx * 6)
            win_end = win_start + 6.0
            entry = _workload_entry(
                method,
                size,
                tput=tput * ts,
                ops=ops * ts,
                p95=p95 * ps,
                p99=p99 * ps,
                p999=p999 * p999s,
                errors=errs if method == "put" else 0,
            )
            entry["workload_id"] = wl_id
            entry["duration_seconds"] = 6.0
            entry["window_start_secs"] = win_start
            entry["window_end_secs"] = win_end
            if mode == "B" and method == "get":
                entry["http_503_count"] = b_http_503
            if include_stall_telemetry:
                entry["max_stall_secs"] = 0.2 if mode == "A" else b_stall_secs
                entry["observed_window_start_secs"] = win_start
                entry["observed_window_end_secs"] = win_end
                entry["observed_span_secs"] = win_end - win_start
                for step in range(4):
                    phase_progress.append(
                        {
                            "workload_id": wl_id,
                            "method": method,
                            "object_size": size,
                            "elapsed_secs": win_start + float(step * 2),
                            "completed_ops": (step + 1) * 200,
                        }
                    )
            wls.append(entry)

        phase: dict = {**spec, "workloads": wls}
        if include_stall_telemetry:
            phase["foreground_stall_secs"] = 0.2 if mode == "A" else b_stall_secs
            phase["progress_samples"] = phase_progress
        if mode == "B":
            fg_end = float(max(1, len(wls)) * 6)
            st_before = _scanner_status_fixture(multiplier=1)
            st_after = _scanner_status_fixture(multiplier=scanner_multiplier_after)
            before_ops = sum(
                st_before["work_sources"][s]["queued"] + st_before["work_sources"][s]["executed"]
                for s in SCANNER_WORK_SOURCES
            )
            after_ops = sum(
                st_after["work_sources"][s]["queued"] + st_after["work_sources"][s]["executed"]
                for s in SCANNER_WORK_SOURCES
            )
            phase["scanner_status_before"] = st_before
            phase["scanner_status_after"] = st_after
            scan_obj_span = st_after["objects_scanned"] - st_before["objects_scanned"]
            scan_ops_span = after_ops - before_ops
            n_wls = max(1, len(wls))
            scanner_win_pts: list[dict] = []
            heal_win_pts: list[dict] = []
            for w_idx, wl in enumerate(wls):
                ws = float(wl["window_start_secs"])
                we = float(wl["window_end_secs"])
                f0 = w_idx / float(n_wls)
                f1 = (w_idx + 1) / float(n_wls)
                scanner_win_pts.append(
                    {
                        "workload_id": wl["workload_id"],
                        "sampled_start_secs": ws + 0.1,
                        "sampled_at_secs": ws + 0.2,
                        "stage": "foreground_workload",
                        "objects_scanned": st_before["objects_scanned"] + int(round(scan_obj_span * f0)),
                        "active_ops": before_ops + int(round(scan_ops_span * f0)),
                    }
                )
                scanner_win_pts.append(
                    {
                        "workload_id": wl["workload_id"],
                        "sampled_start_secs": we - 0.2,
                        "sampled_at_secs": we - 0.1,
                        "stage": "foreground_workload",
                        "objects_scanned": st_before["objects_scanned"] + int(round(scan_obj_span * f1)),
                        "active_ops": before_ops + int(round(scan_ops_span * f1)),
                    }
                )
                heal_win_pts.append(
                    {
                        "workload_id": wl["workload_id"],
                        "sampled_start_secs": ws + 0.1,
                        "sampled_at_secs": ws + 0.2,
                        "stage": "foreground_workload",
                        "healed_items": 100 + int(round(healed_items_delta * f0)),
                        "heal_errors": 0,
                        "degraded_pools": degraded_pools,
                        "degraded_drives": 1 if degraded_pools > 0 else 0,
                    }
                )
                heal_win_pts.append(
                    {
                        "workload_id": wl["workload_id"],
                        "sampled_start_secs": we - 0.2,
                        "sampled_at_secs": we - 0.1,
                        "stage": "foreground_workload",
                        "healed_items": 100 + int(round(healed_items_delta * f1)),
                        "heal_errors": heal_errors if w_idx == n_wls - 1 else 0,
                        "degraded_pools": degraded_pools,
                        "degraded_drives": 1 if degraded_pools > 0 else 0,
                    }
                )
            phase["scanner_window_samples"] = scanner_win_pts
            per_worker_reqs = (admin_requests // max(1, admin_concurrency)) if admin_requests > 0 else 0
            extra_reqs = (admin_requests % max(1, admin_concurrency)) if admin_requests > 0 else 0
            worker_activity = [
                {
                    "worker_id": wid,
                    "requests_completed": per_worker_reqs + (1 if wid < extra_reqs else 0),
                    "foreground_requests_completed": per_worker_reqs + (1 if wid < extra_reqs else 0),
                    "error_count": admin_errors if wid == 0 else 0,
                    "first_start_secs": 0.05,
                    "last_end_secs": fg_end - 0.05,
                }
                for wid in range(max(0, admin_concurrency))
            ]
            active_w = sum(1 for row in worker_activity if row["foreground_requests_completed"] > 0)
            per_wl_reqs = max(1, admin_requests // max(1, len(wls))) if admin_requests > 0 else 0
            workload_overlap = {
                wl["workload_id"]: {
                    "window_start_secs": wl["window_start_secs"],
                    "window_end_secs": wl["window_end_secs"],
                    "requests_completed": per_wl_reqs,
                    "error_count": 0,
                    "active_workers": active_w,
                    "peak_in_flight": active_w,
                    "concurrent_20way_intervals": (
                        [[float(wl["window_start_secs"]) + 0.05, float(wl["window_end_secs"]) - 0.05]]
                        if active_w >= 20 and per_wl_reqs > 0
                        else []
                    ),
                }
                for wl in wls
            }
            phase["admin_polling"] = {
                "concurrency": admin_concurrency,
                "configured_concurrency": admin_concurrency,
                "active_workers": active_w,
                "foreground_active_workers": active_w,
                "peak_in_flight": active_w,
                "requests_completed": admin_requests,
                "foreground_requests_completed": admin_requests,
                "error_count": admin_errors,
                "max_stall_secs": 0.4,
                "worker_activity": worker_activity,
                "workload_overlap": workload_overlap,
            }
            phase["ec_heal_fault"] = {
                "fault_injected": fault_injected,
                "fault_injected_at_secs": 0.0,
                "degraded_pools": degraded_pools,
                "degraded_drives": 1 if degraded_pools > 0 else 0,
                "healed_items_before": 100,
                "healed_items_after": 100 + healed_items_delta,
                "healed_items_delta": healed_items_delta,
                "heal_errors": heal_errors,
                "heal_window_samples": heal_win_pts,
                "recovery_started_secs": fg_end,
                "fault_recovered": fault_recovered,
            }
        phases.append(phase)
    return phases


class WarpRunnerTests(unittest.TestCase):
    def test_get_rate_and_latency_use_only_the_measured_window(self) -> None:
        phases = _healthy_chaos_degraded_phases(groups=1)
        for phase in phases:
            wl = phase["workloads"][1]
            count = 60 if phase["mode"] == "A" else 30
            rows = [
                {"timestamp_s": 6.0 + (i + 0.5) * 6 / count, "duration_ms": 2, "bytes": 262144}
                for i in range(count)
            ]
            if phase["mode"] == "B":
                rows += [{"timestamp_s": 3.05 + i / 10, "duration_ms": 987, "bytes": 262144} for i in range(30)]
                rows.append({"timestamp_s": 12.5, "duration_ms": 999, "http_status": 503})
            raw = {"run_start_s": 6, "run_end_s": 12, "operations": rows}
            result = parse_warp_json_samples(json.dumps(raw), method="get", object_size="256KiB")
            self.assertEqual(result["sample_count"], count)
            self.assertEqual(result["latency_ms"]["p99"], 2)
            self.assertEqual(result["http_503_count"], 0)
            self.assertAlmostEqual(result["max_stall_secs"], 6 / count)
            phase["workloads"][1] = {**result, "workload_id": wl["workload_id"]}
            phase["progress_samples"] = [pt for pt in phase["progress_samples"] if pt["method"] != "get"]
        ev = evaluate_chaos_degraded_foreground_abba(phases)
        self.assertEqual(ev["comparisons"]["get:256KiB"]["ratios"]["tput_b_over_a"], 0.5)
        self.assertFalse(ev["passed"])
        with self.assertRaises(ValueError):
            parse_warp_csv_samples(
                "timestamp_s,duration_ms,bytes\n1,2,4096\n", method="put", object_size="4KiB",
                run_start_s=6.0, run_end_s=12.0,
            )

    def test_zero_or_missing_bytes_cannot_qualify_foreground_throughput(self) -> None:
        for size in ({"bytes": 0}, {"size": 0}, {}):
            with self.subTest(size=size):
                phases = _healthy_chaos_degraded_phases(groups=1)
                for phase in phases:
                    wl = phase["workloads"][1]
                    amount = {"bytes": 262144} if phase["mode"] == "A" else size
                    rows = [{"timestamp_s": 6.05 + i / 10, "duration_ms": 2, **amount} for i in range(60)]
                    result = parse_warp_json_samples(
                        json.dumps(rows), method="get", object_size="256KiB", run_start_s=6, run_end_s=12,
                    )
                    if phase["mode"] == "B" and size:
                        self.assertEqual(result["throughput_mib_s"], 0)
                    phase["workloads"][1] = {**result, "workload_id": wl["workload_id"]}
                ev = evaluate_chaos_degraded_foreground_abba(phases)
                self.assertFalse(ev["passed"])
                self.assertTrue(any("throughput_mib_s" in msg for msg in ev["failures"]), ev)

    def test_warp_summary_cannot_replace_windowed_raw_rates_or_zero_bytes(self) -> None:
        summary = {
            "throughput": {"obj_per_sec": 500, "benchmark_start_s": 10, "benchmark_end_s": 12},
            "latencies": {"median_ms": 1, "p90_ms": 2, "p99_ms": 3},
        }
        inferred = parse_warp_summary_json(json.dumps(summary), method="put", object_size="4KiB")
        self.assertFalse(inferred["byte_throughput_measured"])
        summary["throughput"]["bytes_per_sec"] = 4096 * 500

        def warp(cmd, **kwargs):
            dest = cmd[cmd.index("--benchdata") + 1]
            Path(f"{dest}.csv").write_text(
                "start_ns,end_ns,bytes\n"
                "9990000000,10010000000,4096\n"
                "10500000000,10501000000,0\n"
                "11000000000,11001000000,0\n"
                "11990000000,12010000000,4096\n"
            )
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(summary), stderr="")

        with tempfile.TemporaryDirectory() as tmp, mock.patch("scripts.perf_gate.warp_runner.subprocess.run", warp):
            result = run_warp_workload(
                "put", hosts=["test.invalid:9000"], bucket="test", output_dir=Path(tmp), object_size="4KiB",
            )
        self.assertEqual(result["sample_count"], 2)
        self.assertEqual(result["ops_per_sec"], 1)
        self.assertTrue(result["byte_throughput_measured"])
        self.assertEqual(result["throughput_mib_s"], 0)
        self.assertEqual(result["latency_ms"]["p99"], 1)

    def test_warp_commands_cover_all_four_methods_without_cli_secrets(self) -> None:
        for method in ("put", "get", "mixed", "list"):
            cmd = build_warp_command(
                method,
                hosts=["vm000:9000", "vm001:9000"],
                bucket="perf-bkt",
                object_size="256KiB",
                concurrency=64,
                duration="2m",
            )
            self.assertEqual(cmd[0], "warp")
            self.assertEqual(cmd[1], method)
            self.assertNotIn("--access-key", cmd)
            self.assertNotIn("--secret-key", cmd)
            self.assertIn("--noclear", cmd)
            if method == "mixed":
                self.assertIn("--get-distrib", cmd)
                self.assertIn("45", cmd)
            if method == "list":
                self.assertIn("--max-objects", cmd)

    def test_size_duration_and_exact_percentiles(self) -> None:
        self.assertEqual(parse_size_bytes("4KiB"), 4096)
        self.assertEqual(parse_size_bytes("256KiB"), 262144)
        self.assertEqual(parse_size_bytes("4MiB"), 4 * 1024 * 1024)
        self.assertAlmostEqual(parse_duration_ms("500µs"), 0.5)
        self.assertAlmostEqual(parse_duration_ms("1.5s"), 1500.0)

        samples = [float(i) for i in range(1, 1001)]
        pct = compute_percentiles(samples)
        self.assertEqual(pct["min"], 1.0)
        self.assertEqual(pct["p50"], 500.0)
        self.assertEqual(pct["p90"], 900.0)
        self.assertEqual(pct["p95"], 950.0)
        self.assertEqual(pct["p99"], 990.0)
        self.assertEqual(pct["p999"], 999.0)
        self.assertEqual(pct["max"], 1000.0)

    def test_deep_namespace_seed_plans(self) -> None:
        nightly = build_deep_namespace_seed_plan(50_000, depth=4, fanout=8)
        weekly = build_deep_namespace_seed_plan(200_000, depth=5, fanout=10)
        self.assertEqual(nightly["total_objects"], 50_000)
        self.assertEqual(weekly["total_objects"], 200_000)
        self.assertEqual(len(nightly["sample_keys"]), 16)
        self.assertTrue(all(key.count("/") == 4 for key in nightly["sample_keys"]))

    def test_parse_warp_json_csv_and_text_reports(self) -> None:
        json_rows = [
            {"duration_ms": float(i), "ttfb_ms": float(i) * 0.5, "bytes": 4096, "http_status": 200}
            for i in range(1, 101)
        ]
        parsed_json = parse_warp_json_samples(
            json.dumps({"duration_seconds": 2.0, "samples": json_rows}),
            method="put",
            object_size="4KiB",
            concurrency=64,
        )
        self.assertEqual(parsed_json["sample_count"], 100)
        self.assertEqual(parsed_json["error_count"], 0)
        self.assertEqual(parsed_json["latency_ms"]["p95"], 95.0)
        self.assertEqual(parsed_json["latency_ms"]["p99"], 99.0)
        self.assertEqual(parsed_json["latency_ms"]["p999"], 100.0)
        self.assertAlmostEqual(parsed_json["ops_per_sec"], 50.0)

        csv_lines = ["duration_ms,ttfb_ms,bytes,http_status,error"]
        for i in range(1, 201):
            csv_lines.append(f"{i * 0.5},{i * 0.2},262144,200,")
        parsed_csv = parse_warp_csv_samples(
            "\n".join(csv_lines),
            method="get",
            object_size="256KiB",
            concurrency=64,
            duration_seconds=4.0,
        )
        self.assertEqual(parsed_csv["sample_count"], 200)
        self.assertEqual(parsed_csv["latency_ms"]["p99"], 99.0)
        self.assertEqual(parsed_csv["latency_ms"]["p999"], 100.0)

        text_report = (
            "Report: LIST. Concurrency: 64. Ran: 2m\n"
            " * Average: 0.50 MiB/s, 1450.0 obj/s\n"
            " * Reqs: Avg: 4.1ms, 50%: 3.5ms, 90%: 6.2ms, 99%: 9.8ms, Fastest: 1.0ms, Slowest: 14.5ms\n"
        )
        parsed_text = parse_warp_text_report(text_report, method="list", object_size="4KiB")
        self.assertAlmostEqual(parsed_text["ops_per_sec"], 1450.0)
        self.assertAlmostEqual(parsed_text["latency_ms"]["p99"], 9.8)

    def test_unit_accurate_sample_duration_and_summary_json_and_benchdata(self) -> None:
        self.assertIn("monthly", WORKLOAD_PROFILES)
        self.assertGreaterEqual(WORKLOAD_PROFILES["monthly"].seed_objects, 200_000)

        # Explicit unit-typed fields without broken >= 10_000 heuristic!
        self.assertAlmostEqual(_extract_sample_duration_ms({"duration_ns": 5_000}) or 0.0, 0.005)
        self.assertAlmostEqual(_extract_sample_duration_ms({"latency_us": 2_500}) or 0.0, 2.5)
        self.assertAlmostEqual(_extract_sample_duration_ms({"duration_ms": 15_000}) or 0.0, 15_000.0)
        self.assertAlmostEqual(_extract_sample_duration_ms({"latency_s": 1.25}) or 0.0, 1_250.0)
        self.assertAlmostEqual(_extract_sample_duration_ms({"duration": "750µs"}) or 0.0, 0.75)
        self.assertAlmostEqual(
            _extract_sample_duration_ms({"start_ns": 1_000_000, "end_ns": 3_500_000}) or 0.0,
            2.5,
        )
        self.assertIsNone(_extract_sample_duration_ms({"start_ns": None, "end_ns": ""}))
        with self.assertRaises(ValueError):
            _extract_sample_duration_ms({"duration": 12_345})
        with self.assertRaises(ValueError):
            _extract_sample_duration_ms({"start_ns": True, "end_ns": 100})
        with self.assertRaises(ValueError):
            _extract_sample_duration_ms({"start_ns": "bad", "end_ns": 100})

        self.assertAlmostEqual(_extract_sample_ttfb_ms({"first_byte_ms": "1.5ms"}) or 0.0, 1.5)
        self.assertAlmostEqual(_extract_sample_ttfb_ms({"first_byte_us": 400}) or 0.0, 0.4)

        summary_payload = json.dumps(
            {
                "total": {
                    "throughput": {
                        "bytes_per_sec": 104_857_600.0,
                        "obj_per_sec": 400.0,
                        "measure_duration_millis": 60_000,
                    },
                    "latencies": {
                        "avg_ms": 3.2,
                        "median_ms": 2.8,
                        "p90_ms": 5.1,
                        "p95_ms": 6.4,
                        "99th_ms": 8.9,
                        "p99.9": "12.4ms",
                    },
                    "requests_by_client": {"client-0": 24_000},
                    "errors": 0,
                }
            }
        )
        parsed_sum = parse_warp_summary_json(
            summary_payload, method="mixed", object_size="256KiB", concurrency=64
        )
        self.assertAlmostEqual(parsed_sum["throughput_mib_s"], 100.0)
        self.assertAlmostEqual(parsed_sum["ops_per_sec"], 400.0)
        self.assertAlmostEqual(parsed_sum["latency_ms"]["p50"], 2.8)
        self.assertAlmostEqual(parsed_sum["latency_ms"]["p99"], 8.9)
        self.assertAlmostEqual(parsed_sum["latency_ms"]["p999"], 12.4)
        self.assertEqual(parsed_sum["sample_count"], 24_000)

        with tempfile.TemporaryDirectory() as tmp:
            tdir = Path(tmp)
            csv_file = tdir / "samples.csv"
            csv_file.write_text("duration_ms,first_byte_ms,bytes,http_status\n2.0,0.5,4096,200\n4.0,1.0,4096,200\n")
            loaded_csv = load_warp_samples_file(csv_file, method="put", object_size="4KiB")
            self.assertEqual(loaded_csv["sample_count"], 2)
            self.assertEqual(loaded_csv["latency_ms"]["p99"], 4.0)

            json_file = tdir / "samples.json"
            json_file.write_text(json.dumps([{"latency_us": 1500, "bytes": 4096, "http_status": 200}]))
            loaded_json = load_warp_samples_file(json_file, method="put", object_size="4KiB", duration_seconds=1.0)
            self.assertAlmostEqual(loaded_json["latency_ms"]["p50"], 1.5)

            zst_file = tdir / "samples.csv.zst"
            zst_file.write_bytes(b"fake-zst")
            from unittest import mock

            with mock.patch("scripts.perf_gate.warp_runner.subprocess.run") as m_run:
                m_run.return_value = subprocess.CompletedProcess(
                    ["zstd", "-dc", str(zst_file)],
                    0,
                    stdout="duration_ns,bytes,http_status\n3000000,4096,200\n5000000,4096,200\n",
                    stderr="",
                )
                loaded_zst = load_warp_samples_file(zst_file, method="get", object_size="4KiB", duration_seconds=1.0)
                self.assertAlmostEqual(loaded_zst["latency_ms"]["p99"], 5.0)

            # Verify run_warp_workload combines benchdata .csv + stdout --json summary!
            fake_warp_script = tdir / "fake-warp.sh"
            fake_warp_script.write_text(
                "#!/usr/bin/env bash\n"
                "set -euo pipefail\n"
                "BENCH=\"\"\n"
                "while [ $# -gt 0 ]; do\n"
                "  if [ \"$1\" = \"--benchdata\" ]; then BENCH=\"$2\"; shift 2; else shift; fi\n"
                "done\n"
                "printf 'duration_ms,bytes,http_status\\n1.5,4096,200\\n3.5,4096,200\\n' > \"${BENCH}.csv\"\n"
                f"cat <<'JSON'\n{summary_payload}\nJSON\n",
                encoding="utf-8",
            )
            fake_warp_script.chmod(0o755)
            wl_out = run_warp_workload(
                "mixed",
                hosts=["127.0.0.1:9000"],
                bucket="bkt",
                output_dir=tdir / "wl-out",
                object_size="4KiB",
                warp_bin=str(fake_warp_script),
            )
            self.assertEqual(wl_out["source_format"], "benchdata+summary-json")
            self.assertAlmostEqual(wl_out["latency_ms"]["p99"], 3.5)
            self.assertAlmostEqual(wl_out["ops_per_sec"], 400.0)


class TelemetryParsingTests(unittest.TestCase):
    def test_proc_stat_status_io_and_delta(self) -> None:
        # Process name intentionally contains spaces and parentheses.
        stat1 = "4242 (rustfs (io)) S 1 4242 4242 0 -1 4194560 0 0 0 0 1000 500 0 0 20 0 32 0 100 0 262144"
        stat2 = "4242 (rustfs (io)) S 1 4242 4242 0 -1 4194560 0 0 0 0 1400 700 0 0 20 0 32 0 100 0 270000"
        p1 = parse_proc_stat(stat1, clk_tck=100)
        p2 = parse_proc_stat(stat2, clk_tck=100)
        self.assertEqual(p1["comm"], "rustfs (io)")
        self.assertEqual(p1["total_ticks"], 1500)
        self.assertEqual(p2["total_ticks"], 2100)

        status1 = parse_proc_status("Name:\trustfs\nVmSize:\t4096000 kB\nVmRSS:\t1048576 kB\nVmHWM:\t1100000 kB\nThreads:\t32\n")
        status2 = parse_proc_status("Name:\trustfs\nVmSize:\t4196000 kB\nVmRSS:\t1179648 kB\nVmHWM:\t1200000 kB\nThreads:\t32\n")
        io1 = parse_proc_io("rchar: 1000\nwchar: 2000\nsyscr: 10\nsyscw: 20\nread_bytes: 4096\nwrite_bytes: 8192\n")
        io2 = parse_proc_io("rchar: 5000\nwchar: 6000\nsyscr: 50\nsyscw: 60\nread_bytes: 20480\nwrite_bytes: 40960\n")

        delta = compute_process_delta(
            {**p1, **status1, "io": io1, "fd_count": 200},
            {**p2, **status2, "io": io2, "fd_count": 210},
            elapsed_seconds=10.0,
            total_host_cores=16,
        )
        self.assertAlmostEqual(delta["cpu_cores"], 0.6)
        self.assertAlmostEqual(delta["cpu_pct_of_host"], 3.75)
        self.assertAlmostEqual(delta["rss_delta_mib"], 128.0)
        self.assertEqual(delta["io_delta"]["write_bytes"], 32768)

    def test_proc_diskstats_and_net_dev_deltas(self) -> None:
        disk_before = " 259 0 nvme0n1 1000 0 8000 100 500 0 4000 50 0 200 150\n"
        disk_after = " 259 0 nvme0n1 1500 0 16192 200 750 0 12192 100 0 2200 350\n"
        d0 = parse_proc_diskstats(disk_before, devices=["nvme0n1"])
        d1 = parse_proc_diskstats(disk_after, devices=["nvme0n1"])
        dd = compute_diskstats_delta(d0, d1, elapsed_seconds=10.0)["nvme0n1"]
        self.assertAlmostEqual(dd["read_iops"], 50.0)
        self.assertAlmostEqual(dd["write_iops"], 25.0)
        self.assertAlmostEqual(dd["read_mib_s"], 0.4)
        self.assertAlmostEqual(dd["utilization_pct"], 20.0)

        net_before = "  eth0: 1048576 100 0 0 0 0 0 0 2097152 200 0 0 0 0 0 0\n"
        net_after = "  eth0: 11534336 1000 0 0 0 0 0 0 23068672 2000 0 0 0 0 0 0\n"
        nd = compute_net_dev_delta(
            parse_proc_net_dev(net_before, interfaces=["eth0"]),
            parse_proc_net_dev(net_after, interfaces=["eth0"]),
            elapsed_seconds=10.0,
        )["eth0"]
        self.assertAlmostEqual(nd["rx_mib_s"], 1.0)
        self.assertAlmostEqual(nd["tx_mib_s"], 2.0)

    def test_scanner_status_usage_prometheus_and_collector(self) -> None:
        parsed_st = parse_scanner_status(_scanner_status_fixture())
        self.assertEqual(parsed_st["objects_scanned"], 600)
        self.assertEqual(parsed_st["work_sources"]["bitrot"]["checked"], 100)
        self.assertEqual(len(parsed_st["disk_io_budget"]), 1)

        prom_text = (
            "# HELP rustfs_scanner_objects_scanned Total scanned\n"
            "# TYPE rustfs_scanner_objects_scanned counter\n"
            'rustfs_scanner_objects_scanned{source="bitrot",node="vm000"} 1234\n'
            'rustfs_process_rss_bytes{node="vm000"} 1.073741824e+09\n'
        )
        metrics = parse_prometheus_text(prom_text)
        self.assertEqual(len(metrics), 2)
        self.assertEqual(metrics[0]["labels"]["source"], "bitrot")
        self.assertEqual(metrics[0]["value"], 1234.0)

        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "telemetry.jsonl"
            collector = TelemetryCollector(
                ["vm000"],
                out,
                interval_seconds=0.05,
                node_fetcher=lambda node: {"fd_count": 200},
                admin_fetcher=lambda: {"scanner_status": _scanner_status_fixture()},
                prom_fetcher=lambda node: prom_text,
            )
            sample = collector.collect_once()
            self.assertIn("vm000", sample["nodes"])
            self.assertEqual(sample["admin"]["scanner_status"]["objects_scanned"], 600)
            self.assertTrue(out.is_file())


class PerformanceGateEvaluatorTests(unittest.TestCase):
    def test_abba_passes_flash_and_hdd_and_warns_between_92_and_95(self) -> None:
        res_flash = evaluate_abba_matrix(_healthy_abba_phases(), media="flash")
        self.assertTrue(res_flash["passed"], res_flash["failures"])
        self.assertEqual(res_flash["warnings"], [])

        # Between 0.92 hard gate and 0.95 warning threshold: PASS with warnings.
        res_warn = evaluate_abba_matrix(_healthy_abba_phases(c_tput_scale=0.935), media="flash")
        self.assertTrue(res_warn["passed"], res_warn["failures"])
        self.assertTrue(len(res_warn["warnings"]) > 0)

        # HDD allows up to 1.25x P99 and 1.40x P99.9.
        res_hdd = evaluate_abba_matrix(
            _healthy_abba_phases(c_p99_scale=1.22, c_p999_scale=1.35), media="hdd"
        )
        self.assertTrue(res_hdd["passed"], res_hdd["failures"])
        res_flash_strict = evaluate_abba_matrix(
            _healthy_abba_phases(c_p99_scale=1.22, c_p999_scale=1.35), media="flash"
        )
        self.assertFalse(res_flash_strict["passed"])

    def test_abba_anti_vacuity_fails_if_any_work_source_is_zero(self) -> None:
        for src in SCANNER_WORK_SOURCES:
            with self.subTest(zero_source=src):
                res = evaluate_abba_matrix(_healthy_abba_phases(zero_source=src))
                self.assertFalse(res["passed"])
                self.assertIn(src, res["anti_vacuity"]["vacuous_sources"])
                self.assertTrue(any("vacuous-idle-scanner" in f for f in res["failures"]))

    def test_abba_failure_modes(self) -> None:
        # Throughput hard gate breach
        self.assertFalse(evaluate_abba_matrix(_healthy_abba_phases(c_tput_scale=0.90))["passed"])
        self.assertFalse(evaluate_abba_matrix(_healthy_abba_phases(b_tput_scale=0.96))["passed"])
        # CPU & RSS delta breaches
        self.assertFalse(evaluate_abba_matrix(_healthy_abba_phases(c_cpu_pct=45.0))["passed"])
        self.assertFalse(evaluate_abba_matrix(_healthy_abba_phases(c_rss_mib=1600.0))["passed"])
        # Disk I/O budget violation (> 1.15x of 50 IOPS = 57.5)
        self.assertFalse(evaluate_abba_matrix(_healthy_abba_phases(c_disk_iops_obs=65.0))["passed"])
        # Missing throttling activity proof
        res_no_throttle = evaluate_abba_matrix(_healthy_abba_phases(c_sleep_events=0, c_wait_events=0))
        self.assertFalse(res_no_throttle["passed"])
        self.assertTrue(any("throttling proof" in f for f in res_no_throttle["failures"]))
        # Reordered ABBA schedule
        reordered = _healthy_abba_phases()
        reordered[0], reordered[1] = reordered[1], reordered[0]
        self.assertFalse(evaluate_abba_matrix(reordered)["passed"])

    def test_historical_baseline_comparison(self) -> None:
        baseline = {
            "release": "v1.0.0",
            "mode_c_workloads": {
                "put:4KiB": {"throughput": 115.0, "p99_ms": 6.5},
            },
        }
        res_ok = evaluate_abba_matrix(_healthy_abba_phases(), historical_baseline=baseline)
        self.assertTrue(res_ok["passed"], res_ok["failures"])
        res_reg = compare_historical_baseline(
            {"put:4KiB": {"throughput": 90.0, "p99_ms": 9.0}},
            baseline,
        )
        self.assertFalse(res_reg["passed"])
        self.assertEqual(len(res_reg["failures"]), 2)

    def test_speed_sweep_monotonicity_and_budget_compliance(self) -> None:
        ok = evaluate_speed_budget_compliance(_healthy_speed_runs())
        self.assertTrue(ok["passed"], ok["failures"])

        non_mono = _healthy_speed_runs()
        non_mono[3]["scan_objects_per_sec"] = 1200.0  # fast < default
        bad_mono = evaluate_speed_budget_compliance(non_mono)
        self.assertFalse(bad_mono["passed"])
        self.assertTrue(any("non-monotonic" in f for f in bad_mono["failures"]))

        no_yield = _healthy_speed_runs()
        no_yield[2]["scanner_status"]["pacing_pressure"]["last_cycle_disk_io_budget_wait_ratio"] = 0.0
        no_yield[2]["scanner_status"]["pacing_pressure"]["last_cycle_throttle_sleep_ratio"] = 0.0
        bad_yield = evaluate_speed_budget_compliance(no_yield)
        self.assertFalse(bad_yield["passed"])
        self.assertTrue(any("did not yield" in f for f in bad_yield["failures"]))

    def test_soak_linear_regression_rss_leak_and_certification(self) -> None:
        reg = linear_regression_slope([0.0, 1.0, 2.0, 3.0], [100.0, 105.0, 110.0, 115.0])
        self.assertAlmostEqual(reg["slope"], 5.0)
        self.assertAlmostEqual(reg["r_squared"], 1.0)

        ok = evaluate_soak_stability(_healthy_soak_data(rss_slope_per_hour=0.25), duration_hours_target=6.0)
        self.assertTrue(ok["passed"], ok["failures"])

        leaking = evaluate_soak_stability(_healthy_soak_data(rss_slope_per_hour=4.5), duration_hours_target=6.0)
        self.assertFalse(leaking["passed"])
        self.assertTrue(any("RSS leak slope" in f for f in leaking["failures"]))

        uncert = evaluate_soak_stability(
            _healthy_soak_data(certified=False, duration_hours=24.0), duration_hours_target=24.0
        )
        self.assertFalse(uncert["passed"])
        self.assertTrue(any("without certified usage" in f for f in uncert["failures"]))

        vacuous = evaluate_soak_stability(_healthy_soak_data(zero_source="heal"), duration_hours_target=6.0)
        self.assertFalse(vacuous["passed"])
        self.assertTrue(any("vacuous-soak" in f for f in vacuous["failures"]))

        # Short observed soak duration (< 95% of target) fails closed.
        short_soak = _healthy_soak_data(duration_hours=2.0)
        res_short = evaluate_soak_stability(short_soak, duration_hours_target=6.0)
        self.assertFalse(res_short["passed"])
        self.assertTrue(any("observed duration" in f for f in res_short["failures"]))

        # Node scrape errors or < 4 valid samples fail closed without 0.0 RSS skew.
        err_soak = _healthy_soak_data(duration_hours=6.0)
        err_soak["samples"][2]["node_errors"] = {"vm001": "SSH timeout"}
        del err_soak["samples"][2]["nodes"]["vm001"]
        res_err = evaluate_soak_stability(err_soak, duration_hours_target=6.0)
        self.assertFalse(res_err["passed"])
        self.assertTrue(any("node scrape error" in f for f in res_err["failures"]))

    def test_nan_inf_and_empty_telemetry_fail_closed_across_gates(self) -> None:
        import math
        from scripts.perf_gate.telemetry import _as_float

        # Prometheus parser still accepts +Inf/NaN buckets, while telemetry/gates reject non-finite values.
        prom = parse_prometheus_text('http_bucket{le="+Inf"} 42\ngauge_nan NaN\n')
        self.assertEqual(prom[0]["value"], 42.0)
        self.assertTrue(math.isnan(prom[1]["value"]))
        with self.assertRaises(ValueError):
            _as_float(float("nan"))
        with self.assertRaises(ValueError):
            _as_float("Inf")

        # NaN in ABBA workload latency fails closed.
        nan_phases = _healthy_abba_phases()
        nan_phases[2]["workloads"][0]["latency_ms"]["p99"] = float("nan")
        res_nan = evaluate_abba_matrix(nan_phases)
        self.assertFalse(res_nan["passed"])
        self.assertTrue(any("non-finite" in f for f in res_nan["failures"]))

        # Missing host CPU/RSS telemetry or empty disk_io_budget or non-zero failed/missed fails closed.
        no_host = _healthy_abba_phases()
        for p in no_host:
            if p["mode"] == "B":
                p["host_telemetry"] = {}
        self.assertFalse(evaluate_abba_matrix(no_host)["passed"])

        empty_budget = _healthy_abba_phases()
        empty_budget[2]["scanner_status_after"]["disk_io_budget"] = []
        self.assertFalse(evaluate_abba_matrix(empty_budget)["passed"])

        failed_src = _healthy_abba_phases()
        failed_src[2]["scanner_status_after"]["work_sources"]["heal"]["failed"] = 1
        self.assertFalse(evaluate_abba_matrix(failed_src)["passed"])

        # Speed budget rejects invalid media, empty disk_io_budget, and Inf rates.
        with self.assertRaises(ValueError):
            evaluate_speed_budget_compliance(_healthy_speed_runs(), media="tape")
        inf_speed = _healthy_speed_runs()
        inf_speed[0]["scan_objects_per_sec"] = float("inf")
        self.assertFalse(evaluate_speed_budget_compliance(inf_speed)["passed"])

        # Historical baseline fails closed when zero workload keys match or baseline is NaN.
        empty_hist = compare_historical_baseline(
            {"put:4KiB": {"throughput": 100.0, "p99_ms": 5.0}},
            {"release": "v1.0.0", "mode_c_workloads": {"other:1MiB": {"throughput": 100.0, "p99_ms": 5.0}}},
        )
        self.assertFalse(empty_hist["passed"])
        self.assertTrue(any("zero workload keys" in f for f in empty_hist["failures"]))


class PerfGateReceiptAndCliTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.rc_bin = self.root / "rc"
        self.rc_bin.write_bytes(b"fake-rc-binary")
        self.head = subprocess.check_output(
            ["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True
        ).strip()
        self.manifest = self.root / "candidate.json"
        self.manifest.write_text(
            json.dumps(
                {
                    "package_url": "https://example.invalid/rustfs.deb",
                    "package_sha256": "a" * 64,
                    "binary_sha256": "b" * 64,
                    "source_sha": "c" * 40,
                }
            ),
            encoding="utf-8",
        )
        self.catalog = json.loads((ROOT / "validation-cases.json").read_text(encoding="utf-8"))

    def test_incomplete_offline_selection_never_runs_live(self) -> None:
        chaos = "perf.chaos-degraded-foreground-abba"
        scanner = "perf.scanner-impact-abba"
        obs = self.root / "observations.json"
        selections = (
            ([], {chaos: {}}),
            (["--cases", "all"], {scanner: {}}),
            (["--cases", scanner], {scanner: None}),
            (["--cases", f"{chaos},{scanner}"], {chaos: {}, scanner: []}),
        )
        for index, (cases, data) in enumerate(selections):
            with self.subTest(cases=cases), mock.patch("scripts.perf_gate.runner.LivePerfGateDriver") as live:
                obs.write_text(json.dumps(data))
                out = self.root / f"offline-{index}"
                rc = perf_runner_main([
                    *cases, "--observations-file", str(obs), "--artifacts-dir", str(out),
                    "--candidate-manifest", str(self.manifest), "--rc-bin", str(self.rc_bin),
                ])
                live.assert_not_called()
                self.assertEqual(rc, 2)
                self.assertFalse(out.exists())

    def test_all_four_perf_cases_pass_validation_report_and_dashboard_schema(self) -> None:
        obs_map = {
            "perf.scanner-impact-abba": {"phases": _healthy_abba_phases(), "cleanup": {"status": "PASS"}},
            "perf.scanner-speed-budget-compliance": {"speed_runs": _healthy_speed_runs(), "cleanup": {"status": "PASS"}},
            "perf.scanner-soak-6h": _healthy_soak_data(duration_hours=6.0),
            "perf.scanner-soak-24h": _healthy_soak_data(duration_hours=24.0),
        }
        obs_file = self.root / "perf-obs.json"
        obs_file.write_text(json.dumps(obs_map), encoding="utf-8")
        artifacts = self.root / "perf-artifacts"

        rc = perf_runner_main(
            [
                "--cases",
                "all",
                "--candidate-manifest",
                str(self.manifest),
                "--testing-commit",
                self.head,
                "--validation-artifacts-dir",
                str(artifacts),
                "--rc-bin",
                str(self.rc_bin),
                "--observations-file",
                str(obs_file),
                "-y",
            ]
        )
        self.assertEqual(rc, 0)
        self.assertTrue((artifacts / "dashboard-report.json").is_file())
        agg_dash = json.loads((artifacts / "dashboard-report.json").read_text(encoding="utf-8"))
        self.assertEqual(set(agg_dash["cases"].keys()), set(PERF_CASES))
        for cid in PERF_CASES:
            self.assertTrue((artifacts / f"dashboard-report-{cid}.json").is_file())
        self.assertTrue((artifacts / "summary.md").is_file())

        for case_id in PERF_CASES:
            _, errors = validate_results(
                self.catalog,
                artifacts / "cases",
                gate_statuses=set(),
                gate_cases={case_id},
            )
            self.assertEqual(errors, [], f"validation_report errors for {case_id}: {errors}")

        proc = subprocess.run(
            [
                sys.executable,
                "-B",
                str(ROOT / "scripts/validation_report.py"),
                "--catalog",
                str(ROOT / "validation-cases.json"),
                "--results-dir",
                str(artifacts / "cases"),
                "--output",
                str(self.root / "perf-gate-report.md"),
                "--gate-case",
                "perf.scanner-impact-abba",
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)

        verify_proc = subprocess.run(
            [
                sys.executable,
                "-B",
                str(ROOT / "scripts/functional_chain_evidence.py"),
                "verify-report",
                "--suite",
                "scanner-perf-gate",
                "--report",
                str(artifacts / "report.md"),
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(verify_proc.returncode, 0, verify_proc.stderr)

    def test_failed_perf_gate_fails_validation_report_gate(self) -> None:
        obs_file = self.root / "perf-fail.json"
        obs_file.write_text(
            json.dumps({"phases": _healthy_abba_phases(zero_source="lifecycle"), "cleanup": {"status": "PASS"}}),
            encoding="utf-8",
        )
        artifacts = self.root / "perf-artifacts-fail"
        rc = perf_runner_main(
            [
                "--validation-case",
                "perf.scanner-impact-abba",
                "--candidate-manifest",
                str(self.manifest),
                "--testing-commit",
                self.head,
                "--validation-artifacts-dir",
                str(artifacts),
                "--rc-bin",
                str(self.rc_bin),
                "--observations-file",
                str(obs_file),
                "-y",
            ]
        )
        self.assertEqual(rc, 1)
        _, errors = validate_results(
            self.catalog,
            artifacts / "cases",
            gate_statuses=set(),
            gate_cases={"perf.scanner-impact-abba"},
        )
        self.assertTrue(any("gate verdict is 'FAIL'" in err for err in errors))

    def test_shell_entrypoint_dry_run_exits_zero(self) -> None:
        proc = subprocess.run(
            [
                "bash",
                str(ROOT / "rustfs-scanner-perf-gate.sh"),
                "--validation-case",
                "perf.scanner-impact-abba",
                "--profile",
                "nightly",
                "--dry-run",
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        parsed = json.loads(proc.stdout)
        self.assertEqual(parsed["seed_plan"]["total_objects"], 50_000)
        self.assertEqual(len(parsed["abba_schedule"]), 12)

    def test_live_perf_driver_supports_abba_speed_and_soak(self) -> None:
        from scripts.validation_scanner_usage.client import Evidence, ProbeError

        clock = {"now": 1000.0}

        def fake_clock() -> float:
            return clock["now"]

        class FakeAdmin:
            def __init__(self) -> None:
                self.step = 0
                self.deleted_buckets: list[str] = []

            def admin(self, path: str, **_kwargs: object) -> dict:
                self.step += 1
                if path.endswith("/scanner?view=DETAIL"):
                    st = _scanner_status_fixture(
                        multiplier=self.step,
                        sleep_events=15 * self.step,
                        wait_events=12 * self.step,
                    )
                    # Cubic growth ensures scan_objects_per_sec increases strictly across speed profiles.
                    st["objects_scanned"] = (self.step ** 3) * 100
                    return st
                return {
                    "scanner_cycle": 10,
                    "scanner_epoch": 1,
                    "usage_snapshot_complete": True,
                    "usage_snapshot_converged": True,
                    "buckets_usage": {
                        "perf-soak-mixed": {
                            "objects_count": 100,
                            "versions_count": 100,
                            "delete_markers_count": 0,
                            "size": 409600,
                            "usage_value_state": "certified",
                        }
                    },
                }

            def s3(self, op: str, *args: object, **_kwargs: object) -> dict:
                tokens = [str(a) for a in args]
                if op == "list-buckets":
                    return {"Buckets": []}
                if op == "list-object-versions":
                    return {"Versions": [], "DeleteMarkers": []}
                if op == "delete-bucket" and "--bucket" in tokens:
                    self.deleted_buckets.append(tokens[tokens.index("--bucket") + 1])
                return {}

        tick = {"n": 0}

        def fake_node_fetch(_node: str) -> dict:
            tick["n"] += 1
            return {
                "pid": 4242,
                "nproc": 16,
                "proc_stat": {"total_ticks": tick["n"] * 20, "clk_tck": 100},
                "proc_status": {"vm_rss_bytes": 120 * 1024 * 1024},
                "proc_io": {},
                "fd_count": 64,
                "diskstats": {
                    "nvme0n1": {
                        "reads_completed": tick["n"] * 600,
                        "writes_completed": tick["n"] * 400,
                        "sectors_read": tick["n"] * 8000,
                        "sectors_written": tick["n"] * 4000,
                        "io_ticks_ms": tick["n"] * 100,
                        "sector_bytes": 512,
                    }
                },
                "net_dev": {},
            }

        def fake_collector(path: Path) -> TelemetryCollector:
            return TelemetryCollector(
                ["vm000"], path, interval_seconds=60.0, node_fetcher=fake_node_fetch, clock_fn=fake_clock
            )

        warp_step = {"step_s": 15.0}

        def fake_warp(method: str, **_kwargs: object) -> dict:
            clock["now"] += warp_step["step_s"]
            return {
                "method": method,
                "object_size": "4KiB",
                "throughput_mib_s": 100.0,
                "ops_per_sec": 25000.0,
                "error_count": 0,
                "error_rate": 0.0,
                "http_503_count": 0,
                "latency_ms": {"p50": 1.0, "p90": 2.0, "p95": 2.5, "p99": 3.0, "p999": 4.5},
            }

        modes_seen: list[dict[str, str]] = []
        readiness_checks = {"count": 0}
        fake_admin = FakeAdmin()
        ev = Evidence(self.root / "live-perf-ev")
        driver = LivePerfGateDriver(
            hosts=["127.0.0.1:9000"],
            nodes=["vm000"],
            workload_profile="smoke",
            ssh_user="azureuser",
            evidence=ev,
            admin_client=fake_admin,
            mode_switcher=lambda env: modes_seen.append(dict(env)),
            warp_executor=fake_warp,
            collector_factory=fake_collector,
            clock_fn=fake_clock,
            sleep_fn=lambda s: None,
            readiness_waiter=lambda: readiness_checks.__setitem__("count", readiness_checks["count"] + 1),
        )
        abba_obs = driver.run_case("perf.scanner-impact-abba")
        self.assertTrue(modes_seen)
        self.assertGreater(readiness_checks["count"], 0)
        self.assertEqual(abba_obs["cleanup"]["status"], "PASS")
        self.assertTrue(fake_admin.deleted_buckets)
        abba_eval = evaluate_abba_matrix(abba_obs["phases"])
        self.assertTrue(abba_eval["passed"], abba_eval["failures"])

        # Speed-budget compliance live driver path (verifying diskstats_delta & cleanup).
        speed_obs = driver.run_case("perf.scanner-speed-budget-compliance")
        self.assertEqual(speed_obs["cleanup"]["status"], "PASS")
        self.assertTrue(all("nvme0n1" in r["diskstats_delta"] for r in speed_obs["speed_runs"]))
        speed_eval = evaluate_speed_budget_compliance(speed_obs["speed_runs"])
        self.assertTrue(speed_eval["passed"], speed_eval["failures"])

        # 6h soak live driver path with advancing monotonic clock (3600s per window).
        warp_step["step_s"] = 3600.0
        soak_obs = driver.run_case("perf.scanner-soak-6h")
        self.assertEqual(soak_obs["cleanup"]["status"], "PASS")
        soak_eval = evaluate_soak_stability(soak_obs, duration_hours_target=6.0)
        self.assertTrue(soak_eval["passed"], soak_eval["failures"])

        # Node scrape error during soak is recorded in node_errors (never masked as 0.0) and fails closed.
        def broken_node_fetch(_node: str) -> dict:
            raise RuntimeError("SSH connection reset")

        broken_driver = LivePerfGateDriver(
            hosts=["127.0.0.1:9000"],
            nodes=["vm000"],
            workload_profile="smoke",
            ssh_user="azureuser",
            evidence=Evidence(self.root / "live-perf-broken"),
            admin_client=FakeAdmin(),
            mode_switcher=lambda _env: None,
            warp_executor=fake_warp,
            collector_factory=lambda p: TelemetryCollector(
                ["vm000"], p, interval_seconds=60.0, node_fetcher=broken_node_fetch, clock_fn=fake_clock
            ),
            clock_fn=fake_clock,
            sleep_fn=lambda s: None,
            readiness_waiter=lambda: None,
        )
        broken_soak = broken_driver.run_case("perf.scanner-soak-6h")
        self.assertTrue(all("vm000" in s["node_errors"] for s in broken_soak["samples"]))
        self.assertTrue(all("vm000" not in s["nodes"] for s in broken_soak["samples"]))
        self.assertFalse(evaluate_soak_stability(broken_soak, duration_hours_target=6.0)["passed"])

        # Missing cleanup status in observations defaults to FAIL in execute_perf_case.
        missing_cleanup_file = self.root / "no-cleanup.json"
        missing_cleanup_file.write_text(json.dumps({"phases": _healthy_abba_phases()}), encoding="utf-8")
        no_cleanup_art = self.root / "no-cleanup-artifacts"
        rc_nc = perf_runner_main(
            [
                "--validation-case",
                "perf.scanner-impact-abba",
                "--candidate-manifest",
                str(self.manifest),
                "--testing-commit",
                self.head,
                "--validation-artifacts-dir",
                str(no_cleanup_art),
                "--rc-bin",
                str(self.rc_bin),
                "--observations-file",
                str(missing_cleanup_file),
                "-y",
            ]
        )
        self.assertEqual(rc_nc, 1)
        nc_receipt = json.loads((no_cleanup_art / "cases/perf.scanner-impact-abba.json").read_text(encoding="utf-8"))
        self.assertEqual(nc_receipt["cleanup_status"], "FAIL")


class ExtendedPerfBudgetGatesTest(unittest.TestCase):
    def test_optional_delete_ttfb_and_stall_budgets_pass_and_fail(self):
        strict = PerfGateThresholds(
            min_delete_obj_per_s=500.0,
            max_p50_to_ttfb_ratio=2.0,
            max_stall_secs=120.0,
        )
        ok = evaluate_extended_perf_budgets(
            delete_obj_per_s=750.0,
            get_1kib_p50_ms=3.0,
            get_1kib_ttfb_ms=2.0,
            soak_progress_samples=[
                {"elapsed_secs": 0.0, "completed_ops": 100},
                {"elapsed_secs": 60.0, "completed_ops": 250},
                {"elapsed_secs": 120.0, "completed_ops": 410},
            ],
            thresholds=strict,
        )
        self.assertTrue(ok["passed"], ok["failures"])

        bad_delete = evaluate_extended_perf_budgets(
            delete_obj_per_s=120.0,
            get_1kib_p50_ms=3.0,
            get_1kib_ttfb_ms=2.0,
            soak_progress_samples=[{"elapsed_secs": 0.0, "completed_ops": 1}, {"elapsed_secs": 30.0, "completed_ops": 2}],
            thresholds=strict,
        )
        self.assertFalse(bad_delete["passed"])
        self.assertTrue(any("bulk-delete throughput" in f for f in bad_delete["failures"]))

        bad_ttfb = evaluate_extended_perf_budgets(
            delete_obj_per_s=750.0,
            get_1kib_p50_ms=15.0,
            get_1kib_ttfb_ms=2.0,
            soak_progress_samples=[{"elapsed_secs": 0.0, "completed_ops": 1}, {"elapsed_secs": 30.0, "completed_ops": 2}],
            thresholds=strict,
        )
        self.assertFalse(bad_ttfb["passed"])
        self.assertTrue(any("P50/TTFB" in f for f in bad_ttfb["failures"]))

        bad_stall = evaluate_extended_perf_budgets(
            delete_obj_per_s=750.0,
            get_1kib_p50_ms=3.0,
            get_1kib_ttfb_ms=2.0,
            soak_progress_samples=[
                {"elapsed_secs": 0.0, "completed_ops": 500},
                {"elapsed_secs": 180.0, "completed_ops": 500},
            ],
            thresholds=strict,
        )
        self.assertFalse(bad_stall["passed"])
        self.assertTrue(any("stalled" in f for f in bad_stall["failures"]))

    def test_abba_and_soak_enforce_optional_extended_budgets(self):
        phases = _healthy_abba_phases()
        for p in phases:
            p["workloads"].append(
                {
                    **_workload_entry("delete", "1KiB", tput=0.0, ops=150.0, p95=10.0, p99=12.0, p999=15.0),
                    "delete_obj_per_s": 150.0,
                }
            )
            for wl in p["workloads"]:
                if wl["method"] == "get":
                    wl["ttfb_p50_ms"] = 1.0  # makes p50/ttfb > 3x
        res = evaluate_abba_matrix(
            phases,
            thresholds=PerfGateThresholds(min_delete_obj_per_s=400.0, max_p50_to_ttfb_ratio=2.0),
        )
        self.assertFalse(res["passed"])
        self.assertTrue(any("bulk-delete throughput" in f for f in res["failures"]))
        self.assertTrue(any("P50/TTFB" in f for f in res["failures"]))

        soak = _healthy_soak_data()
        for sample in soak["samples"]:
            sample["completed_ops"] = 1000  # frozen across entire 6h soak
        soak_res = evaluate_soak_stability(
            soak,
            duration_hours_target=6.0,
            thresholds=PerfGateThresholds(max_stall_secs=600.0),
        )
        self.assertFalse(soak_res["passed"])
        self.assertTrue(any("stalled" in f for f in soak_res["failures"]))


class ChaosDegradedForegroundPerfGateTests(unittest.TestCase):
    def test_cleanup_only_targets_confirmed_new_buckets(self) -> None:
        from scripts.validation_scanner_usage.client import Evidence, ProbeError

        for scenario in ("existing", "incomplete_listing", "create_failed", "warp_failed"):
            with self.subTest(scenario=scenario), tempfile.TemporaryDirectory() as tmp:
                attempts = []
                admin = mock.Mock()
                warp = mock.Mock(side_effect=FileNotFoundError("warp"))
                existing = "perf-chaos-a-g1p1-" + "a" * 20

                def s3(op, *args):
                    attempts.append(op)
                    if op == "list-buckets":
                        if scenario == "incomplete_listing":
                            return {"Buckets": [], "ContinuationToken": "more"}
                        return {"Buckets": [{"Name": existing}]} if scenario == "existing" else {"Buckets": []}
                    self.assertEqual(args[1], existing)
                    if op == "create-bucket" and scenario == "create_failed":
                        raise ProbeError("create failed")
                    if op == "list-object-versions" and scenario != "warp_failed":
                        return {"Versions": [{"Key": "sentinel", "VersionId": "old"}]}
                    return {}

                admin.s3.side_effect = s3
                driver = LivePerfGateDriver(
                    hosts=["test.invalid:9000"], nodes=["test.invalid"], workload_profile="smoke",
                    ssh_user="test", evidence=Evidence(Path(tmp)), admin_client=admin, mode_switcher=mock.Mock(),
                    readiness_waiter=mock.Mock(), warp_executor=warp, collector_factory=mock.Mock(),
                    fault_controller=mock.Mock(),
                )
                with mock.patch("secrets.token_hex", return_value="a" * 20):
                    with self.assertRaises(FileNotFoundError if scenario == "warp_failed" else ProbeError):
                        driver.run_case("perf.chaos-degraded-foreground-abba")
                if scenario == "warp_failed":
                    self.assertEqual(warp.call_args.kwargs["bucket"], existing)
                    self.assertEqual(attempts, ["list-buckets", "create-bucket", "list-object-versions", "delete-bucket"])
                else:
                    warp.assert_not_called()
                    expected = ["list-buckets", "create-bucket"] if scenario == "create_failed" else ["list-buckets"]
                    self.assertEqual(attempts, expected)
                self.assertFalse(driver.created_buckets)

    def test_delayed_heal_cannot_extend_scanner_progress_into_polling(self) -> None:
        from scripts.perf_gate.runner import _ChaosActivitySampler

        phases = _healthy_chaos_degraded_phases(groups=1)
        phase = phases[1]
        wid = phase["workloads"][0]["workload_id"]
        phase["admin_polling"]["workload_overlap"][wid]["concurrent_20way_intervals"] = [[2.0, 3.0]]
        clock = iter([0.10, 0.15, 0.16, 0.20, 1.0, 1.10, 1.11, 4.0, 4.1, 4.15, 4.16, 4.2])
        admin = mock.Mock()
        admin.admin.side_effect = [
            {"objects_scanned": objects, "work_sources": {"usage": {"executed": ops}}}
            for objects, ops in [(600, 300), (750, 375), (750, 375)]
        ]
        observe = mock.Mock(side_effect=[
            {"healed_items": n, "heal_errors": 0, "degraded_pools": 1, "degraded_drives": 1}
            for n in (100, 112, 112)
        ])
        sampler = _ChaosActivitySampler(
            admin=admin, fault_controller=observe, spec={}, phase_start=0.0, clock_fn=clock.__next__,
        )
        sampler.enter_workload(wid, 0.0)
        with mock.patch.object(sampler._stop, "wait", side_effect=lambda _: observe.call_count == 3 and sampler._stop.set()):
            sampler._loop()
        sampler.exit_workload(wid)
        sampler.refine_workload_window(wid, 0.0, 6.0)
        result = sampler.stop()
        self.assertIsNone(result["fatal_error"])
        phase["scanner_window_samples"][:2] = result["scanner_window_samples"]
        phase["ec_heal_fault"]["heal_window_samples"][:2] = result["heal_window_samples"]
        self.assertEqual(result["scanner_window_samples"][1]["sampled_at_secs"], 1.1)
        self.assertEqual(result["heal_window_samples"][1]["sampled_start_secs"], 1.11)
        ev = evaluate_chaos_degraded_foreground_abba(phases)
        self.assertTrue(any("intervals did not overlap" in msg for msg in ev["failures"]), ev)
        sampler.refine_workload_window(wid, 0.0, 1.5)
        self.assertEqual(len(sampler.stop()["heal_window_samples"]), 1)

    def test_v5_folder_checks_do_not_count_as_scanned_objects(self) -> None:
        phases = _healthy_chaos_degraded_phases(groups=1)
        for scanned in (0, 100):
            for stage, folders in (("before", 1), ("after", 20)):
                metrics = {
                    "life_time_ops": {"scan_object": scanned, "scan_folder": folders, "save_usage": folders},
                    "source_work": [{"source": "usage", "checked": scanned + folders, "executed": folders}],
                }
                phases[1][f"scanner_status_{stage}"] = {"metrics": metrics}
                parsed = parse_scanner_status({"metrics": metrics})
                self.assertEqual(parsed["objects_scanned"], scanned)
                self.assertEqual(parsed["work_sources"]["usage"]["checked"], scanned + folders)
            result = evaluate_chaos_degraded_foreground_abba(phases)
            self.assertFalse(result["passed"])
            self.assertTrue(any("active Scanner scanned 0 objects" in msg for msg in result["failures"]))
        del metrics["life_time_ops"]["scan_object"]
        self.assertEqual(parse_scanner_status({"metrics": metrics})["objects_scanned"], 0)

    def test_overlap_handles_disjoint_streams_and_strict_boundaries(self) -> None:
        from scripts.perf_gate.gates import _has_three_way_overlap

        intervals = [(i, i + 1) for i in range(4096)]
        later = [(i + 4096, i + 4097) for i in range(4096)]
        self.assertFalse(_has_three_way_overlap(intervals, intervals, later))
        self.assertTrue(_has_three_way_overlap(intervals, intervals, later + [(4095.5, 4096.5)]))
        self.assertFalse(_has_three_way_overlap([(0, 1)], [(1, 2)], [(0, 2)]))
        self.assertFalse(_has_three_way_overlap([], [(0, 1)], [(0, 1)]))

    def test_warp_command_maps_head_to_stat(self) -> None:
        cmd = build_warp_command(
            "head",
            hosts=["vm000:9000", "vm001:9000"],
            bucket="chaos-bkt",
            object_size="4KiB",
            concurrency=32,
            duration="1m",
            objects=500,
        )
        self.assertEqual(cmd[:2], ["warp", "stat"])
        self.assertIn("--objects", cmd)
        self.assertNotIn("--obj.size", cmd)

    def test_chaos_degraded_abba_passes_and_warns_between_92_and_95(self) -> None:
        res_ok = evaluate_chaos_degraded_foreground_abba(_healthy_chaos_degraded_phases(), media="flash")
        self.assertTrue(res_ok["passed"], res_ok["failures"])
        self.assertEqual(res_ok["warnings"], [])
        self.assertEqual(res_ok["chaos_anti_vacuity"]["admin_poll_min_concurrency"], 20)
        self.assertGreater(res_ok["chaos_anti_vacuity"]["ec_heal_healed_items_delta"], 0)

        res_warn = evaluate_chaos_degraded_foreground_abba(
            _healthy_chaos_degraded_phases(b_tput_scale=0.935), media="flash"
        )
        self.assertTrue(res_warn["passed"], res_warn["failures"])
        self.assertTrue(res_warn["warnings"])

        # HDD allows up to 1.25x P99, flash fails > 1.15x
        res_hdd = evaluate_chaos_degraded_foreground_abba(
            _healthy_chaos_degraded_phases(b_p99_scale=1.22, b_p999_scale=1.35), media="hdd"
        )
        self.assertTrue(res_hdd["passed"], res_hdd["failures"])
        res_flash = evaluate_chaos_degraded_foreground_abba(
            _healthy_chaos_degraded_phases(b_p99_scale=1.22, b_p999_scale=1.35), media="flash"
        )
        self.assertFalse(res_flash["passed"])
        self.assertTrue(any("P99 ratio" in f for f in res_flash["failures"]))

    def test_chaos_degraded_abba_enforces_fail_closed_thresholds(self) -> None:
        # 1. Throughput < 0.92 hard gate
        res_tput = evaluate_chaos_degraded_foreground_abba(_healthy_chaos_degraded_phases(b_tput_scale=0.91))
        self.assertFalse(res_tput["passed"])
        self.assertTrue(any("throughput ratio" in f for f in res_tput["failures"]))

        # 2. P99 > 1.15 on flash
        res_p99 = evaluate_chaos_degraded_foreground_abba(_healthy_chaos_degraded_phases(b_p99_scale=1.18))
        self.assertFalse(res_p99["passed"])
        self.assertTrue(any("P99 ratio" in f for f in res_p99["failures"]))

        # 3. Non-zero foreground error rate or HTTP 503
        res_err = evaluate_chaos_degraded_foreground_abba(_healthy_chaos_degraded_phases(b_errors=1))
        self.assertFalse(res_err["passed"])
        self.assertTrue(any("non-zero foreground error rate" in f for f in res_err["failures"]))

        res_503 = evaluate_chaos_degraded_foreground_abba(_healthy_chaos_degraded_phases(b_http_503=1))
        self.assertFalse(res_503["passed"])
        self.assertTrue(any("HTTP 503" in f for f in res_503["failures"]))

        # 4. Stall > max_stall_secs (default 5.0s and custom override) + missing stall telemetry
        res_stall = evaluate_chaos_degraded_foreground_abba(_healthy_chaos_degraded_phases(b_stall_secs=6.5))
        self.assertFalse(res_stall["passed"])
        self.assertTrue(any("stalled" in f for f in res_stall["failures"]))

        res_custom_stall = evaluate_chaos_degraded_foreground_abba(
            _healthy_chaos_degraded_phases(b_stall_secs=1.5),
            thresholds=PerfGateThresholds(max_stall_secs=1.0),
        )
        self.assertFalse(res_custom_stall["passed"])
        self.assertTrue(any("stalled" in f for f in res_custom_stall["failures"]))

        res_no_stall_proof = evaluate_chaos_degraded_foreground_abba(
            _healthy_chaos_degraded_phases(include_stall_telemetry=False)
        )
        self.assertFalse(res_no_stall_proof["passed"])
        self.assertTrue(any("missing foreground stall telemetry" in f for f in res_no_stall_proof["failures"]))

        # 5. Missing any required foreground operation (PUT, GET, HEAD, LIST) fails closed
        for omitted in ("put", "get", "head", "list"):
            with self.subTest(omitted_method=omitted):
                res_missing = evaluate_chaos_degraded_foreground_abba(
                    _healthy_chaos_degraded_phases(omit_method=omitted)
                )
                self.assertFalse(res_missing["passed"])
                self.assertTrue(any("missing required foreground S3 workload" in f for f in res_missing["failures"]))

        # 6. Progress samples freeze beyond max_stall_secs fails closed
        frozen = _healthy_chaos_degraded_phases(b_stall_secs=0.1)
        frozen[1]["progress_samples"] = [
            {"elapsed_secs": 0.0, "completed_ops": 500},
            {"elapsed_secs": 7.5, "completed_ops": 500},
        ]
        res_frozen = evaluate_chaos_degraded_foreground_abba(frozen)
        self.assertFalse(res_frozen["passed"])
        self.assertTrue(any("stalled" in f for f in res_frozen["failures"]))

    def test_chaos_degraded_abba_enforces_concurrent_background_chaos_anti_vacuity(self) -> None:
        # 1. Idle scanner (0 objects scanned delta)
        res_idle_scan = evaluate_chaos_degraded_foreground_abba(
            _healthy_chaos_degraded_phases(scanner_multiplier_after=1)
        )
        self.assertFalse(res_idle_scan["passed"])
        self.assertTrue(any("active Scanner scanned 0 objects" in f for f in res_idle_scan["failures"]))

        # 2. Admin snapshot polling below 20-way concurrency, zero requests, or errors
        res_low_poll = evaluate_chaos_degraded_foreground_abba(
            _healthy_chaos_degraded_phases(admin_concurrency=19)
        )
        self.assertFalse(res_low_poll["passed"])
        self.assertTrue(any("concurrency 19 < required 20" in f for f in res_low_poll["failures"]))

        res_zero_poll = evaluate_chaos_degraded_foreground_abba(
            _healthy_chaos_degraded_phases(admin_requests=0)
        )
        self.assertFalse(res_zero_poll["passed"])
        self.assertTrue(any("completed 0 requests" in f for f in res_zero_poll["failures"]))

        res_err_poll = evaluate_chaos_degraded_foreground_abba(
            _healthy_chaos_degraded_phases(admin_errors=1)
        )
        self.assertFalse(res_err_poll["passed"])
        self.assertTrue(any("Admin snapshot polling recorded 1 error" in f for f in res_err_poll["failures"]))

        # 3. Missing EC Heal / degraded-pool fault, 0 healed items, heal error, or leaked unrecovered fault
        for label, kwargs, expected_msg in [
            ("fault not injected", {"fault_injected": False}, "was not injected"),
            ("no degraded pool", {"degraded_pools": 0}, "neither degraded_pools nor degraded_drives"),
            ("0 healed items", {"healed_items_delta": 0}, "healed 0 items"),
            ("heal errors", {"heal_errors": 2}, "unrecoverable heal error"),
            ("unrecovered fault", {"fault_recovered": False}, "not confirmed recovered"),
        ]:
            with self.subTest(case=label):
                res = evaluate_chaos_degraded_foreground_abba(_healthy_chaos_degraded_phases(**kwargs))
                self.assertFalse(res["passed"])
                self.assertTrue(any(expected_msg in f for f in res["failures"]), res["failures"])

    def test_live_driver_chaos_degraded_foreground_runs_20_way_poller_and_fault_hook(self) -> None:
        import threading
        import time as _t
        from scripts.validation_scanner_usage.client import Evidence, ProbeError

        clock = {"now": 500.0}

        class FakeChaosAdmin:
            def __init__(self) -> None:
                self._lock = threading.Lock()
                self.step = 0
                self.deleted_buckets: list[str] = []

            def admin(self, path: str, **_kwargs: object) -> dict:
                # Simulate realistic 3ms Admin RPC RTT (releasing GIL) so 20-way polling
                # waves genuinely overlap in flight.
                _t.sleep(0.003)
                with self._lock:
                    self.step += 1
                    cur_step = self.step
                if path.endswith("/scanner?view=DETAIL"):
                    return _scanner_status_fixture(multiplier=cur_step)
                return {"usage_snapshot_complete": True}

            def s3(self, op: str, *args: object, **_kwargs: object) -> dict:
                tokens = [str(a) for a in args]
                if op == "list-buckets":
                    return {"Buckets": []}
                if op == "list-object-versions":
                    return {"Versions": [], "DeleteMarkers": []}
                if op == "delete-bucket" and "--bucket" in tokens:
                    self.deleted_buckets.append(tokens[tokens.index("--bucket") + 1])
                return {}

        def fake_warp(method: str, **_kwargs: object) -> dict:
            t0 = clock["now"]
            for _ in range(40):
                _t.sleep(0.0015)
                clock["now"] += 0.05
            t1 = clock["now"]
            dur = round(t1 - t0, 6)
            return {
                "method": method,
                "object_size": "4KiB",
                "sample_count": 200,
                "duration_seconds": dur,
                # Warp emits observed bounds in its own per-run clock domain [0, dur].
                "observed_window_start_secs": 0.0,
                "observed_window_end_secs": dur,
                "observed_span_secs": dur,
                "throughput_mib_s": 0.0 if method in {"head", "list"} else 100.0,
                "ops_per_sec": 25000.0,
                "error_count": 0,
                "error_rate": 0.0,
                "http_503_count": 0,
                "max_stall_secs": 0.25,
                "latency_ms": {"p50": 1.0, "p90": 2.0, "p95": 2.5, "p99": 3.0, "p999": 4.5},
            }

        fault_events: list[str] = []
        live_healed = {"items": 10}
        fault_lock = threading.Lock()

        def fake_fault_ctrl(action: str, _spec: dict) -> dict:
            with fault_lock:
                fault_events.append(action)
                if action == "inject":
                    return {"fault_injected": True, "degraded_pools": 1, "degraded_drives": 1}
                if action == "observe":
                    live_healed["items"] += 3
                    cur_healed = live_healed["items"]
            if action == "observe":
                return {
                    "healed_items": cur_healed,
                    "heal_errors": 0,
                    "degraded_pools": 1,
                    "degraded_drives": 1,
                }
            return {"fault_recovered": True}

        with tempfile.TemporaryDirectory() as tmp:
            troot = Path(tmp)
            admin = FakeChaosAdmin()
            driver = LivePerfGateDriver(
                hosts=["127.0.0.1:9000"],
                nodes=["vm000"],
                workload_profile="smoke",
                ssh_user="azureuser",
                evidence=Evidence(troot / "chaos-ev"),
                admin_client=admin,
                mode_switcher=lambda _env: None,
                warp_executor=fake_warp,
                collector_factory=lambda p: TelemetryCollector(
                    ["vm000"],
                    p,
                    interval_seconds=60.0,
                    node_fetcher=lambda _n: {
                        "pid": 1,
                        "nproc": 8,
                        "proc_stat": {"total_ticks": 100, "clk_tck": 100},
                        "proc_status": {"vm_rss_bytes": 128 * 1024 * 1024},
                        "proc_io": {},
                        "fd_count": 32,
                    },
                    clock_fn=lambda: clock["now"],
                ),
                clock_fn=lambda: clock["now"],
                sleep_fn=lambda _s: None,
                readiness_waiter=lambda: None,
                fault_controller=fake_fault_ctrl,
            )
            obs = driver.run_case("perf.chaos-degraded-foreground-abba")
            self.assertEqual(obs["cleanup"]["status"], "PASS")
            self.assertEqual(fault_events.count("inject"), 2)
            self.assertEqual(fault_events.count("recover"), 2)
            self.assertGreaterEqual(fault_events.count("observe"), 8)
            ev = evaluate_chaos_degraded_foreground_abba(obs["phases"])
            self.assertTrue(ev["passed"], ev["failures"])
            self.assertEqual(ev["chaos_anti_vacuity"]["admin_poll_min_concurrency"], 20)
            self.assertGreater(ev["chaos_anti_vacuity"]["admin_poll_requests_completed"], 0)

            # Without fault_controller hook, live driver fails closed with BLOCKED (never vacuous PASS).
            no_hook_driver = LivePerfGateDriver(
                hosts=["127.0.0.1:9000"],
                nodes=["vm000"],
                workload_profile="smoke",
                ssh_user="azureuser",
                evidence=Evidence(troot / "chaos-no-hook"),
                admin_client=admin,
                mode_switcher=lambda _env: None,
                warp_executor=fake_warp,
                collector_factory=lambda p: TelemetryCollector(["vm000"], p, interval_seconds=60.0, node_fetcher=lambda _n: {}),
                readiness_waiter=lambda: None,
            )
            with self.assertRaises(ProbeError) as ctx:
                no_hook_driver.run_case("perf.chaos-degraded-foreground-abba")
            self.assertEqual(ctx.exception.verdict, "BLOCKED")

            # Direct AdminSnapshotPoller smoke check with 20 workers
            poller = AdminSnapshotPoller(admin, concurrency=20, interval_seconds=0.005)
            poller.start()
            import time as _t

            _t.sleep(0.03)
            poll_stats = poller.stop()
            self.assertEqual(poll_stats["concurrency"], 20)
            self.assertGreater(poll_stats["requests_completed"], 0)
            self.assertEqual(poll_stats["error_count"], 0)
            self.assertEqual(poll_stats["dangling_threads"], 0)
            self.assertTrue(poll_stats["stopped_cleanly"])
            self.assertEqual(poller.alive_threads, ())

    def test_warp_runner_measures_real_max_stall_secs_only_from_real_timestamps(self) -> None:
        # 1. Timestamped raw samples with a 6.5s gap report real max_stall_secs == 6.5.
        stalled_payload = json.dumps(
            [
                {"start_ns": 1_000_000_000, "end_ns": 1_010_000_000, "bytes": 4096},
                {"start_ns": 1_010_000_000, "end_ns": 1_020_000_000, "bytes": 4096},
                {"start_ns": 7_500_000_000, "end_ns": 7_520_000_000, "bytes": 4096},
            ]
        )
        stalled_metrics = parse_warp_json_samples(stalled_payload, method="put", object_size="4KiB", concurrency=4)
        self.assertAlmostEqual(stalled_metrics["max_stall_secs"], 6.5, places=3)

        # 2. Steady 0.1s cadence reports real max_stall_secs == 0.1 when run boundaries match.
        steady_payload = json.dumps(
            [
                {"start_ns": 1_000_000_000, "end_ns": 1_005_000_000, "bytes": 4096},
                {"start_ns": 1_100_000_000, "end_ns": 1_105_000_000, "bytes": 4096},
                {"start_ns": 1_200_000_000, "end_ns": 1_205_000_000, "bytes": 4096},
            ]
        )
        steady_metrics = parse_warp_json_samples(steady_payload, method="put", object_size="4KiB", concurrency=4)
        self.assertAlmostEqual(steady_metrics["max_stall_secs"], 0.1, places=3)

        # 2b. Measured run boundaries expose dead tails/heads even when recorded ops themselves are close together.
        dead_tail = parse_warp_json_samples(
            steady_payload,
            method="put",
            object_size="4KiB",
            concurrency=4,
            run_start_s=1.0,
            run_end_s=20.0,
        )
        self.assertAlmostEqual(dead_tail["max_stall_secs"], 20.0 - 1.205, places=3)
        dead_head = parse_warp_json_samples(
            json.dumps(
                [
                    {"start_ns": 18_000_000_000, "end_ns": 18_005_000_000, "bytes": 4096},
                    {"start_ns": 18_100_000_000, "end_ns": 18_105_000_000, "bytes": 4096},
                ]
            ),
            method="put",
            object_size="4KiB",
            concurrency=4,
            run_start_s=0.0,
            run_end_s=18.2,
        )
        self.assertAlmostEqual(dead_head["max_stall_secs"], 18.005, places=3)
        dur_only_tail = parse_warp_json_samples(
            steady_payload,
            method="put",
            object_size="4KiB",
            concurrency=4,
            duration_seconds=60.0,
        )
        self.assertGreater(dur_only_tail["max_stall_secs"], 59.0)

        # 3. Samples without timestamps and summary-only outputs omit max_stall_secs (never fabricate 0.0).
        untimestamped_payload = json.dumps([{"duration_ms": 2.0, "bytes": 4096}, {"duration_ms": 3.0, "bytes": 4096}])
        untimestamped = parse_warp_json_samples(untimestamped_payload, method="put", object_size="4KiB", concurrency=4)
        self.assertNotIn("max_stall_secs", untimestamped)

        summary_json = json.dumps(
            {
                "total": {
                    "throughput": {"obj_per_sec": 1000.0, "bytes_per_sec": 4_096_000.0},
                    "latencies": {"avg_ms": 2.0, "p50_ms": 1.5, "p90_ms": 3.0, "p99_ms": 5.0},
                    "total_requests": 500,
                }
            }
        )
        summary_metrics = parse_warp_summary_json(summary_json, method="put", object_size="4KiB", concurrency=4)
        self.assertNotIn("max_stall_secs", summary_metrics)

    def test_live_driver_does_not_fabricate_stall_or_clamp_zero_sample_count(self) -> None:
        from scripts.validation_scanner_usage.client import Evidence

        def _make_admin() -> object:
            class FakeAdmin:
                def __init__(self) -> None:
                    self.step = 0

                def admin(self, path: str, **_kwargs: object) -> dict:
                    self.step += 1
                    if path.endswith("/scanner?view=DETAIL"):
                        return _scanner_status_fixture(multiplier=self.step)
                    return {"usage_snapshot_complete": True}

                def s3(self, op: str, *_args: object, **_kwargs: object) -> dict:
                    if op == "list-buckets":
                        return {"Buckets": []}
                    if op == "list-object-versions":
                        return {"Versions": [], "DeleteMarkers": []}
                    return {}

            return FakeAdmin()

        heal_seq = {"items": 0}

        def _fake_fault(action: str, _spec: dict) -> dict:
            if action == "inject":
                return {"fault_injected": True, "degraded_pools": 1, "degraded_drives": 1}
            if action == "observe":
                heal_seq["items"] += 2
                return {
                    "healed_items": heal_seq["items"],
                    "heal_errors": 0,
                    "degraded_pools": 1,
                    "degraded_drives": 1,
                }
            return {"fault_recovered": True}

        with tempfile.TemporaryDirectory() as tmp:
            troot = Path(tmp)

            # Subcase A: Workloads emit neither max_stall_secs nor sample_count.
            # Driver must NOT fabricate stall_secs=0.0, foreground_stall_secs=0.0, or completed_ops=100.
            clock_a = {"now": 100.0}

            def warp_no_stall_no_samples(method: str, **_kwargs: object) -> dict:
                clock_a["now"] += 2.0
                return {
                    "method": method,
                    "object_size": "4KiB",
                    "throughput_mib_s": 0.0 if method in {"head", "list"} else 100.0,
                    "ops_per_sec": 25000.0,
                    "error_count": 0,
                    "error_rate": 0.0,
                    "http_503_count": 0,
                    "latency_ms": {"p50": 1.0, "p90": 2.0, "p95": 2.5, "p99": 3.0, "p999": 4.5},
                }

            driver_a = LivePerfGateDriver(
                hosts=["127.0.0.1:9000"],
                nodes=["vm000"],
                workload_profile="smoke",
                ssh_user="azureuser",
                evidence=Evidence(troot / "ev-no-telemetry"),
                admin_client=_make_admin(),
                mode_switcher=lambda _env: None,
                warp_executor=warp_no_stall_no_samples,
                collector_factory=lambda p: TelemetryCollector(["vm000"], p, interval_seconds=60.0, node_fetcher=lambda _n: {}),
                clock_fn=lambda: clock_a["now"],
                sleep_fn=lambda _s: None,
                readiness_waiter=lambda: None,
                fault_controller=_fake_fault,
            )
            obs_a = driver_a.run_case("perf.chaos-degraded-foreground-abba")
            mode_b_phase = next(p for p in obs_a["phases"] if p["mode"] == "B")
            self.assertEqual(mode_b_phase["progress_samples"], [])
            self.assertNotIn("foreground_stall_secs", mode_b_phase)
            ev_a = evaluate_chaos_degraded_foreground_abba(obs_a["phases"])
            self.assertFalse(ev_a["passed"])
            self.assertFalse(ev_a["stall_summary"]["stall_telemetry_present"])
            self.assertTrue(any("missing foreground stall telemetry" in f for f in ev_a["failures"]), ev_a["failures"])

            # Subcase B: Summary-only workloads with positive total_requests (sample_count=500) and
            # NO completion timing must NOT emit fake completed_ops progress samples and must NOT qualify.
            clock_b = {"now": 200.0}
            summary_payload = json.dumps(
                {
                    "total": {
                        "throughput": {"obj_per_sec": 25000.0, "bytes_per_sec": 100.0 * 1024 * 1024},
                        "latencies": {"avg_ms": 2.0, "p50_ms": 1.0, "p90_ms": 2.0, "p95_ms": 2.5, "p99_ms": 3.0, "p999_ms": 4.5},
                        "total_requests": 500,
                    }
                }
            )

            def warp_summary_only_positive_counts(method: str, **_kwargs: object) -> dict:
                clock_b["now"] += 30.0
                return parse_warp_summary_json(summary_payload, method=method, object_size="4KiB", concurrency=16)

            driver_b = LivePerfGateDriver(
                hosts=["127.0.0.1:9000"],
                nodes=["vm000"],
                workload_profile="smoke",
                ssh_user="azureuser",
                evidence=Evidence(troot / "ev-summary-only-counts"),
                admin_client=_make_admin(),
                mode_switcher=lambda _env: None,
                warp_executor=warp_summary_only_positive_counts,
                collector_factory=lambda p: TelemetryCollector(["vm000"], p, interval_seconds=60.0, node_fetcher=lambda _n: {}),
                clock_fn=lambda: clock_b["now"],
                sleep_fn=lambda _s: None,
                readiness_waiter=lambda: None,
                fault_controller=_fake_fault,
            )
            obs_b = driver_b.run_case("perf.chaos-degraded-foreground-abba")
            mode_b_summary = next(p for p in obs_b["phases"] if p["mode"] == "B")
            self.assertEqual(mode_b_summary["progress_samples"], [])
            self.assertNotIn("foreground_stall_secs", mode_b_summary)
            self.assertTrue(all(wl["sample_count"] == 500 for wl in mode_b_summary["workloads"]))
            ev_b = evaluate_chaos_degraded_foreground_abba(obs_b["phases"])
            self.assertFalse(ev_b["passed"])
            self.assertFalse(ev_b["stall_summary"]["stall_telemetry_present"])
            self.assertTrue(any("missing foreground stall telemetry" in f for f in ev_b["failures"]), ev_b["failures"])

    def test_chaos_degraded_abba_rejects_summary_counts_without_completion_timing(self) -> None:
        # 1. Offline evaluator: positive summary counts across all 4 workloads with NO completion timing must fail.
        summary_phases = _healthy_chaos_degraded_phases(include_stall_telemetry=False)
        for p in summary_phases:
            for wl in p["workloads"]:
                wl["sample_count"] = 500
                wl["source_format"] = "warp-summary-json"
        res_summary = evaluate_chaos_degraded_foreground_abba(summary_phases)
        self.assertFalse(res_summary["passed"])
        self.assertFalse(res_summary["stall_summary"]["stall_telemetry_present"])
        for method in ("put", "get", "head", "list"):
            self.assertTrue(any(method in f and "missing foreground stall telemetry" in f for f in res_summary["failures"]))

        # 2. Partial coverage: 3 workloads have measured max_stall_secs and phase foreground_stall_secs is set,
        # but `list` only has positive summary counts -> must NOT qualify.
        partial_phases = _healthy_chaos_degraded_phases(include_stall_telemetry=True)
        for p in partial_phases:
            if p["mode"] == "B":
                p["progress_samples"] = [pt for pt in p["progress_samples"] if pt.get("method") != "list"]
                for wl in p["workloads"]:
                    if wl["method"] == "list":
                        wl.pop("max_stall_secs", None)
                        wl["sample_count"] = 750
                        wl["source_format"] = "warp-summary-json"
        res_partial = evaluate_chaos_degraded_foreground_abba(partial_phases)
        self.assertFalse(res_partial["passed"])
        self.assertFalse(res_partial["stall_summary"]["stall_telemetry_present"])
        self.assertTrue(any("list" in f and "missing foreground stall telemetry" in f for f in res_partial["failures"]))

        # 3. Summary-only workload carrying an unbacked max_stall_secs is rejected.
        smuggled_phases = _healthy_chaos_degraded_phases(include_stall_telemetry=True)
        for p in smuggled_phases:
            if p["mode"] == "B":
                p["progress_samples"] = [pt for pt in p["progress_samples"] if pt.get("method") != "put"]
                for wl in p["workloads"]:
                    if wl["method"] == "put":
                        wl["source_format"] = "warp-summary-json"
        res_smuggled = evaluate_chaos_degraded_foreground_abba(smuggled_phases)
        self.assertFalse(res_smuggled["passed"])
        self.assertTrue(any("summary-only workload" in f for f in res_smuggled["failures"]))

        # 4. Coarse sampling interval (10s > max_stall_secs 5s) or single post-exit sample cannot qualify
        # even when completed_ops strictly increases.
        coarse_phases = _healthy_chaos_degraded_phases(include_stall_telemetry=False)
        for p in coarse_phases:
            if p["mode"] == "B":
                for wl in p["workloads"]:
                    wl["progress_samples"] = [
                        {"elapsed_secs": 0.0, "completed_ops": 100},
                        {"elapsed_secs": 10.0, "completed_ops": 1200},
                    ]
        res_coarse = evaluate_chaos_degraded_foreground_abba(coarse_phases)
        self.assertFalse(res_coarse["passed"])
        self.assertFalse(res_coarse["stall_summary"]["stall_telemetry_present"])
        self.assertTrue(any("cannot bound completion gaps" in f for f in res_coarse["failures"]))

        single_point_phases = _healthy_chaos_degraded_phases(include_stall_telemetry=False)
        for p in single_point_phases:
            if p["mode"] == "B":
                for wl in p["workloads"]:
                    wl["progress_samples"] = [{"elapsed_secs": 30.0, "completed_ops": 500}]
        res_single = evaluate_chaos_degraded_foreground_abba(single_point_phases)
        self.assertFalse(res_single["passed"])
        self.assertFalse(res_single["stall_summary"]["stall_telemetry_present"])

        # 4b. Fine-grained samples covering only 2s of a 60s workload cannot bound the remaining 58s
        # in EITHER workload-local OR phase-tagged (method / workload_id) representations.
        short_window_phases = _healthy_chaos_degraded_phases(include_stall_telemetry=False)
        for p in short_window_phases:
            if p["mode"] == "B":
                for wl in p["workloads"]:
                    wl["duration_seconds"] = 60.0
                    wl["window_start_secs"] = 0.0
                    wl["window_end_secs"] = 60.0
                    wl["progress_samples"] = [
                        {"elapsed_secs": 0.0, "completed_ops": 100},
                        {"elapsed_secs": 2.0, "completed_ops": 250},
                    ]
        res_short_window = evaluate_chaos_degraded_foreground_abba(short_window_phases)
        self.assertFalse(res_short_window["passed"])
        self.assertFalse(res_short_window["stall_summary"]["stall_telemetry_present"])
        self.assertTrue(any("unobserved gap" in f for f in res_short_window["failures"]))

        phase_short_window = _healthy_chaos_degraded_phases(include_stall_telemetry=False)
        for p in phase_short_window:
            if p["mode"] == "B":
                for wl in p["workloads"]:
                    wl["duration_seconds"] = 60.0
                    wl.pop("window_start_secs", None)
                    wl.pop("window_end_secs", None)
                p["progress_samples"] = [
                    {"method": wl["method"], "elapsed_secs": t, "completed_ops": int((t + 1) * 100)}
                    for wl in p["workloads"]
                    for t in (0.0, 2.0)
                ]
        res_phase_short = evaluate_chaos_degraded_foreground_abba(phase_short_window)
        self.assertFalse(res_phase_short["passed"])
        self.assertFalse(res_phase_short["stall_summary"]["stall_telemetry_present"])
        self.assertTrue(any("unobserved gap" in f for f in res_phase_short["failures"]))

        # 4c. Missing duration_seconds and window_start_secs/window_end_secs rejects count-series evidence
        # in both workload-local and phase-tagged representations.
        for label, use_phase_tagged in (("workload-local", False), ("phase-tagged", True)):
            with self.subTest(missing_duration=label):
                no_dur_phases = _healthy_chaos_degraded_phases(include_stall_telemetry=False)
                for p in no_dur_phases:
                    if p["mode"] == "B":
                        for wl in p["workloads"]:
                            wl.pop("duration_seconds", None)
                            wl.pop("window_start_secs", None)
                            wl.pop("window_end_secs", None)
                            if not use_phase_tagged:
                                wl["progress_samples"] = [
                                    {"elapsed_secs": 0.0, "completed_ops": 100},
                                    {"elapsed_secs": 2.0, "completed_ops": 250},
                                ]
                        if use_phase_tagged:
                            p["progress_samples"] = [
                                {
                                    "workload_id": wl["workload_id"],
                                    "method": wl["method"],
                                    "elapsed_secs": t,
                                    "completed_ops": int((t + 1) * 100),
                                }
                                for wl in p["workloads"]
                                for t in (0.0, 2.0)
                            ]
                res_no_dur = evaluate_chaos_degraded_foreground_abba(no_dur_phases)
                self.assertFalse(res_no_dur["passed"])
                self.assertFalse(res_no_dur["stall_summary"]["stall_telemetry_present"])
                self.assertTrue(any("requires positive duration_seconds" in f for f in res_no_dur["failures"]))

        # 4d. Measured [window_start_secs, window_end_secs] rejects leading/trailing gaps > max_stall_secs
        # and non-overlapping timestamps on phase-tagged progress_samples.
        leading_gap_phases = _healthy_chaos_degraded_phases(include_stall_telemetry=False)
        for p in leading_gap_phases:
            if p["mode"] == "B":
                pts = []
                for wl in p["workloads"]:
                    wl["duration_seconds"] = 20.0
                    wl["window_start_secs"] = 10.0
                    wl["window_end_secs"] = 30.0
                    for t in (20.0, 22.0, 24.0, 26.0, 28.0, 30.0):
                        pts.append(
                            {
                                "workload_id": wl["workload_id"],
                                "method": wl["method"],
                                "elapsed_secs": t,
                                "completed_ops": int(t * 10),
                            }
                        )
                p["progress_samples"] = pts
        res_leading = evaluate_chaos_degraded_foreground_abba(leading_gap_phases)
        self.assertFalse(res_leading["passed"])
        self.assertTrue(any("leading unobserved gap" in f for f in res_leading["failures"]))

        # 4e. Scalar max_stall_secs requires complete measured-window proof:
        # missing observed endpoints/span, incomplete observed_span_secs, or trailing/leading gap fails closed.
        missing_scalar_window = _healthy_chaos_degraded_phases(include_stall_telemetry=True)
        for p in missing_scalar_window:
            if p["mode"] == "B":
                p["progress_samples"] = []
                for wl in p["workloads"]:
                    wl.pop("observed_span_secs", None)
                    wl.pop("observed_window_start_secs", None)
                    wl.pop("observed_window_end_secs", None)
        res_missing_scalar_win = evaluate_chaos_degraded_foreground_abba(missing_scalar_window)
        self.assertFalse(res_missing_scalar_win["passed"])
        self.assertFalse(res_missing_scalar_win["stall_summary"]["stall_telemetry_present"])
        self.assertTrue(
            any("requires observed_window_start_secs/observed_window_end_secs" in f for f in res_missing_scalar_win["failures"])
        )

        short_raw_phases = _healthy_chaos_degraded_phases(include_stall_telemetry=True)
        for p in short_raw_phases:
            if p["mode"] == "B":
                p["progress_samples"] = []
                for wl in p["workloads"]:
                    wl["duration_seconds"] = 60.0
                    wl["window_start_secs"] = 0.0
                    wl["window_end_secs"] = 60.0
                    wl["observed_window_start_secs"] = 0.0
                    wl["observed_window_end_secs"] = 2.0
                    wl["observed_span_secs"] = 2.0
        res_short_raw = evaluate_chaos_degraded_foreground_abba(short_raw_phases)
        self.assertFalse(res_short_raw["passed"])
        self.assertFalse(res_short_raw["stall_summary"]["stall_telemetry_present"])
        self.assertTrue(any("unobserved gap" in f for f in res_short_raw["failures"]))

        # 4f. Method-only phase tags and duplicate workload identities are rejected (one series cannot qualify multiple workloads).
        ambig_phases = _healthy_chaos_degraded_phases(include_stall_telemetry=False)
        for p in ambig_phases:
            extra_put = copy.deepcopy(p["workloads"][0])
            extra_put["object_size"] = "256KiB"
            extra_put["workload_id"] = extra_put["workload_id"].replace("4KiB", "256KiB")
            p["workloads"].append(extra_put)
            if p["mode"] == "B":
                for wl in p["workloads"]:
                    if wl["method"] != "put":
                        wl["max_stall_secs"] = 0.2
                        wl["observed_window_start_secs"] = wl["window_start_secs"]
                        wl["observed_window_end_secs"] = wl["window_end_secs"]
                        wl["observed_span_secs"] = wl["duration_seconds"]
                p["progress_samples"] = [
                    {"method": "put", "elapsed_secs": float(step * 2), "completed_ops": (step + 1) * 100}
                    for step in range(4)
                ]
        res_ambig = evaluate_chaos_degraded_foreground_abba(ambig_phases)
        self.assertFalse(res_ambig["passed"])
        self.assertTrue(any("ambiguous" in f for f in res_ambig["failures"]))

        dup_id_phases = _healthy_chaos_degraded_phases(include_stall_telemetry=False)
        for p in dup_id_phases:
            dup_put = copy.deepcopy(p["workloads"][0])  # exact duplicate workload_id
            p["workloads"].append(dup_put)
            if p["mode"] == "B":
                p["progress_samples"] = [
                    {
                        "workload_id": wl["workload_id"],
                        "method": wl["method"],
                        "elapsed_secs": wl["window_start_secs"] + float(step * 2),
                        "completed_ops": (step + 1) * 200,
                    }
                    for wl in p["workloads"][:4]
                    for step in range(4)
                ]
        res_dup_id = evaluate_chaos_degraded_foreground_abba(dup_id_phases)
        self.assertFalse(res_dup_id["passed"])
        self.assertFalse(res_dup_id["stall_summary"]["stall_telemetry_present"])
        self.assertTrue(any("duplicate workload_id" in f for f in res_dup_id["failures"]))

        # 5. Adequate fine-grained per-workload timestamped progress (2s cadence <= 5s) covering full
        # measured [window_start_secs, window_end_secs] qualifies in both representations and fails when stalled.
        fine_phases = _healthy_chaos_degraded_phases(include_stall_telemetry=False)
        for p in fine_phases:
            if p["mode"] == "B":
                for wl in p["workloads"]:
                    ws = wl["window_start_secs"]
                    wl["progress_samples"] = [
                        {"elapsed_secs": ws + 0.0, "completed_ops": 100},
                        {"elapsed_secs": ws + 2.0, "completed_ops": 300},
                        {"elapsed_secs": ws + 4.0, "completed_ops": 550},
                        {"elapsed_secs": ws + 6.0, "completed_ops": 800},
                    ]
        res_fine = evaluate_chaos_degraded_foreground_abba(fine_phases)
        self.assertTrue(res_fine["passed"], res_fine["failures"])
        self.assertTrue(res_fine["stall_summary"]["stall_telemetry_present"])

        fine_phase_tagged = _healthy_chaos_degraded_phases(include_stall_telemetry=False)
        for p in fine_phase_tagged:
            if p["mode"] == "B":
                p["progress_samples"] = [
                    {
                        "workload_id": wl["workload_id"],
                        "method": wl["method"],
                        "elapsed_secs": wl["window_start_secs"] + float(step * 2),
                        "completed_ops": (step + 1) * 200,
                    }
                    for wl in p["workloads"]
                    for step in range(4)
                ]
        res_fine_phase = evaluate_chaos_degraded_foreground_abba(fine_phase_tagged)
        self.assertTrue(res_fine_phase["passed"], res_fine_phase["failures"])
        self.assertTrue(res_fine_phase["stall_summary"]["stall_telemetry_present"])

        fine_frozen = copy.deepcopy(fine_phases)
        ws0 = fine_frozen[1]["workloads"][0]["window_start_secs"]
        fine_frozen[1]["workloads"][0]["progress_samples"] = [
            {"elapsed_secs": ws0 + 0.0, "completed_ops": 100},
            {"elapsed_secs": ws0 + 2.0, "completed_ops": 100},
            {"elapsed_secs": ws0 + 4.0, "completed_ops": 100},
            {"elapsed_secs": ws0 + 6.0, "completed_ops": 100},
        ]
        res_fine_frozen = evaluate_chaos_degraded_foreground_abba(fine_frozen)
        self.assertFalse(res_fine_frozen["passed"])
        self.assertTrue(any("stalled" in f for f in res_fine_frozen["failures"]))

    def test_planned_chaos_case_distinguishes_offline_evaluator_from_live_qualification_receipt(self) -> None:
        from scripts.validation_report import validate_results

        # 1. Catalog marks perf.chaos-degraded-foreground-abba as planned (not live implemented),
        # and --cases all stays restricted to live-executable PERF_CASES.
        self.assertNotIn("perf.chaos-degraded-foreground-abba", PERF_CASES)
        self.assertIn("perf.chaos-degraded-foreground-abba", PLANNED_PERF_CASES)
        self.assertIn("perf.chaos-degraded-foreground-abba", ALL_PERF_CASES)
        catalog = json.loads((ROOT / "validation-cases.json").read_text(encoding="utf-8"))
        chaos_case = next(
            c
            for m in catalog.get("local_modules", [])
            for c in m["cases"]
            if c["id"] == "perf.chaos-degraded-foreground-abba"
        )
        self.assertEqual(chaos_case["source_status"], "planned")
        self.assertEqual(chaos_case["probes"].get("liveExecution"), "blocked-pending-fault-controller")
        self.assertNotIn("runner", chaos_case["probes"])

        with tempfile.TemporaryDirectory() as tmp:
            troot = Path(tmp)
            rc_bin = troot / "rc"
            rc_bin.write_bytes(b"fake-rc")
            head = subprocess.check_output(["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True).strip()
            manifest = troot / "candidate.json"
            manifest.write_text(
                json.dumps(
                    {
                        "package_url": "https://example.invalid/rustfs.deb",
                        "package_sha256": "a" * 64,
                        "binary_sha256": "b" * 64,
                        "source_sha": "c" * 40,
                    }
                ),
                encoding="utf-8",
            )

            # 2. run_validation_case.sh does NOT advertise a live executor for this planned case.
            rv_proc = subprocess.run(
                [
                    "bash",
                    str(ROOT / "scripts/run_validation_case.sh"),
                    "perf.chaos-degraded-foreground-abba",
                    str(manifest),
                    head,
                    str(troot / "rv-artifacts"),
                ],
                capture_output=True,
                text=True,
            )
            self.assertEqual(rv_proc.returncode, 2)
            self.assertIn("not migrated", rv_proc.stderr)

            # 3. Normal CLI live invocation without fault controller stays BLOCKED with matching planned status.
            live_art = troot / "live-blocked"
            live_rc = perf_runner_main(
                [
                    "--validation-case",
                    "perf.chaos-degraded-foreground-abba",
                    "--candidate-manifest",
                    str(manifest),
                    "--testing-commit",
                    head,
                    "--validation-artifacts-dir",
                    str(live_art),
                    "--rc-bin",
                    str(rc_bin),
                    "-y",
                ]
            )
            self.assertEqual(live_rc, 1)
            live_receipt = json.loads((live_art / "cases/perf.chaos-degraded-foreground-abba.json").read_text())
            self.assertEqual(live_receipt["source_status"], "planned")
            self.assertEqual(live_receipt["execution_mode"], "live")
            self.assertEqual(live_receipt["verdict"], "BLOCKED")
            self.assertEqual(live_receipt["migration_status"], "unverified")
            _, live_schema_errors = validate_results(catalog, live_art / "cases", gate_statuses=set())
            self.assertEqual(live_schema_errors, [])
            _, live_gate_errors = validate_results(
                catalog,
                live_art / "cases",
                gate_statuses=set(),
                gate_cases={"perf.chaos-degraded-foreground-abba"},
            )
            self.assertEqual(live_gate_errors, ["perf.chaos-degraded-foreground-abba: gate verdict is 'BLOCKED'"])

            # 4. Offline evaluator invocation records offline_evaluation_passed=True cleanly,
            # while keeping the canonical qualification receipt BLOCKED / unverified.
            obs_ok = troot / "chaos-ok.json"
            obs_ok.write_text(
                json.dumps({"phases": _healthy_chaos_degraded_phases(), "cleanup": {"status": "PASS"}}),
                encoding="utf-8",
            )
            off_ok_art = troot / "offline-ok"
            off_ok_rc = perf_runner_main(
                [
                    "--validation-case",
                    "perf.chaos-degraded-foreground-abba",
                    "--candidate-manifest",
                    str(manifest),
                    "--testing-commit",
                    head,
                    "--validation-artifacts-dir",
                    str(off_ok_art),
                    "--rc-bin",
                    str(rc_bin),
                    "--observations-file",
                    str(obs_ok),
                    "-y",
                ]
            )
            self.assertEqual(off_ok_rc, 1)
            off_ok_receipt = json.loads((off_ok_art / "cases/perf.chaos-degraded-foreground-abba.json").read_text())
            off_ok_dash = json.loads((off_ok_art / "dashboard-report-perf.chaos-degraded-foreground-abba.json").read_text())
            self.assertEqual(off_ok_receipt["source_status"], "planned")
            self.assertEqual(off_ok_receipt["execution_mode"], "offline-evaluator")
            self.assertTrue(off_ok_receipt["offline_evaluation_passed"])
            self.assertEqual(off_ok_receipt["verdict"], "BLOCKED")
            self.assertEqual(off_ok_receipt["migration_status"], "unverified")
            self.assertEqual(off_ok_dash["execution_mode"], "offline-evaluator")
            self.assertTrue(off_ok_dash["offline_evaluation_passed"])
            self.assertEqual(off_ok_dash["verdict"], "BLOCKED")
            _, off_schema_errors = validate_results(catalog, off_ok_art / "cases", gate_statuses=set())
            self.assertEqual(off_schema_errors, [])
            _, off_gate_errors = validate_results(
                catalog,
                off_ok_art / "cases",
                gate_statuses=set(),
                gate_cases={"perf.chaos-degraded-foreground-abba"},
            )
            self.assertEqual(off_gate_errors, ["perf.chaos-degraded-foreground-abba: gate verdict is 'BLOCKED'"])

            # 5. Failing offline observations emit verdict=FAIL and offline_evaluation_passed=False.
            obs_fail = troot / "chaos-fail.json"
            obs_fail.write_text(
                json.dumps(
                    {
                        "phases": _healthy_chaos_degraded_phases(include_stall_telemetry=False),
                        "cleanup": {"status": "PASS"},
                    }
                ),
                encoding="utf-8",
            )
            off_fail_art = troot / "offline-fail"
            off_fail_rc = perf_runner_main(
                [
                    "--validation-case",
                    "perf.chaos-degraded-foreground-abba",
                    "--candidate-manifest",
                    str(manifest),
                    "--testing-commit",
                    head,
                    "--validation-artifacts-dir",
                    str(off_fail_art),
                    "--rc-bin",
                    str(rc_bin),
                    "--observations-file",
                    str(obs_fail),
                    "-y",
                ]
            )
            self.assertEqual(off_fail_rc, 1)
            off_fail_receipt = json.loads((off_fail_art / "cases/perf.chaos-degraded-foreground-abba.json").read_text())
            self.assertEqual(off_fail_receipt["verdict"], "FAIL")
            self.assertFalse(off_fail_receipt["offline_evaluation_passed"])
            self.assertEqual(off_fail_receipt["migration_status"], "unverified")

    def test_admin_snapshot_poller_tracks_hung_threads_and_aborts_before_mode_a(self) -> None:
        import threading
        from scripts.validation_scanner_usage.client import Evidence, ProbeError

        entered = threading.Event()
        release = threading.Event()

        class HungAdmin:
            def __init__(self) -> None:
                self.step = 0

            def admin(self, path: str, **_kwargs: object) -> dict:
                if path.endswith("/dataUsage?view=DETAIL"):
                    entered.set()
                    release.wait(timeout=5.0)
                    return {"usage_snapshot_complete": True}
                self.step += 1
                return _scanner_status_fixture(multiplier=self.step)

            def s3(self, op: str, *_args: object, **_kwargs: object) -> dict:
                if op == "list-buckets":
                    return {"Buckets": []}
                if op == "list-object-versions":
                    return {"Versions": [], "DeleteMarkers": []}
                return {}

        # 1. Direct AdminSnapshotPoller check: hung thread stays tracked and stop() reports dangling_threads > 0.
        direct_admin = HungAdmin()
        poller = AdminSnapshotPoller(direct_admin, concurrency=2, interval_seconds=0.005, join_timeout_seconds=0.05)
        try:
            poller.start()
            self.assertTrue(entered.wait(timeout=1.0))
            stats = poller.stop()
            self.assertGreaterEqual(stats["dangling_threads"], 1)
            self.assertFalse(stats["stopped_cleanly"])
            self.assertEqual(len(poller.alive_threads), stats["dangling_threads"])
            self.assertEqual(len(stats["dangling_thread_names"]), stats["dangling_threads"])
            with self.assertRaises(RuntimeError):
                poller.start()
        finally:
            release.set()
            for t in poller.alive_threads:
                t.join(timeout=2.0)

        # 2. Evaluator rejects any phase whose admin_polling reports dangling_threads > 0.
        leaked_phases = _healthy_chaos_degraded_phases()
        leaked_phases[1]["admin_polling"]["dangling_threads"] = 2
        leaked_phases[1]["admin_polling"]["stopped_cleanly"] = False
        ev_leaked = evaluate_chaos_degraded_foreground_abba(leaked_phases)
        self.assertFalse(ev_leaked["passed"])
        self.assertTrue(any("hung thread" in f for f in ev_leaked["failures"]), ev_leaked["failures"])

        # 3. LivePerfGateDriver recovers fault and aborts before entering the next Mode A phase.
        entered.clear()
        release.clear()
        fault_events: list[str] = []
        buckets_seen: list[str] = []

        def _hung_fault(action: str, _spec: dict) -> dict:
            fault_events.append(action)
            if action == "inject":
                return {"fault_injected": True, "degraded_pools": 1, "degraded_drives": 1}
            if action == "observe":
                return {
                    "healed_items": len(fault_events),
                    "heal_errors": 0,
                    "degraded_pools": 1,
                    "degraded_drives": 1,
                }
            return {"fault_recovered": True}

        def _fast_warp(method: str, **kwargs: object) -> dict:
            buckets_seen.append(str(kwargs.get("bucket", "")))
            if "perf-chaos-b-" in str(kwargs.get("bucket", "")):
                entered.wait(timeout=1.0)
            return {
                "method": method,
                "object_size": "4KiB",
                "sample_count": 50,
                "max_stall_secs": 0.1,
                "throughput_mib_s": 0.0 if method in {"head", "list"} else 100.0,
                "ops_per_sec": 25000.0,
                "error_count": 0,
                "error_rate": 0.0,
                "http_503_count": 0,
                "latency_ms": {"p50": 1.0, "p90": 2.0, "p95": 2.5, "p99": 3.0, "p999": 4.5},
            }

        try:
            with tempfile.TemporaryDirectory() as tmp:
                driver = LivePerfGateDriver(
                    hosts=["127.0.0.1:9000"],
                    nodes=["vm000"],
                    workload_profile="smoke",
                    ssh_user="azureuser",
                    evidence=Evidence(Path(tmp) / "ev-hung-poller"),
                    admin_client=HungAdmin(),
                    mode_switcher=lambda _env: None,
                    warp_executor=_fast_warp,
                    collector_factory=lambda p: TelemetryCollector(["vm000"], p, interval_seconds=60.0, node_fetcher=lambda _n: {}),
                    sleep_fn=lambda _s: None,
                    readiness_waiter=lambda: None,
                    fault_controller=_hung_fault,
                    poller_join_timeout_seconds=0.05,
                )
                with self.assertRaises(ProbeError) as ctx:
                    driver.run_case("perf.chaos-degraded-foreground-abba")
                self.assertEqual(ctx.exception.verdict, "FAIL")
                self.assertIn("live thread", str(ctx.exception))
                # Fault from Mode B phase 2 was recovered before aborting; phase 3 (Mode B) / phase 4 (Mode A) never ran.
                self.assertEqual(fault_events[0], "inject")
                self.assertEqual(fault_events[-1], "recover")
                self.assertEqual(fault_events.count("inject"), 1)
                self.assertEqual(fault_events.count("recover"), 1)
                self.assertFalse(any("p4" in b or "p3" in b for b in buckets_seen), buckets_seen)
        finally:
            release.set()

    def test_review_6586924964_stall_bounds_phase_completeness_and_strict_metrics(self) -> None:
        # [1] Cross-interval completion gap: completions at 0.1s and 7.9s produce counters
        # (0s, 0), (4s, 1), (8s, 2); worst-case completion gap across [0, 8] is 8.0s > 5.0s -> must fail!
        cross_gap_phases = _healthy_chaos_degraded_phases(include_stall_telemetry=False)
        for p in cross_gap_phases:
            if p["mode"] == "B":
                for wl in p["workloads"]:
                    wl["duration_seconds"] = 8.0
                    wl["window_start_secs"] = 0.0
                    wl["window_end_secs"] = 8.0
                    wl["progress_samples"] = [
                        {"elapsed_secs": 0.0, "completed_ops": 0},
                        {"elapsed_secs": 4.0, "completed_ops": 1},
                        {"elapsed_secs": 8.0, "completed_ops": 2},
                    ]
        res_cross_gap = evaluate_chaos_degraded_foreground_abba(cross_gap_phases)
        self.assertFalse(res_cross_gap["passed"])
        self.assertFalse(res_cross_gap["stall_summary"]["stall_telemetry_present"])
        self.assertTrue(any("worst-case completion gap" in f for f in res_cross_gap["failures"]))

        # [2] Final no-progress freeze extended through workload endpoint (both explicit window and duration-only):
        # 0-10s workload with counts 100/200/300/300 at 0/2/4/6s has 6.0s potential freeze (4s..10s) > 5.0s!
        for use_duration_only in (False, True):
            with self.subTest(duration_only=use_duration_only):
                tail_freeze_phases = _healthy_chaos_degraded_phases(include_stall_telemetry=False)
                for p in tail_freeze_phases:
                    if p["mode"] == "B":
                        for wl in p["workloads"]:
                            wl["duration_seconds"] = 10.0
                            if use_duration_only:
                                wl.pop("window_start_secs", None)
                                wl.pop("window_end_secs", None)
                                wl["benchmark_phase_start_secs"] = 0.0
                                wl["benchmark_phase_end_secs"] = 10.0
                            else:
                                wl["window_start_secs"] = 0.0
                                wl["window_end_secs"] = 10.0
                            wl["progress_samples"] = [
                                {"elapsed_secs": 0.0, "completed_ops": 100},
                                {"elapsed_secs": 2.0, "completed_ops": 200},
                                {"elapsed_secs": 4.0, "completed_ops": 300},
                                {"elapsed_secs": 6.0, "completed_ops": 300},
                            ]
                res_tail = evaluate_chaos_degraded_foreground_abba(tail_freeze_phases)
                self.assertFalse(res_tail["passed"])
                self.assertTrue(any("final no-progress bound" in f for f in res_tail["failures"]), res_tail["failures"])

        # [3] Every Mode A and Mode B phase must record all 4 foreground operations (reject A-B-B-empty / partial).
        abb_empty_a = _healthy_chaos_degraded_phases()
        abb_empty_a[3]["workloads"] = []  # Final Mode A phase empty
        res_abb_empty = evaluate_chaos_degraded_foreground_abba(abb_empty_a)
        self.assertFalse(res_abb_empty["passed"])
        self.assertTrue(
            any("Mode A group=1 phase=4: missing required foreground S3 workload" in f for f in res_abb_empty["failures"]),
            res_abb_empty["failures"],
        )

        # [4] Missing error metrics (foreground error_rate/error_count/http_503_count, admin error_count, heal_errors)
        # must fail closed instead of defaulting to 0.
        for field_to_drop in ("error_rate", "error_count", "http_503_count"):
            with self.subTest(missing_fg_metric=field_to_drop):
                missing_fg = _healthy_chaos_degraded_phases()
                missing_fg[1]["workloads"][0].pop(field_to_drop, None)
                res_mfg = evaluate_chaos_degraded_foreground_abba(missing_fg)
                self.assertFalse(res_mfg["passed"])
                self.assertTrue(any(field_to_drop in f for f in res_mfg["failures"]), res_mfg["failures"])

        missing_poll_err = _healthy_chaos_degraded_phases()
        missing_poll_err[1]["admin_polling"].pop("error_count", None)
        res_mpe = evaluate_chaos_degraded_foreground_abba(missing_poll_err)
        self.assertFalse(res_mpe["passed"])
        self.assertTrue(any("admin_polling.error_count" in f for f in res_mpe["failures"]), res_mpe["failures"])

        missing_heal_err = _healthy_chaos_degraded_phases()
        missing_heal_err[1]["ec_heal_fault"].pop("heal_errors", None)
        res_mhe = evaluate_chaos_degraded_foreground_abba(missing_heal_err)
        self.assertFalse(res_mhe["passed"])
        self.assertTrue(any("ec_heal_fault.heal_errors" in f for f in res_mhe["failures"]), res_mhe["failures"])

        # [5] Zero or missing sample_count must fail closed and cannot qualify comparisons.
        zero_samples = _healthy_chaos_degraded_phases()
        zero_samples[0]["workloads"][0]["sample_count"] = 0
        res_zero_sc = evaluate_chaos_degraded_foreground_abba(zero_samples)
        self.assertFalse(res_zero_sc["passed"])
        self.assertTrue(any("positive integer sample_count" in f for f in res_zero_sc["failures"]), res_zero_sc["failures"])

        # [6] Configured concurrency=20 with only 1 active worker or out-of-window polling fails closed.
        one_active = _healthy_chaos_degraded_phases()
        for w in one_active[1]["admin_polling"]["worker_activity"][1:]:
            w["requests_completed"] = 0
            w["foreground_requests_completed"] = 0
        res_one_active = evaluate_chaos_degraded_foreground_abba(one_active)
        self.assertFalse(res_one_active["passed"])
        self.assertTrue(any("only 1 Admin polling worker" in f for f in res_one_active["failures"]), res_one_active["failures"])

        outside_poll = _healthy_chaos_degraded_phases()
        for w in outside_poll[1]["admin_polling"]["worker_activity"]:
            w["first_start_secs"] = 100.0
            w["last_end_secs"] = 110.0
        res_outside_poll = evaluate_chaos_degraded_foreground_abba(outside_poll)
        self.assertFalse(res_outside_poll["passed"])
        self.assertTrue(any("only 0 Admin polling worker" in f for f in res_outside_poll["failures"]))

        # [7] Case- and environment-routed historical baselines (never reuse scanner Mode C baseline for chaos Mode B).
        scanner_only_baseline = {
            "release": "v1.1.0",
            "mode_c_workloads": {"put:4KiB": {"throughput": 9999.0, "p99_ms": 0.1}},
        }
        res_shared_scanner_base = evaluate_chaos_degraded_foreground_abba(
            _healthy_chaos_degraded_phases(),
            historical_baseline=scanner_only_baseline,
            environment_profile="configured-endpoint",
        )
        self.assertTrue(res_shared_scanner_base["passed"], res_shared_scanner_base["failures"])
        self.assertIn(
            "not_configured_for_case",
            res_shared_scanner_base["historical_comparison"]["status"],
        )

        routed_bundle = {
            "release": "v1.1.0",
            "cases": {
                "perf.scanner-impact-abba": {
                    "environments": {
                        "performance-4x4-dedicated": {
                            "mode_c_workloads": {"put:4KiB": {"throughput": 115.0, "p99_ms": 6.5}},
                        }
                    }
                },
                "perf.chaos-degraded-foreground-abba": {
                    "environments": {
                        "configured-endpoint": {
                            "chaos_mode_b_workloads": {"put:4KiB": {"throughput": 200.0, "p99_ms": 5.0}},
                        }
                    }
                },
            },
        }
        self.assertTrue(
            evaluate_abba_matrix(
                _healthy_abba_phases(),
                historical_baseline=routed_bundle,
                environment_profile="performance-4x4-dedicated",
            )["passed"]
        )
        res_routed_chaos_reg = evaluate_chaos_degraded_foreground_abba(
            _healthy_chaos_degraded_phases(),
            historical_baseline=routed_bundle,
            environment_profile="configured-endpoint",
        )
        self.assertFalse(res_routed_chaos_reg["passed"])
        self.assertTrue(any("historical regression on put:4KiB" in f for f in res_routed_chaos_reg["failures"]))

        _, env_mismatch_fails, env_status = resolve_historical_baseline(
            {
                "case_id": "perf.chaos-degraded-foreground-abba",
                "environment_profile": "performance-4x4-dedicated",
                "chaos_mode_b_workloads": {"put:4KiB": {"throughput": 100.0, "p99_ms": 8.0}},
            },
            case_id="perf.chaos-degraded-foreground-abba",
            environment_profile="configured-endpoint",
        )
        self.assertEqual(env_status, "environment_mismatch")
        self.assertTrue(env_mismatch_fails)

    def test_review_6586924964_live_poller_fault_recovery_overlap_and_warp_parsers(self) -> None:
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        import threading
        import time as _t
        from scripts.perf_gate.runner import execute_perf_case
        from scripts.validation_scanner_usage.client import Client, Evidence, ProbeError

        # [8] Thread-safe live Client polling with bounded evidence and ZERO Client.evidence.save writes.
        class _V5Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                body = b'{"scanner_cycle": 1, "usage_snapshot_complete": true}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_args: object) -> None:
                return

        class _V5Server(ThreadingHTTPServer):
            request_queue_size = 64

        server = _V5Server(("127.0.0.1", 0), _V5Handler)
        srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
        srv_thread.start()
        try:
            v5_origin = f"http://127.0.0.1:{server.server_address[1]}"
            with tempfile.TemporaryDirectory() as tmp:
                troot = Path(tmp)
                client_ev = Evidence(troot / "client-ev")
                live_client = Client(
                    ["http://127.0.0.1:9000"],
                    [v5_origin],
                    client_ev,
                    environment={"RUSTFS_ACCESS_KEY": "ak", "RUSTFS_SECRET_KEY": "sk"},
                )
                poller = AdminSnapshotPoller(live_client, concurrency=20, interval_seconds=0.002, max_evidence_samples=8)
                poller.start()
                poller.enter_foreground_window("wl-0", 0.0)
                _t.sleep(0.05)
                poller.exit_foreground_window("wl-0", 1.0)
                stats = poller.stop()
                self.assertEqual(client_ev.sequence, 0, "Live polling must not call unlocked Client.evidence.save")
                self.assertEqual(stats["error_count"], 0)
                self.assertEqual(stats["active_workers"], 20)
                self.assertEqual(stats["foreground_active_workers"], 20)
                self.assertGreaterEqual(stats["requests_completed"], 20)
                self.assertLessEqual(len(stats["sampled_polls"]), 8)
        finally:
            server.shutdown()
            server.server_close()

        # [9], [11], [12] Partial-injection recovery arming, unconfirmed recovery abort + cleanup FAIL,
        # and rejection of heal progress reported only during recovery after foreground I/O ends.
        class _QuickAdmin:
            def __init__(self) -> None:
                self.step = 0

            def admin(self, path: str, **_kwargs: object) -> dict:
                self.step += 1
                if path.endswith("/scanner?view=DETAIL"):
                    return _scanner_status_fixture(multiplier=self.step)
                return {"usage_snapshot_complete": True}

            def s3(self, op: str, *_args: object, **_kwargs: object) -> dict:
                if op == "list-buckets":
                    return {"Buckets": []}
                if op == "list-object-versions":
                    return {"Versions": [], "DeleteMarkers": []}
                return {}

        def _quick_warp(method: str, **_kwargs: object) -> dict:
            return {
                "method": method,
                "object_size": "4KiB",
                "sample_count": 100,
                "duration_seconds": 2.0,
                "observed_window_start_secs": 1_700_000_000.0,
                "observed_window_end_secs": 1_700_000_002.0,
                "observed_span_secs": 2.0,
                "max_stall_secs": 0.2,
                "throughput_mib_s": 0.0 if method in {"head", "list"} else 100.0,
                "ops_per_sec": 20000.0,
                "error_count": 0,
                "error_rate": 0.0,
                "http_503_count": 0,
                "latency_ms": {"p50": 1.0, "p90": 2.0, "p95": 2.5, "p99": 3.0, "p999": 4.0},
            }

        with tempfile.TemporaryDirectory() as tmp:
            troot = Path(tmp)

            # [9] inject raises midway -> recover IS still invoked!
            partial_calls: list[str] = []

            def _partial_inject_ctrl(action: str, _spec: dict) -> dict:
                partial_calls.append(action)
                if action == "inject":
                    raise RuntimeError("remote fault applied, degradation check timed out")
                return {"fault_recovered": True}

            drv_partial = LivePerfGateDriver(
                hosts=["127.0.0.1:9000"],
                nodes=["vm000"],
                workload_profile="smoke",
                ssh_user="azureuser",
                evidence=Evidence(troot / "ev-partial"),
                admin_client=_QuickAdmin(),
                mode_switcher=lambda _e: None,
                warp_executor=_quick_warp,
                collector_factory=lambda p: TelemetryCollector(["vm000"], p, interval_seconds=60.0, node_fetcher=lambda _n: {}),
                sleep_fn=lambda _s: None,
                readiness_waiter=lambda: None,
                fault_controller=_partial_inject_ctrl,
            )
            with self.assertRaises(RuntimeError):
                drv_partial.run_case("perf.chaos-degraded-foreground-abba")
            self.assertEqual(partial_calls, ["inject", "recover"])

            # [11] Unconfirmed recovery aborts immediately with cleanup_status=FAIL before subsequent phases.
            unrec_buckets: list[str] = []

            def _tracking_warp(method: str, **kwargs: object) -> dict:
                unrec_buckets.append(str(kwargs.get("bucket", "")))
                return _quick_warp(method)

            def _unrecovered_ctrl(action: str, _spec: dict) -> dict:
                if action == "inject":
                    return {"fault_injected": True, "degraded_pools": 1, "degraded_drives": 1}
                if action == "observe":
                    return {"healed_items": 10, "heal_errors": 0, "degraded_pools": 1, "degraded_drives": 1}
                return {"fault_recovered": False}

            def _exec_unrecovered(_cid: str, ev: Evidence) -> dict:
                drv = LivePerfGateDriver(
                    hosts=["127.0.0.1:9000"],
                    nodes=["vm000"],
                    workload_profile="smoke",
                    ssh_user="azureuser",
                    evidence=ev,
                    admin_client=_QuickAdmin(),
                    mode_switcher=lambda _e: None,
                    warp_executor=_tracking_warp,
                    collector_factory=lambda p: TelemetryCollector(["vm000"], p, interval_seconds=60.0, node_fetcher=lambda _n: {}),
                    sleep_fn=lambda _s: None,
                    readiness_waiter=lambda: None,
                    fault_controller=_unrecovered_ctrl,
                )
                return drv.run_case("perf.chaos-degraded-foreground-abba")

            receipt_unrec, _ = execute_perf_case(
                "perf.chaos-degraded-foreground-abba",
                troot / "unrec-artifacts",
                {"source_sha": "a" * 40, "binary_sha256": "b" * 64, "testing_commit": "c" * 40},
                executor=_exec_unrecovered,
            )
            self.assertEqual(receipt_unrec["verdict"], "FAIL")
            self.assertEqual(receipt_unrec["cleanup_status"], "FAIL")
            self.assertFalse(any("p3" in b or "p4" in b for b in unrec_buckets), unrec_buckets)

            # [12] Heal activity occurring ONLY in recovery callback (0 progress during foreground I/O) fails closed.
            clock_post = {"now": 10.0}

            def _post_only_warp(method: str, **_kwargs: object) -> dict:
                clock_post["now"] += 1.0
                _t.sleep(0.03)
                clock_post["now"] += 1.0
                return _quick_warp(method)

            def _post_only_heal_ctrl(action: str, _spec: dict) -> dict:
                if action == "inject":
                    return {"fault_injected": True, "degraded_pools": 1, "degraded_drives": 1}
                if action == "observe":
                    # Frozen at 5 during all foreground workloads!
                    return {"healed_items": 5, "heal_errors": 0, "degraded_pools": 1, "degraded_drives": 1}
                # Post-foreground recovery claims 99 healed items -> must NOT count!
                return {"healed_items_delta": 99, "fault_recovered": True}

            drv_post_heal = LivePerfGateDriver(
                hosts=["127.0.0.1:9000"],
                nodes=["vm000"],
                workload_profile="smoke",
                ssh_user="azureuser",
                evidence=Evidence(troot / "ev-post-heal"),
                admin_client=_QuickAdmin(),
                mode_switcher=lambda _e: None,
                warp_executor=_post_only_warp,
                collector_factory=lambda p: TelemetryCollector(["vm000"], p, interval_seconds=60.0, node_fetcher=lambda _n: {}),
                clock_fn=lambda: clock_post["now"],
                sleep_fn=lambda _s: None,
                readiness_waiter=lambda: None,
                fault_controller=_post_only_heal_ctrl,
            )
            obs_post_heal = drv_post_heal.run_case("perf.chaos-degraded-foreground-abba")
            ev_post_heal = evaluate_chaos_degraded_foreground_abba(obs_post_heal["phases"])
            self.assertFalse(ev_post_heal["passed"])
            self.assertEqual(ev_post_heal["chaos_anti_vacuity"]["ec_heal_healed_items_delta"], 0)
            self.assertTrue(any("healed 0 items" in f for f in ev_post_heal["failures"]), ev_post_heal["failures"])

            # [13] & [14] run_warp_workload uses sample timestamps / authoritative benchmark duration
            # instead of subprocess setup+teardown wall time.
            fake_raw_warp = troot / "fake-raw-warp.sh"
            fake_raw_warp.write_text(
                "#!/usr/bin/env bash\n"
                "set -euo pipefail\n"
                "BENCH=\"\"\n"
                "while [ $# -gt 0 ]; do\n"
                "  if [ \"$1\" = \"--benchdata\" ]; then BENCH=\"$2\"; shift 2; else shift; fi\n"
                "done\n"
                "sleep 0.25\n"
                "cat <<'CSV' > \"${BENCH}.csv\"\n"
                "start_ns,end_ns,bytes,http_status\n"
                "1000000000,1010000000,4096,200\n"
                "1050000000,1060000000,4096,200\n"
                "1100000000,1110000000,4096,200\n"
                "CSV\n",
                encoding="utf-8",
            )
            fake_raw_warp.chmod(0o755)
            raw_only_out = run_warp_workload(
                "put",
                hosts=["127.0.0.1:9000"],
                bucket="bkt",
                output_dir=troot / "raw-only-wl",
                object_size="4KiB",
                warp_bin=str(fake_raw_warp),
            )
            # Sample timestamp span is 0.11s (1.00s..1.11s), NOT >= 0.25s subprocess sleep,
            # and without independent benchmark bounds duration_seconds stays None!
            self.assertIsNone(raw_only_out["duration_seconds"])
            self.assertFalse(raw_only_out["benchmark_bounds_independent"])
            self.assertAlmostEqual(raw_only_out["sample_span_seconds"], 0.11, places=3)
            self.assertLess(raw_only_out["max_stall_secs"], 0.06)

        # [15] HEAD normalizes to STAT in both parse_warp_text_report and parse_warp_summary_json
        # while preserving method="head".
        stat_text = (
            "Report: STAT. Concurrency: 32. Ran: 1m\n"
            " * Average: 0.00 MiB/s, 9876.5 obj/s\n"
            " * Reqs: Avg: 1.8ms, 50%: 1.5ms, 90%: 2.4ms, 99%: 3.9ms, Fastest: 0.4ms, Slowest: 6.1ms\n"
        )
        parsed_head_text = parse_warp_text_report(stat_text, method="head", object_size="4KiB", concurrency=32)
        self.assertEqual(parsed_head_text["method"], "head")
        self.assertAlmostEqual(parsed_head_text["ops_per_sec"], 9876.5)
        self.assertAlmostEqual(parsed_head_text["latency_ms"]["p99"], 3.9)

        stat_json = json.dumps(
            {
                "total": {
                    "throughput": {"obj_per_sec": 111.0, "bytes_per_sec": 0.0},
                    "latencies": {"avg_ms": 9.0, "p50_ms": 8.0, "p90_ms": 12.0, "p99_ms": 20.0},
                    "total_requests": 111,
                },
                "by_op_type": {
                    "STAT": {
                        "throughput": {"obj_per_sec": 4321.0, "bytes_per_sec": 0.0, "measure_duration_millis": 10000},
                        "latencies": {"avg_ms": 1.2, "p50_ms": 1.0, "p90_ms": 2.0, "p99_ms": 3.2},
                        "total_requests": 43210,
                    }
                },
            }
        )
        parsed_head_json = parse_warp_summary_json(stat_json, method="head", object_size="4KiB", concurrency=32)
        self.assertEqual(parsed_head_json["method"], "head")
        self.assertAlmostEqual(parsed_head_json["ops_per_sec"], 4321.0)
        self.assertEqual(parsed_head_json["sample_count"], 43210)
        self.assertEqual(parsed_head_json["throughput_mib_s"], 0.0)

    def test_review_6587159242_per_workload_20way_peak_degraded_samples_gap_exclusion_and_bounds(self) -> None:
        import time as _t
        from scripts.validation_scanner_usage.client import Evidence, ProbeError

        # 1. [5119874081] Workload with < 20 active_workers or < 20 peak_in_flight fails closed even when
        # phase-wide worker_activity has 20 workers!
        serial_poll_phases = _healthy_chaos_degraded_phases()
        first_wl_id = serial_poll_phases[1]["workloads"][0]["workload_id"]
        serial_poll_phases[1]["admin_polling"]["workload_overlap"][first_wl_id]["peak_in_flight"] = 1
        res_serial_poll = evaluate_chaos_degraded_foreground_abba(serial_poll_phases)
        self.assertFalse(res_serial_poll["passed"])
        self.assertTrue(any("peak_in_flight 1 < required 20" in f for f in res_serial_poll["failures"]))

        one_worker_wl = _healthy_chaos_degraded_phases()
        one_worker_wl[1]["admin_polling"]["workload_overlap"][first_wl_id]["active_workers"] = 1
        res_one_wl = evaluate_chaos_degraded_foreground_abba(one_worker_wl)
        self.assertFalse(res_one_wl["passed"])
        self.assertTrue(any("had only 1 active Admin poller" in f for f in res_one_wl["failures"]))

        # 2. [5119874106] In-window heal samples reporting 0 degraded pools and 0 degraded drives fail closed
        # even if injection-time ec_heal_fault reported degraded_pools=1!
        healthy_fg_samples = _healthy_chaos_degraded_phases()
        for h_pt in healthy_fg_samples[1]["ec_heal_fault"]["heal_window_samples"]:
            h_pt["degraded_pools"] = 0
            h_pt["degraded_drives"] = 0
        res_healthy_fg = evaluate_chaos_degraded_foreground_abba(healthy_fg_samples)
        self.assertFalse(res_healthy_fg["passed"])
        self.assertTrue(
            any("neither degraded_pools nor degraded_drives > 0" in f for f in res_healthy_fg["failures"]),
            res_healthy_fg["failures"],
        )

        # 3. [5119874135] Live driver rejects observe callback omitting heal_errors (never fabricates 0)
        # and rolls back the injected fault cleanly.
        with tempfile.TemporaryDirectory() as tmp:
            troot = Path(tmp)
            missing_err_events: list[str] = []

            class _SlowAdmin:
                def __init__(self) -> None:
                    self.step = 0

                def admin(self, path: str, **_kwargs: object) -> dict:
                    self.step += 1
                    if path.endswith("/scanner?view=DETAIL"):
                        return _scanner_status_fixture(multiplier=self.step)
                    return {"usage_snapshot_complete": True}

                def s3(self, op: str, *_args: object, **_kwargs: object) -> dict:
                    if op == "list-buckets":
                        return {"Buckets": []}
                    if op == "list-object-versions":
                        return {"Versions": [], "DeleteMarkers": []}
                    return {}

            def _missing_heal_err_ctrl(action: str, _spec: dict) -> dict:
                missing_err_events.append(action)
                if action == "inject":
                    return {"fault_injected": True, "degraded_pools": 1, "degraded_drives": 1}
                if action == "observe":
                    # Omitted heal_errors!
                    return {"healed_items": 12, "degraded_pools": 1, "degraded_drives": 1}
                return {"fault_recovered": True}

            def _sleep_warp(method: str, **_kwargs: object) -> dict:
                _t.sleep(0.025)
                return {
                    "method": method,
                    "object_size": "4KiB",
                    "sample_count": 100,
                    "duration_seconds": 2.0,
                    "observed_window_start_secs": 0.0,
                    "observed_window_end_secs": 2.0,
                    "observed_span_secs": 2.0,
                    "max_stall_secs": 0.1,
                    "throughput_mib_s": 0.0 if method in {"head", "list"} else 100.0,
                    "ops_per_sec": 20000.0,
                    "error_count": 0,
                    "error_rate": 0.0,
                    "http_503_count": 0,
                    "latency_ms": {"p50": 1.0, "p90": 2.0, "p95": 2.5, "p99": 3.0, "p999": 4.0},
                }

            drv_missing_err = LivePerfGateDriver(
                hosts=["127.0.0.1:9000"],
                nodes=["vm000"],
                workload_profile="smoke",
                ssh_user="azureuser",
                evidence=Evidence(troot / "ev-missing-heal-err"),
                admin_client=_SlowAdmin(),
                mode_switcher=lambda _e: None,
                warp_executor=_sleep_warp,
                collector_factory=lambda p: TelemetryCollector(["vm000"], p, interval_seconds=60.0, node_fetcher=lambda _n: {}),
                sleep_fn=lambda _s: None,
                readiness_waiter=lambda: None,
                fault_controller=_missing_heal_err_ctrl,
            )
            with self.assertRaises(ProbeError) as ctx:
                drv_missing_err.run_case("perf.chaos-degraded-foreground-abba")
            self.assertIn("heal_errors", str(ctx.exception))
            self.assertEqual(missing_err_events[-1], "recover")

        # 4. [5119874146 & 5119677015] Inter-workload gap exclusion: Scanner/Heal progress occurring ONLY in
        # an inter-workload gap [6.0s..10.0s] between workload #0 [0..6s] and workload #1 [10..16s] must fail closed!
        gap_only_phases = _healthy_chaos_degraded_phases()
        b_phase = gap_only_phases[1]
        for idx, wl in enumerate(b_phase["workloads"]):
            ws = float(idx * 10)  # [0..6], [10..16], [20..26], [30..36] (4s gaps between workloads!)
            we = ws + 6.0
            wl["window_start_secs"] = ws
            wl["window_end_secs"] = we
            wl["observed_window_start_secs"] = ws
            wl["observed_window_end_secs"] = we
            b_phase["admin_polling"]["workload_overlap"][wl["workload_id"]]["window_start_secs"] = ws
            b_phase["admin_polling"]["workload_overlap"][wl["workload_id"]]["window_end_secs"] = we
        b_phase["progress_samples"] = []
        b_phase["ec_heal_fault"]["recovery_started_secs"] = 40.0
        # Inside each workload window [0..6] and [10..16], heal & scanner counters stay flat;
        # jump happens ONLY during the inter-workload gap at t=8.0s!
        b_phase["scanner_window_samples"] = [
            {"sampled_at_secs": 1.0, "objects_scanned": 600, "active_ops": 300},
            {"sampled_at_secs": 5.0, "objects_scanned": 600, "active_ops": 300},
            {"sampled_at_secs": 8.0, "objects_scanned": 1200, "active_ops": 600},
            {"sampled_at_secs": 11.0, "objects_scanned": 1200, "active_ops": 600},
            {"sampled_at_secs": 15.0, "objects_scanned": 1200, "active_ops": 600},
        ]
        b_phase["ec_heal_fault"]["heal_window_samples"] = [
            {"sampled_at_secs": 1.0, "healed_items": 10, "heal_errors": 0, "degraded_pools": 1, "degraded_drives": 1},
            {"sampled_at_secs": 5.0, "healed_items": 10, "heal_errors": 0, "degraded_pools": 1, "degraded_drives": 1},
            {"sampled_at_secs": 8.0, "healed_items": 50, "heal_errors": 0, "degraded_pools": 1, "degraded_drives": 1},
            {"sampled_at_secs": 11.0, "healed_items": 50, "heal_errors": 0, "degraded_pools": 1, "degraded_drives": 1},
            {"sampled_at_secs": 15.0, "healed_items": 50, "heal_errors": 0, "degraded_pools": 1, "degraded_drives": 1},
        ]
        res_gap_only = evaluate_chaos_degraded_foreground_abba(gap_only_phases)
        self.assertFalse(res_gap_only["passed"])
        self.assertTrue(any("did not advance within foreground workload" in f for f in res_gap_only["failures"]))
        self.assertTrue(any("healed 0 items" in f for f in res_gap_only["failures"]))

        # 5. [5119874169] Raw samples without independent benchmark bounds keep inter-sample metrics,
        # omit observed_window_* and observed_span_secs, and do NOT grant full-window stall qualification.
        one_sec_samples = parse_warp_json_samples(
            json.dumps(
                [
                    {"start_ns": 0, "end_ns": 10_000_000, "bytes": 4096},
                    {"start_ns": 500_000_000, "end_ns": 510_000_000, "bytes": 4096},
                    {"start_ns": 990_000_000, "end_ns": 1_000_000_000, "bytes": 4096},
                ]
            ),
            method="put",
            object_size="4KiB",
            concurrency=4,
        )
        self.assertFalse(one_sec_samples["benchmark_bounds_independent"])
        self.assertIsNone(one_sec_samples["duration_seconds"])
        self.assertNotIn("observed_span_secs", one_sec_samples)
        self.assertNotIn("observed_window_start_secs", one_sec_samples)
        self.assertNotIn("observed_window_end_secs", one_sec_samples)
        self.assertAlmostEqual(one_sec_samples["max_stall_secs"], 0.5, places=2)

        unbounded_raw_phases = _healthy_chaos_degraded_phases(include_stall_telemetry=True)
        unbounded_raw_phases[1]["progress_samples"] = [
            pt for pt in unbounded_raw_phases[1]["progress_samples"] if pt.get("method") != "put"
        ]
        put_wl = unbounded_raw_phases[1]["workloads"][0]
        put_wl["benchmark_bounds_independent"] = False
        put_wl["duration_seconds"] = None
        put_wl.pop("window_start_secs", None)
        put_wl.pop("window_end_secs", None)
        put_wl["observed_window_start_secs"] = 0.0
        put_wl["observed_window_end_secs"] = 1.0
        put_wl["observed_span_secs"] = 1.0
        put_wl["max_stall_secs"] = 0.5
        res_unbounded_raw = evaluate_chaos_degraded_foreground_abba(unbounded_raw_phases)
        self.assertFalse(res_unbounded_raw["passed"])
        self.assertFalse(res_unbounded_raw["stall_summary"]["stall_telemetry_present"])
        self.assertTrue(
            any("lacks independently measured benchmark duration/window bounds" in f for f in res_unbounded_raw["failures"]),
            res_unbounded_raw["failures"],
        )

    def test_review_6587391543_per_workload_overlap_hung_sampler_benchmark_bounds_and_rates(self) -> None:
        import threading
        import time as _t
        from scripts.validation_scanner_usage.client import Evidence, ProbeError

        # 1. [5120080457] Scanner advancing only during PUT and Heal advancing only during GET
        # (leaving HEAD/LIST without both, or non-overlapping intervals within PUT) must fail closed!
        split_activity = _healthy_chaos_degraded_phases()
        b_ph = split_activity[1]
        put_wid = b_ph["workloads"][0]["workload_id"]
        get_wid = b_ph["workloads"][1]["workload_id"]
        for pt in b_ph["scanner_window_samples"]:
            if pt.get("workload_id") != put_wid:
                pt["objects_scanned"] = 900
                pt["active_ops"] = 450
        for pt in b_ph["ec_heal_fault"]["heal_window_samples"]:
            if pt.get("workload_id") != get_wid:
                pt["healed_items"] = 112
        res_split = evaluate_chaos_degraded_foreground_abba(split_activity)
        self.assertFalse(res_split["passed"])
        self.assertTrue(any(get_wid in f and "Scanner" in f for f in res_split["failures"]), res_split["failures"])
        self.assertTrue(any(put_wid in f and "healed 0 items" in f for f in res_split["failures"]), res_split["failures"])

        # Non-overlapping advancing Scanner [0.1..2.0] and degraded Heal [3.5..5.9] within the same PUT workload fails closed!
        disjoint_sub = _healthy_chaos_degraded_phases()
        b_dis = disjoint_sub[1]
        b_dis["scanner_window_samples"] = [
            pt for pt in b_dis["scanner_window_samples"] if pt.get("workload_id") != put_wid
        ] + [
            {"workload_id": put_wid, "sampled_start_secs": 0.1, "sampled_at_secs": 0.2, "objects_scanned": 600, "active_ops": 300},
            {"workload_id": put_wid, "sampled_start_secs": 1.9, "sampled_at_secs": 2.0, "objects_scanned": 750, "active_ops": 375},
            {"workload_id": put_wid, "sampled_start_secs": 5.8, "sampled_at_secs": 5.9, "objects_scanned": 750, "active_ops": 375},
        ]
        b_dis["ec_heal_fault"]["heal_window_samples"] = [
            pt for pt in b_dis["ec_heal_fault"]["heal_window_samples"] if pt.get("workload_id") != put_wid
        ] + [
            {"workload_id": put_wid, "sampled_start_secs": 0.1, "sampled_at_secs": 0.2, "healed_items": 100, "heal_errors": 0, "degraded_pools": 1, "degraded_drives": 1},
            {"workload_id": put_wid, "sampled_start_secs": 3.4, "sampled_at_secs": 3.5, "healed_items": 100, "heal_errors": 0, "degraded_pools": 1, "degraded_drives": 1},
            {"workload_id": put_wid, "sampled_start_secs": 5.8, "sampled_at_secs": 5.9, "healed_items": 112, "heal_errors": 0, "degraded_pools": 1, "degraded_drives": 1},
        ]
        b_dis["scanner_window_samples"].sort(key=lambda r: r["sampled_at_secs"])
        b_dis["ec_heal_fault"]["heal_window_samples"].sort(key=lambda r: r["sampled_at_secs"])
        res_disjoint = evaluate_chaos_degraded_foreground_abba(disjoint_sub)
        self.assertFalse(res_disjoint["passed"])
        self.assertTrue(
            any("advancing Scanner and degraded EC Heal intervals did not overlap" in f for f in res_disjoint["failures"]),
            res_disjoint["failures"],
        )

        # 2. [5120080471] Hung _ChaosActivitySampler thread surviving stop() join timeout returns fatal
        # stop error, shuts down polling, runs recovery, and aborts before advancing phases.
        obs_entered = threading.Event()
        obs_release = threading.Event()
        hung_sampler_events: list[str] = []
        hung_sampler_buckets: list[str] = []

        class _FastAdmin:
            def __init__(self) -> None:
                self.step = 0

            def admin(self, path: str, **_kwargs: object) -> dict:
                self.step += 1
                if path.endswith("/scanner?view=DETAIL"):
                    return _scanner_status_fixture(multiplier=self.step)
                return {"usage_snapshot_complete": True}

            def s3(self, op: str, *_args: object, **_kwargs: object) -> dict:
                if op == "list-buckets":
                    return {"Buckets": []}
                if op == "list-object-versions":
                    return {"Versions": [], "DeleteMarkers": []}
                return {}

        def _hung_observe_ctrl(action: str, _spec: dict) -> dict:
            hung_sampler_events.append(action)
            if action == "inject":
                return {"fault_injected": True, "degraded_pools": 1, "degraded_drives": 1}
            if action == "observe":
                obs_entered.set()
                obs_release.wait(timeout=5.0)
                return {"healed_items": 10, "heal_errors": 0, "degraded_pools": 1, "degraded_drives": 1}
            return {"fault_recovered": True}

        def _sampler_wait_warp(method: str, **kwargs: object) -> dict:
            hung_sampler_buckets.append(str(kwargs.get("bucket", "")))
            if "perf-chaos-b-" in str(kwargs.get("bucket", "")):
                obs_entered.wait(timeout=1.0)
            return {
                "method": method,
                "object_size": "4KiB",
                "sample_count": 50,
                "duration_seconds": 1.0,
                "observed_window_start_secs": 0.0,
                "observed_window_end_secs": 1.0,
                "observed_span_secs": 1.0,
                "max_stall_secs": 0.1,
                "throughput_mib_s": 0.0 if method in {"head", "list"} else 100.0,
                "ops_per_sec": 20000.0,
                "error_count": 0,
                "error_rate": 0.0,
                "http_503_count": 0,
                "latency_ms": {"p50": 1.0, "p90": 2.0, "p95": 2.5, "p99": 3.0, "p999": 4.0},
            }

        try:
            with tempfile.TemporaryDirectory() as tmp:
                drv_hung_sampler = LivePerfGateDriver(
                    hosts=["127.0.0.1:9000"],
                    nodes=["vm000"],
                    workload_profile="smoke",
                    ssh_user="azureuser",
                    evidence=Evidence(Path(tmp) / "ev-hung-sampler"),
                    admin_client=_FastAdmin(),
                    mode_switcher=lambda _e: None,
                    warp_executor=_sampler_wait_warp,
                    collector_factory=lambda p: TelemetryCollector(["vm000"], p, interval_seconds=60.0, node_fetcher=lambda _n: {}),
                    sleep_fn=lambda _s: None,
                    readiness_waiter=lambda: None,
                    fault_controller=_hung_observe_ctrl,
                    poller_join_timeout_seconds=0.05,
                )
                with self.assertRaises(ProbeError) as ctx:
                    drv_hung_sampler.run_case("perf.chaos-degraded-foreground-abba")
                self.assertEqual(ctx.exception.verdict, "FAIL")
                self.assertEqual(ctx.exception.cleanup_status, "FAIL")
                self.assertIn("_ChaosActivitySampler", str(ctx.exception))
                self.assertEqual(hung_sampler_events[-1], "recover")
                self.assertFalse(any("p3" in b or "p4" in b for b in hung_sampler_buckets))
        finally:
            obs_release.set()

        # 3. [5120080476] Wrapper setup/teardown vs translated measured Warp benchmark bounds:
        # (a) Unaligned wrapper (wrapper took 12s while measured benchmark duration was 2s without start/end anchor) fails closed.
        clock_unaligned = {"now": 100.0}

        def _unaligned_wrapper_warp(method: str, **_kwargs: object) -> dict:
            clock_unaligned["now"] += 12.0  # 10s setup + 2s benchmark, no benchmark_start_s/offset!
            return {
                "method": method,
                "object_size": "4KiB",
                "sample_count": 100,
                "duration_seconds": 2.0,
                "observed_window_start_secs": 0.0,
                "observed_window_end_secs": 2.0,
                "observed_span_secs": 2.0,
                "max_stall_secs": 0.1,
                "throughput_mib_s": 0.0 if method in {"head", "list"} else 100.0,
                "ops_per_sec": 20000.0,
                "error_count": 0,
                "error_rate": 0.0,
                "http_503_count": 0,
                "latency_ms": {"p50": 1.0, "p90": 2.0, "p95": 2.5, "p99": 3.0, "p999": 4.0},
            }

        with tempfile.TemporaryDirectory() as tmp:
            drv_unaligned = LivePerfGateDriver(
                hosts=["127.0.0.1:9000"],
                nodes=["vm000"],
                workload_profile="smoke",
                ssh_user="azureuser",
                evidence=Evidence(Path(tmp) / "ev-unaligned"),
                admin_client=_FastAdmin(),
                mode_switcher=lambda _e: None,
                warp_executor=_unaligned_wrapper_warp,
                collector_factory=lambda p: TelemetryCollector(["vm000"], p, interval_seconds=60.0, node_fetcher=lambda _n: {}),
                clock_fn=lambda: clock_unaligned["now"],
                sleep_fn=lambda _s: None,
                readiness_waiter=lambda: None,
                fault_controller=lambda act, _s: (
                    {"fault_injected": True, "degraded_pools": 1, "degraded_drives": 1}
                    if act == "inject"
                    else (
                        {"healed_items": 10, "heal_errors": 0, "degraded_pools": 1, "degraded_drives": 1}
                        if act == "observe"
                        else {"fault_recovered": True}
                    )
                ),
            )
            obs_unaligned = drv_unaligned.run_case("perf.chaos-degraded-foreground-abba")
            ev_unaligned = evaluate_chaos_degraded_foreground_abba(obs_unaligned["phases"])
            self.assertFalse(ev_unaligned["passed"])
            self.assertTrue(
                any("wrapper setup/teardown bounds rejected" in f for f in ev_unaligned["failures"]),
                ev_unaligned["failures"],
            )

            # (b) Setup-only Scanner/Heal progress ([0..8s] setup, idle during translated [8..10s] benchmark) fails closed!
            clock_setup = {"now": 0.0}
            in_bench_flag = {"active": False, "bench_observes": 0}
            setup_healed = {"n": 10}
            setup_scan_mult = {"m": 1}

            class _SetupOnlyAdmin:
                def admin(self, path: str, **_kwargs: object) -> dict:
                    _t.sleep(0.002)
                    if path.endswith("/scanner?view=DETAIL"):
                        if not in_bench_flag["active"]:
                            setup_scan_mult["m"] += 1
                        return _scanner_status_fixture(multiplier=setup_scan_mult["m"])
                    return {"usage_snapshot_complete": True}

                def s3(self, op: str, *_args: object, **_kwargs: object) -> dict:
                    if op == "list-buckets":
                        return {"Buckets": []}
                    if op == "list-object-versions":
                        return {"Versions": [], "DeleteMarkers": []}
                    return {}

            def _setup_only_fault(action: str, _spec: dict) -> dict:
                if action == "inject":
                    return {"fault_injected": True, "degraded_pools": 1, "degraded_drives": 1}
                if action == "observe":
                    if not in_bench_flag["active"]:
                        setup_healed["n"] += 4
                    else:
                        in_bench_flag["bench_observes"] += 1
                    return {
                        "healed_items": setup_healed["n"],
                        "heal_errors": 0,
                        "degraded_pools": 1,
                        "degraded_drives": 1,
                    }
                return {"fault_recovered": True}

            def _setup_plus_bench_warp(method: str, **kwargs: object) -> dict:
                is_mode_b = "perf-chaos-b-" in str(kwargs.get("bucket", ""))
                p_wall_s = 1_800_000_000.0
                # 8.0s fixture setup where Scanner/Heal advance
                in_bench_flag["active"] = False
                for _ in range(3):
                    _t.sleep(0.008)
                    clock_setup["now"] += 8.0 / 3.0
                # 2.0s measured benchmark window where Scanner/Heal are IDLE!
                in_bench_flag["bench_observes"] = 0
                in_bench_flag["active"] = True
                for step_i in range(3):
                    clock_setup["now"] += 2.0 / 3.0
                    _t.sleep(0.01)
                    if is_mode_b and step_i == 2:
                        wait_until = _t.monotonic() + 0.5
                        while in_bench_flag["bench_observes"] < 2 and _t.monotonic() < wait_until:
                            _t.sleep(0.004)
                in_bench_flag["active"] = False
                return {
                    "method": method,
                    "object_size": "4KiB",
                    "sample_count": 100,
                    "duration_seconds": 2.0,
                    "process_wall_start_s": p_wall_s,
                    "process_wall_end_s": p_wall_s + 10.0,
                    "benchmark_start_s": p_wall_s + 8.0,
                    "benchmark_end_s": p_wall_s + 10.0,
                    "observed_window_start_secs": p_wall_s + 8.0,
                    "observed_window_end_secs": p_wall_s + 10.0,
                    "observed_span_secs": 2.0,
                    "max_stall_secs": 0.1,
                    "throughput_mib_s": 0.0 if method in {"head", "list"} else 100.0,
                    "ops_per_sec": 20000.0,
                    "error_count": 0,
                    "error_rate": 0.0,
                    "http_503_count": 0,
                    "latency_ms": {"p50": 1.0, "p90": 2.0, "p95": 2.5, "p99": 3.0, "p999": 4.0},
                }

            drv_setup_only = LivePerfGateDriver(
                hosts=["127.0.0.1:9000"],
                nodes=["vm000"],
                workload_profile="smoke",
                ssh_user="azureuser",
                evidence=Evidence(Path(tmp) / "ev-setup-only"),
                admin_client=_SetupOnlyAdmin(),
                mode_switcher=lambda _e: None,
                warp_executor=_setup_plus_bench_warp,
                collector_factory=lambda p: TelemetryCollector(["vm000"], p, interval_seconds=60.0, node_fetcher=lambda _n: {}),
                clock_fn=lambda: clock_setup["now"],
                sleep_fn=lambda _s: None,
                readiness_waiter=lambda: None,
                fault_controller=_setup_only_fault,
            )
            obs_setup_only = drv_setup_only.run_case("perf.chaos-degraded-foreground-abba")
            ev_setup_only = evaluate_chaos_degraded_foreground_abba(obs_setup_only["phases"])
            self.assertFalse(ev_setup_only["passed"])
            self.assertTrue(
                any("healed 0 items" in f for f in ev_setup_only["failures"]),
                ev_setup_only["failures"],
            )
            self.assertTrue(
                any("Scanner" in f and "did not advance" in f for f in ev_setup_only["failures"]),
                ev_setup_only["failures"],
            )

        # 4. [5120080490] Explicit run_start_s/run_end_s (without duration_seconds) uses effective_run_dur (60s)
        # as the throughput & ops/s denominator instead of the 0.1s sample span!
        two_ops_in_60s = parse_warp_json_samples(
            json.dumps(
                [
                    {"start_ns": 1_000_000_000, "end_ns": 1_010_000_000, "bytes": 1048576, "http_status": 200},
                    {"start_ns": 1_100_000_000, "end_ns": 1_110_000_000, "bytes": 1048576, "http_status": 200},
                ]
            ),
            method="put",
            object_size="1MiB",
            concurrency=4,
            run_start_s=1.0,
            run_end_s=61.0,
        )
        self.assertAlmostEqual(two_ops_in_60s["duration_seconds"], 60.0, places=3)
        self.assertAlmostEqual(two_ops_in_60s["ops_per_sec"], 2.0 / 60.0, places=6)
        self.assertAlmostEqual(two_ops_in_60s["throughput_mib_s"], 2.0 / 60.0, places=6)

    def test_chaos_overlap_window_bounds_evidence_free_sampler_and_post_drain_concurrency(self) -> None:
        import http.server
        import socketserver
        import threading
        import time as _t
        from scripts.perf_gate.runner import _ChaosActivitySampler
        from scripts.validation_scanner_usage.client import Client, Evidence

        # 1. [5120986065] Offline evaluator rejects admin_polling.workload_overlap counters whose
        # window_start_secs/window_end_secs are missing or belong to an unrelated period.
        shifted_ov = _healthy_chaos_degraded_phases()
        put_wid = shifted_ov[1]["workloads"][0]["workload_id"]
        shifted_ov[1]["admin_polling"]["workload_overlap"][put_wid]["window_start_secs"] = 50.0
        shifted_ov[1]["admin_polling"]["workload_overlap"][put_wid]["window_end_secs"] = 56.0
        shifted_ov[1]["admin_polling"]["workload_overlap"][put_wid]["concurrent_20way_intervals"] = [[50.1, 55.9]]
        res_shifted_ov = evaluate_chaos_degraded_foreground_abba(shifted_ov)
        self.assertFalse(res_shifted_ov["passed"])
        self.assertTrue(
            any("does not match workload benchmark phase bounds" in f for f in res_shifted_ov["failures"]),
            res_shifted_ov["failures"],
        )

        missing_ov_bounds = _healthy_chaos_degraded_phases()
        del missing_ov_bounds[1]["admin_polling"]["workload_overlap"][put_wid]["window_start_secs"]
        res_missing_ov = evaluate_chaos_degraded_foreground_abba(missing_ov_bounds)
        self.assertFalse(res_missing_ov["passed"])
        self.assertTrue(
            any("window_start_secs" in f for f in res_missing_ov["failures"]),
            res_missing_ov["failures"],
        )

        # 2. [5120986116] 20 overlapping setup polls draining across benchmark start followed by
        # serial benchmark polls (even across all 20 workers taking turns one at a time) report
        # post-drain clipped peak_in_flight == 1 (< 20) instead of inheriting setup concurrency 20!
        manual_clock = {"now": 0.0}
        poller = AdminSnapshotPoller(
            object(),
            concurrency=20,
            interval_seconds=0.01,
            clock_fn=lambda: manual_clock["now"],
            time_origin=0.0,
        )
        poller._worker_stats = [
            {
                "worker_id": idx,
                "requests_completed": 2,
                "foreground_requests_completed": 0,
                "error_count": 0,
                "first_start_secs": 1.0,
                "last_end_secs": 9.9,
            }
            for idx in range(20)
        ]
        poller.enter_foreground_window("wl-bench", 0.0)
        # Setup [0..5.0s]: all 20 workers start overlapping setup polls at t=1.0s and drain at t=5.2s
        # (200ms after benchmark window [5.0s..10.0s] begins).
        start_seqs: list[int] = []
        for idx in range(20):
            start_seqs.append(poller._next_seq_locked())
        for idx in range(20):
            end_seq = poller._next_seq_locked()
            poller._poll_events.append((idx, 1.0, start_seqs[idx], 5.2, end_seq, True))
        # Benchmark post-drain [5.3s..9.9s]: all 20 workers execute strictly SERIALLY (concurrency == 1).
        for idx in range(20):
            rs = 5.3 + idx * 0.2
            re_s = rs + 0.1
            s_sq = poller._next_seq_locked()
            e_sq = poller._next_seq_locked()
            poller._poll_events.append((idx, rs, s_sq, re_s, e_sq, True))
        poller.exit_foreground_window("wl-bench", 10.0)
        poller.refine_foreground_window("wl-bench", 5.0, 10.0)
        p_stats = poller.stop()
        ov_bench = p_stats["workload_overlap"]["wl-bench"]
        self.assertEqual(ov_bench["window_start_secs"], 5.0)
        self.assertEqual(ov_bench["window_end_secs"], 10.0)
        self.assertEqual(ov_bench["requests_completed"], 20)
        self.assertEqual(ov_bench["active_workers"], 20)
        self.assertEqual(
            ov_bench["peak_in_flight"],
            1,
            "Setup polls draining into benchmark start must not inflate benchmark peak_in_flight",
        )

        # 3. [5120986100] Live Client _ChaosActivitySampler uses evidence-free V5 read path
        # (0 Evidence.save files written) and bounds retained samples per workload.
        scan_counter = {"n": 0}
        counter_lock = threading.Lock()

        class _V5SamplerHandler(http.server.BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                with counter_lock:
                    # First 10 polls flat (tests steady-state O(1) coalescing), then 30 advancing steps.
                    scan_counter["n"] += 1
                    mult = 1 if scan_counter["n"] <= 10 else (scan_counter["n"] - 9)
                body = json.dumps(_scanner_status_fixture(multiplier=mult)).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_args: object) -> None:
                return

        class _FastQueueServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
            daemon_threads = True
            request_queue_size = 64

        srv = _FastQueueServer(("127.0.0.1", 0), _V5SamplerHandler)
        srv_port = srv.server_address[1]
        srv_thread = threading.Thread(target=srv.serve_forever, daemon=True)
        srv_thread.start()
        try:
            with tempfile.TemporaryDirectory() as tmp:
                ev_dir = Path(tmp) / "sampler-ev"
                sampler_ev = Evidence(ev_dir)
                live_client = Client(
                    [f"http://127.0.0.1:{srv_port + 1}"],
                    [f"http://127.0.0.1:{srv_port}"],
                    sampler_ev,
                    environment={
                        "RUSTFS_ACCESS_KEY": "ak",
                        "RUSTFS_SECRET_KEY": "sk",
                    },
                )
                heal_step = {"n": 0}

                def _fast_obs(_act: str, _sp: dict) -> dict:
                    heal_step["n"] += 1
                    h_val = 10 if heal_step["n"] <= 10 else (10 + heal_step["n"] - 10)
                    return {
                        "healed_items": h_val,
                        "heal_errors": 0,
                        "degraded_pools": 1,
                        "degraded_drives": 1,
                    }

                t_origin = _t.monotonic()
                sampler = _ChaosActivitySampler(
                    admin=live_client,
                    fault_controller=_fast_obs,
                    spec={"group": 1, "phase": 2},
                    phase_start=t_origin,
                    clock_fn=_t.monotonic,
                    interval_seconds=0.001,
                    max_samples_per_workload=12,
                )
                sampler.start()
                sampler.enter_workload("wl-live", 0.0)
                deadline = _t.monotonic() + 2.0
                while heal_step["n"] < 35 and _t.monotonic() < deadline:
                    _t.sleep(0.002)
                sampler.exit_workload("wl-live")
                s_res = sampler.stop()
                self.assertIsNone(s_res["fatal_error"])
                self.assertTrue(s_res["stopped_cleanly"])
                self.assertEqual(
                    sampler_ev.sequence,
                    0,
                    "Live _ChaosActivitySampler must not write one Evidence.save JSON file per request",
                )
                self.assertGreaterEqual(s_res["polls_completed"], 30)
                self.assertLessEqual(len(s_res["scanner_window_samples"]), 12)
                self.assertLessEqual(len(s_res["heal_window_samples"]), 12)
                self.assertGreater(
                    s_res["scanner_window_samples"][-1]["objects_scanned"],
                    s_res["scanner_window_samples"][0]["objects_scanned"],
                )
        finally:
            srv.shutdown()
            srv.server_close()

        # Verify smallest-gap steady-state thinning retains >= 2 in-benchmark checkpoints even when
        # setup [0..8s] had 10 advancing transitions and benchmark [8..10s] had 25 flat polls under a cap of 16.
        thin_sampler = _ChaosActivitySampler(
            admin=object(),
            fault_controller=lambda _a, _s: {},
            spec={"group": 1, "phase": 2},
            phase_start=0.0,
            clock_fn=lambda: 0.0,
            max_samples_per_workload=16,
        )
        for idx in range(10):
            ts = idx * 0.7
            thin_sampler._commit_pair_locked(
                "wl-thin",
                {"workload_id": "wl-thin", "sampled_start_secs": ts, "sampled_at_secs": ts + 0.05, "objects_scanned": 100 + idx * 10, "active_ops": 50 + idx * 5},
                {"workload_id": "wl-thin", "sampled_start_secs": ts, "sampled_at_secs": ts + 0.05, "healed_items": 10 + idx, "heal_errors": 0, "degraded_pools": 1, "degraded_drives": 1},
            )
        for idx in range(25):
            ts = 8.0 + idx * 0.075
            thin_sampler._commit_pair_locked(
                "wl-thin",
                {"workload_id": "wl-thin", "sampled_start_secs": ts, "sampled_at_secs": ts + 0.02, "objects_scanned": 190, "active_ops": 95},
                {"workload_id": "wl-thin", "sampled_start_secs": ts, "sampled_at_secs": ts + 0.02, "healed_items": 19, "heal_errors": 0, "degraded_pools": 1, "degraded_drives": 1},
            )
        retained_thin = thin_sampler._samples_by_workload["wl-thin"]
        self.assertLessEqual(len(retained_thin), 16)
        in_bench_thin = [s for s, _h in retained_thin if s["sampled_start_secs"] >= 8.0 - 1e-6]
        self.assertGreaterEqual(len(in_bench_thin), 2)

        # 4. [5120080457] Alternating objects_scanned / active_ops steps without a joint advancing
        # Scanner interval cannot bypass per-workload Scanner-Heal overlap verification, and
        # untagged samples across overlapping workload windows fail closed.
        alt_steps = _healthy_chaos_degraded_phases()
        b_alt = alt_steps[1]
        b_alt["scanner_window_samples"] = [
            pt for pt in b_alt["scanner_window_samples"] if pt.get("workload_id") != put_wid
        ] + [
            {"workload_id": put_wid, "sampled_start_secs": 0.1, "sampled_at_secs": 0.2, "objects_scanned": 600, "active_ops": 300},
            {"workload_id": put_wid, "sampled_start_secs": 1.0, "sampled_at_secs": 1.1, "objects_scanned": 700, "active_ops": 300},
            {"workload_id": put_wid, "sampled_start_secs": 2.0, "sampled_at_secs": 2.1, "objects_scanned": 700, "active_ops": 350},
        ]
        b_alt["scanner_window_samples"].sort(key=lambda r: r["sampled_at_secs"])
        res_alt = evaluate_chaos_degraded_foreground_abba(alt_steps)
        self.assertFalse(res_alt["passed"])
        self.assertTrue(
            any("lacked a positive-duration Scanner interval" in f for f in res_alt["failures"]),
            res_alt["failures"],
        )

        # Duplicate workload_id across two Mode B workloads fails closed in chaos_failures
        # without collapsing both workloads into a single dict slot.
        dup_id_phases = _healthy_chaos_degraded_phases()
        dup_id_phases[1]["workloads"][1]["workload_id"] = put_wid
        res_dup_id = evaluate_chaos_degraded_foreground_abba(dup_id_phases)
        self.assertFalse(res_dup_id["passed"])
        self.assertTrue(
            any("duplicate workload identity" in f for f in res_dup_id["failures"]),
            res_dup_id["failures"],
        )

        # Untagged samples overlapping multiple workload windows fail closed instead of guessing.
        ov_untagged = _healthy_chaos_degraded_phases()
        ov_untagged[1]["workloads"][1]["window_start_secs"] = 0.0
        ov_untagged[1]["workloads"][1]["window_end_secs"] = 6.0
        ov_untagged[1]["admin_polling"]["workload_overlap"][ov_untagged[1]["workloads"][1]["workload_id"]][
            "window_start_secs"
        ] = 0.0
        ov_untagged[1]["admin_polling"]["workload_overlap"][ov_untagged[1]["workloads"][1]["workload_id"]][
            "window_end_secs"
        ] = 6.0
        ov_untagged[1]["admin_polling"]["workload_overlap"][ov_untagged[1]["workloads"][1]["workload_id"]][
            "concurrent_20way_intervals"
        ] = [[0.05, 5.95]]
        for pt in ov_untagged[1]["scanner_window_samples"]:
            pt.pop("workload_id", None)
        res_ov_untagged = evaluate_chaos_degraded_foreground_abba(ov_untagged)
        self.assertFalse(res_ov_untagged["passed"])
        self.assertTrue(
            any("overlaps multiple workload windows" in f for f in res_ov_untagged["failures"]),
            res_ov_untagged["failures"],
        )

    def test_review_6588618277_all_twelve_engineering_hardening_checks(self) -> None:
        import http.server
        import socketserver
        import threading
        import time as _t
        from scripts.perf_gate.runner import (
            _ChaosActivitySampler,
            _fetch_consistent_scanner_status,
            _fetch_live_v5_admin_json,
        )
        from scripts.validation_scanner_usage.client import Client, Evidence, ProbeError

        # 1. [5121119359] Consistent throughput units: GET baseline 850 MiB/s vs Mode B 0 MiB/s
        # with 3,264 ops/s must FAIL zero-byte throughput instead of passing 3264/850 == 3.84!
        unit_mix = _healthy_chaos_degraded_phases()
        for p in unit_mix:
            for wl in p["workloads"]:
                if wl["method"] == "get":
                    if p["mode"] == "A":
                        wl["throughput_mib_s"] = 850.0
                        wl["ops_per_sec"] = 3400.0
                    else:
                        wl["throughput_mib_s"] = 0.0
                        wl["ops_per_sec"] = 3264.0
        res_unit_mix = evaluate_chaos_degraded_foreground_abba(unit_mix)
        self.assertFalse(res_unit_mix["passed"])
        self.assertTrue(
            any("positive byte throughput_mib_s > 0" in f for f in res_unit_mix["failures"]),
            res_unit_mix["failures"],
        )

        # 2. [5121119373] Summary parsers mark synthesized P95/P99.9 percentiles and chaos gate rejects them.
        synth_sum = parse_warp_summary_json(
            json.dumps(
                {
                    "total": {
                        "throughput": {"obj_per_sec": 500.0, "bytes_per_sec": 10 * 1024 * 1024},
                        "latencies": {"avg_ms": 2.0, "p50_ms": 1.5, "p90_ms": 3.0, "p99_ms": 6.0, "max_ms": 40.0},
                        "total_requests": 500,
                    }
                }
            ),
            method="get",
            object_size="4KiB",
            concurrency=16,
        )
        self.assertEqual(synth_sum["synthesized_percentiles"], ["p95", "p999"])
        synth_phases = _healthy_chaos_degraded_phases()
        synth_phases[0]["workloads"][1]["synthesized_percentiles"] = ["p95", "p999"]
        res_synth = evaluate_chaos_degraded_foreground_abba(synth_phases)
        self.assertFalse(res_synth["passed"])
        self.assertTrue(
            any("requires measured percentiles, not synthesized" in f for f in res_synth["failures"]),
            res_synth["failures"],
        )

        # 3. [5121119379] 20-way Admin polling burst [0.05..1.5s] disjoint from advancing Scanner/Heal [2.5..5.9s] fails!
        disjoint_triple = _healthy_chaos_degraded_phases()
        put_wid = disjoint_triple[1]["workloads"][0]["workload_id"]
        disjoint_triple[1]["admin_polling"]["workload_overlap"][put_wid]["concurrent_20way_intervals"] = [[0.05, 1.5]]
        disjoint_triple[1]["scanner_window_samples"] = [
            pt for pt in disjoint_triple[1]["scanner_window_samples"] if pt.get("workload_id") != put_wid
        ] + [
            {"workload_id": put_wid, "sampled_start_secs": 2.5, "sampled_at_secs": 2.6, "objects_scanned": 600, "active_ops": 300},
            {"workload_id": put_wid, "sampled_start_secs": 5.8, "sampled_at_secs": 5.9, "objects_scanned": 750, "active_ops": 375},
        ]
        disjoint_triple[1]["ec_heal_fault"]["heal_window_samples"] = [
            pt for pt in disjoint_triple[1]["ec_heal_fault"]["heal_window_samples"] if pt.get("workload_id") != put_wid
        ] + [
            {"workload_id": put_wid, "sampled_start_secs": 2.5, "sampled_at_secs": 2.6, "healed_items": 100, "heal_errors": 0, "degraded_pools": 1, "degraded_drives": 1},
            {"workload_id": put_wid, "sampled_start_secs": 5.8, "sampled_at_secs": 5.9, "healed_items": 112, "heal_errors": 0, "degraded_pools": 1, "degraded_drives": 1},
        ]
        disjoint_triple[1]["scanner_window_samples"].sort(key=lambda r: r["sampled_at_secs"])
        disjoint_triple[1]["ec_heal_fault"]["heal_window_samples"].sort(key=lambda r: r["sampled_at_secs"])
        res_triple = evaluate_chaos_degraded_foreground_abba(disjoint_triple)
        self.assertFalse(res_triple["passed"])
        self.assertTrue(
            any("20-way Admin polling, advancing Scanner and degraded EC Heal intervals did not overlap" in f for f in res_triple["failures"]),
            res_triple["failures"],
        )

        # 4. [5121119386] Mismatched workload sizes across ABBA phases (put:4KiB in phases 1-2, put:4MiB in phases 3-4) fails!
        mismatched_matrix = _healthy_chaos_degraded_phases()
        for ph_idx in (2, 3):
            mismatched_matrix[ph_idx]["workloads"][0]["object_size"] = "4MiB"
        res_matrix = evaluate_chaos_degraded_foreground_abba(mismatched_matrix)
        self.assertFalse(res_matrix["passed"])
        self.assertTrue(
            any("inconsistent method/size workload matrix across ABBA phases" in f for f in res_matrix["failures"]),
            res_matrix["failures"],
        )

        # 5. [5121119406] Discontinuity marker prevents evicted intermediate transitions from fabricating overlap,
        # and refine_workload_window prunes out-of-benchmark setup/teardown observations cleanly.
        disc_phases = _healthy_chaos_degraded_phases()
        for pt in disc_phases[1]["scanner_window_samples"]:
            if pt.get("workload_id") == put_wid and pt["sampled_at_secs"] > 3.0:
                pt["discontinuity_before"] = True
        res_disc = evaluate_chaos_degraded_foreground_abba(disc_phases)
        self.assertFalse(res_disc["passed"])
        self.assertTrue(any(put_wid in f for f in res_disc["failures"]), res_disc["failures"])

        comp_sampler = _ChaosActivitySampler(
            admin=object(),
            fault_controller=lambda _a, _s: {},
            spec={"group": 1, "phase": 2},
            phase_start=0.0,
            clock_fn=lambda: 0.0,
            max_samples_per_workload=8,
        )
        for i in range(12):
            comp_sampler._commit_pair_locked(
                "wl-disc",
                {"workload_id": "wl-disc", "sampled_start_secs": float(i), "sampled_at_secs": float(i) + 0.1, "objects_scanned": 100 + i, "active_ops": 50 + i},
                {"workload_id": "wl-disc", "sampled_start_secs": float(i), "sampled_at_secs": float(i) + 0.1, "healed_items": 10 + i, "heal_errors": 0, "degraded_pools": 1, "degraded_drives": 1},
            )
        self.assertTrue(
            any(s.get("discontinuity_before") is True for s, _h in comp_sampler._samples_by_workload["wl-disc"])
        )
        comp_sampler.refine_workload_window("wl-disc", 8.5, 11.5)
        self.assertTrue(
            all(8.5 <= s["sampled_start_secs"] and s["sampled_at_secs"] <= 11.5 for s, _h in comp_sampler._samples_by_workload["wl-disc"])
        )

        # 6. [5121119428] & [5121119518] Post-exit completions ([1..3s] for [0..2s] window) do not count
        # toward requests_completed/active_workers, and max_memory_events spills + discards cleanly.
        post_exit_poller = AdminSnapshotPoller(object(), concurrency=20, max_memory_events=128, time_origin=0.0)
        post_exit_poller._worker_stats = [
            {"worker_id": i, "requests_completed": 1, "foreground_requests_completed": 0, "error_count": 0, "first_start_secs": 1.0, "last_end_secs": 3.0}
            for i in range(20)
        ]
        post_exit_poller.enter_foreground_window("wl-post-exit", 0.0)
        s_sqs = [post_exit_poller._next_seq_locked() for _ in range(20)]
        post_exit_poller.exit_foreground_window("wl-post-exit", 2.0)
        for i in range(20):
            e_sq = post_exit_poller._next_seq_locked()
            post_exit_poller._record_poll_outcome(
                worker_idx=i,
                path="/rustfs/admin/v5/dataUsage?view=DETAIL",
                req_start_secs=1.0,
                start_seq=s_sqs[i],
                req_end_secs=3.0,
                end_seq=e_sq,
                elapsed_s=2.0,
                err_msg=None,
            )
        post_exit_poller.refine_foreground_window("wl-post-exit", 0.0, 2.0)
        pe_stats = post_exit_poller.stop()
        self.assertEqual(pe_stats["workload_overlap"]["wl-post-exit"]["requests_completed"], 0)
        self.assertEqual(pe_stats["workload_overlap"]["wl-post-exit"]["active_workers"], 0)
        self.assertEqual(pe_stats["foreground_requests_completed"], 0)
        self.assertEqual(pe_stats["workload_overlap"]["wl-post-exit"]["peak_in_flight"], 20)

        spool_poller = AdminSnapshotPoller(object(), concurrency=20, max_memory_events=128, time_origin=0.0)
        spool_poller._worker_stats = [
            {"worker_id": i, "requests_completed": 0, "foreground_requests_completed": 0, "error_count": 0, "first_start_secs": None, "last_end_secs": None}
            for i in range(20)
        ]
        spool_poller.enter_foreground_window("wl-spool", 0.0)
        for wave in range(15):
            w_s = 0.1 + wave * 0.2
            w_e = w_s + 0.05
            wave_sqs = [spool_poller._next_seq_locked() for _ in range(20)]
            for i in range(20):
                e_sq = spool_poller._next_seq_locked()
                spool_poller._record_poll_outcome(
                    worker_idx=i,
                    path="/rustfs/admin/v5/scanner?view=DETAIL",
                    req_start_secs=w_s,
                    start_seq=wave_sqs[i],
                    req_end_secs=w_e,
                    end_seq=e_sq,
                    elapsed_s=0.05,
                    err_msg=None,
                )
        self.assertLessEqual(len(spool_poller._poll_events), 128)
        self.assertIsNotNone(spool_poller._event_spool)
        spool_poller.exit_foreground_window("wl-spool", 4.0)
        spool_poller.refine_foreground_window("wl-spool", 0.0, 4.0)
        sp_stats = spool_poller.stop()
        self.assertIsNone(spool_poller._event_spool)
        self.assertEqual(sp_stats["workload_overlap"]["wl-spool"]["requests_completed"], 300)
        self.assertEqual(sp_stats["workload_overlap"]["wl-spool"]["active_workers"], 20)
        self.assertEqual(sp_stats["workload_overlap"]["wl-spool"]["peak_in_flight"], 20)
        self.assertTrue(len(sp_stats["workload_overlap"]["wl-spool"]["concurrent_20way_intervals"]) >= 15)

        # 7. [5121119449] Subprocess anchor (`process_phase_start_secs` / `process_mono_start_s`) prevents
        # pre-subprocess wrapper setup from shifting benchmark bounds earlier.
        anchor_clock = {"now": 10.0}

        def _anchored_warp(method: str, **_kwargs: object) -> dict:
            # 3.0s wrapper pre-work before subprocess starts at phase t=3.0s (`clock=13.0s`)
            anchor_clock["now"] += 3.0
            proc_phase_anchor = anchor_clock["now"] - 10.0
            p_wall = 1_900_000_000.0
            # Subprocess takes 5.0s: 1.0s warp internal setup + 4.0s benchmark [4.0s..8.0s]
            anchor_clock["now"] += 5.0
            return {
                "method": method,
                "object_size": "4KiB",
                "sample_count": 100,
                "duration_seconds": 4.0,
                "process_phase_start_secs": proc_phase_anchor,
                "process_wall_start_s": p_wall,
                "process_wall_end_s": p_wall + 5.0,
                "benchmark_start_s": p_wall + 1.0,
                "benchmark_end_s": p_wall + 5.0,
                "observed_window_start_secs": p_wall + 1.0,
                "observed_window_end_secs": p_wall + 5.0,
                "observed_span_secs": 4.0,
                "max_stall_secs": 0.1,
                "throughput_mib_s": 0.0 if method in {"head", "list"} else 100.0,
                "ops_per_sec": 20000.0,
                "error_count": 0,
                "error_rate": 0.0,
                "http_503_count": 0,
                "latency_ms": {"p50": 1.0, "p90": 2.0, "p95": 2.5, "p99": 3.0, "p999": 4.0},
            }

        with tempfile.TemporaryDirectory() as tmp:
            drv_anchor = LivePerfGateDriver(
                hosts=["127.0.0.1:9000"],
                nodes=["vm000"],
                workload_profile="smoke",
                ssh_user="azureuser",
                evidence=Evidence(Path(tmp) / "ev-anchor"),
                admin_client=mock.Mock(s3=mock.Mock(return_value={"Buckets": []})),
                mode_switcher=lambda _e: None,
                warp_executor=_anchored_warp,
                collector_factory=lambda p: TelemetryCollector(["vm000"], p, interval_seconds=60.0, node_fetcher=lambda _n: {}),
                clock_fn=lambda: anchor_clock["now"],
                sleep_fn=lambda _s: None,
                readiness_waiter=lambda: None,
                fault_controller=lambda act, _s: (
                    {"fault_injected": True, "degraded_pools": 1, "degraded_drives": 1}
                    if act == "inject"
                    else (
                        {"healed_items": 10, "heal_errors": 0, "degraded_pools": 1, "degraded_drives": 1}
                        if act == "observe"
                        else {"fault_recovered": True}
                    )
                ),
            )
            obs_anchor = drv_anchor.run_case("perf.chaos-degraded-foreground-abba")
            first_wl = obs_anchor["phases"][0]["workloads"][0]
            # Without subprocess anchor, cand_s would have been shifted 3s early to 0.0+1.0=1.0s instead of 3.0+1.0=4.0s!
            self.assertAlmostEqual(first_wl["benchmark_phase_start_secs"], 4.0, places=3)
            self.assertAlmostEqual(first_wl["benchmark_phase_end_secs"], 8.0, places=3)

        # 8. [5121119461] `operations` container honors `duration_seconds`, `run_start_s`, and `run_end_s`.
        ops_container = parse_warp_json_samples(
            json.dumps(
                {
                    "duration_seconds": 60.0,
                    "run_start_s": 10.0,
                    "run_end_s": 70.0,
                    "operations": [
                        {"start_ns": 10_000_000_000, "end_ns": 10_010_000_000, "bytes": 1048576, "http_status": 200},
                        {"start_ns": 10_100_000_000, "end_ns": 10_110_000_000, "bytes": 1048576, "http_status": 200},
                    ],
                }
            ),
            method="put",
            object_size="1MiB",
            concurrency=4,
        )
        self.assertTrue(ops_container["benchmark_bounds_independent"])
        self.assertAlmostEqual(ops_container["duration_seconds"], 60.0, places=3)
        self.assertAlmostEqual(ops_container["ops_per_sec"], 2.0 / 60.0, places=6)
        self.assertAlmostEqual(ops_container["max_stall_secs"], 70.0 - 10.11, places=2)

        # 9. [5121119475], [5121119488], [5121119507] Evidence-free Client status mapping (403->BLOCKED,
        # 404->UNSUPPORTED) and multi-node V5 `metrics.source_work` fleet aggregation without counter regression.
        node_calls = [0, 0]

        def _make_node_handler(node_idx: int, base_checked: int):
            class _NodeHandler(http.server.BaseHTTPRequestHandler):
                def do_GET(self) -> None:  # noqa: N802
                    if self.path.endswith("/forbidden"):
                        self.send_response(403)
                        self.end_headers()
                        self.wfile.write(b"{}")
                        return
                    if self.path.endswith("/missing"):
                        self.send_response(404)
                        self.end_headers()
                        self.wfile.write(b"{}")
                        return
                    node_calls[node_idx] += 1
                    step_add = node_calls[node_idx] * 2
                    v5_payload = {
                        "metrics": {
                            "leader_lock_held_by_this_process": node_idx == 0,
                            "life_time_ops": {"scan_object": base_checked + step_add},
                            "current_cycle": 7,
                            "leader_epoch": 3,
                            "source_work": [
                                {
                                    "source": src,
                                    "checked": base_checked + step_add,
                                    "queued": base_checked + step_add,
                                    "executed": base_checked + step_add,
                                    "failed": 0,
                                    "skipped": 0,
                                    "missed": 0,
                                }
                                for src in SCANNER_WORK_SOURCES
                            ],
                        }
                    }
                    raw = json.dumps(v5_payload).encode()
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)

                def log_message(self, *_args: object) -> None:
                    return

            return _NodeHandler

        class _QServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
            daemon_threads = True
            request_queue_size = 32

        srv0 = _QServer(("127.0.0.1", 0), _make_node_handler(0, 100))
        srv1 = _QServer(("127.0.0.1", 0), _make_node_handler(1, 5))
        threading.Thread(target=srv0.serve_forever, daemon=True).start()
        threading.Thread(target=srv1.serve_forever, daemon=True).start()
        try:
            with tempfile.TemporaryDirectory() as tmp:
                ev_fleet = Evidence(Path(tmp) / "fleet-ev")
                fleet_client = Client(
                    ["http://127.0.0.1:9000", "http://127.0.0.1:9001"],
                    [f"http://127.0.0.1:{srv0.server_address[1]}", f"http://127.0.0.1:{srv1.server_address[1]}"],
                    ev_fleet,
                    environment={"RUSTFS_ACCESS_KEY": "ak", "RUSTFS_SECRET_KEY": "sk"},
                )
                with self.assertRaises(ProbeError) as ctx_403:
                    _fetch_live_v5_admin_json(fleet_client, "/rustfs/admin/v5/forbidden")
                self.assertEqual(ctx_403.exception.verdict, "BLOCKED")
                with self.assertRaises(ProbeError) as ctx_404:
                    _fetch_live_v5_admin_json(fleet_client, "/rustfs/admin/v5/missing")
                self.assertEqual(ctx_404.exception.verdict, "UNSUPPORTED")
                self.assertEqual(ev_fleet.sequence, 0)

                snap1 = parse_scanner_status(_fetch_consistent_scanner_status(fleet_client, save_evidence=False))
                snap2 = parse_scanner_status(_fetch_consistent_scanner_status(fleet_client, save_evidence=False))
                self.assertEqual(ev_fleet.sequence, 0)
                self.assertEqual(sum(src["checked"] for src in snap1["work_sources"].values()), (102 + 7) * 6)
                self.assertEqual(sum(src["checked"] for src in snap2["work_sources"].values()), (104 + 9) * 6)
                self.assertEqual(snap1["objects_scanned"], 102 + 7)
                self.assertEqual(snap2["objects_scanned"], 104 + 9)
                self.assertGreater(snap2["objects_scanned"], snap1["objects_scanned"])
        finally:
            srv0.shutdown()
            srv0.server_close()
            srv1.shutdown()
            srv1.server_close()


if __name__ == "__main__":
    unittest.main()
