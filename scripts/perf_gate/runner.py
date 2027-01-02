"""Runner for production-grade RustFS Data Scanner performance and soak gates."""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import hmac
import json
import math
import os
from pathlib import Path
import re
import secrets
import struct
import sys
import tempfile
import threading
import time
from typing import Any, Callable, Iterator, Mapping
from urllib import error, parse, request

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.perf_gate.gates import (
    CHAOS_MIN_ADMIN_POLL_CONCURRENCY,
    SPEED_PROFILES,
    PerfGateThresholds,
    abba_schedule,
    chaos_abba_schedule,
    evaluate_abba_matrix,
    evaluate_chaos_degraded_foreground_abba,
    evaluate_soak_stability,
    evaluate_speed_budget_compliance,
)
from scripts.perf_gate.report import (
    ALL_PERF_CASES,
    PERF_CASES,
    PLANNED_PERF_CASES,
    build_dashboard_report,
    build_validation_receipt,
    load_perf_catalog_case,
    render_markdown_summary,
)
from scripts.perf_gate.telemetry import (
    SCANNER_WORK_SOURCES,
    TelemetryCollector,
    compute_diskstats_delta,
    compute_process_delta,
    parse_scanner_status,
)
from scripts.perf_gate.warp_runner import (
    WORKLOAD_PROFILES,
    build_deep_namespace_seed_plan,
    run_warp_workload,
)
from scripts.validation_scanner_all_in_one.runner import build_provenance
from scripts.validation_scanner_all_in_one.topology import (
    DEFAULT_ALL_IN_ONE_ENV,
    render_systemd_env,
)
from scripts.validation_scanner_usage.client import (
    Client,
    Evidence,
    NoSignedRedirects,
    ProbeError,
    canonical_sigv4_target,
    endpoint_url,
    run_command,
    utc_now,
)


def _atomic_write_json(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=path.parent, delete=False) as handle:
        tmp = Path(handle.name)
        json.dump(payload, handle, indent=2, sort_keys=True)
        handle.write("\n")
    os.replace(tmp, path)


def select_perf_cases(spec: str) -> list[str]:
    text = (spec or "perf.scanner-impact-abba").strip()
    if text == "all":
        return list(PERF_CASES)
    chosen = [item.strip() for item in text.split(",") if item.strip()]
    if not chosen or len(chosen) != len(set(chosen)):
        raise ValueError(f"empty or duplicate perf case selection: {spec!r}")
    unknown = [item for item in chosen if item not in ALL_PERF_CASES]
    if unknown:
        raise ValueError(f"unknown scanner performance gate case(s): {', '.join(unknown)}")
    return chosen


def evaluate_perf_case(
    case_id: str,
    observations: Mapping[str, Any],
    *,
    media: str = "flash",
    thresholds: PerfGateThresholds | None = None,
    historical_baseline: Mapping[str, Any] | None = None,
    environment_profile: str | None = None,
) -> dict[str, Any]:
    if case_id == "perf.scanner-impact-abba":
        return evaluate_abba_matrix(
            observations.get("phases") or [],
            thresholds=thresholds,
            media=media,
            historical_baseline=historical_baseline,
            environment_profile=environment_profile,
        )
    if case_id == "perf.scanner-speed-budget-compliance":
        return evaluate_speed_budget_compliance(
            observations.get("speed_runs") or [],
            thresholds=thresholds,
            media=media,
        )
    if case_id == "perf.scanner-soak-6h":
        return evaluate_soak_stability(
            observations,
            duration_hours_target=6.0,
            thresholds=thresholds,
        )
    if case_id == "perf.scanner-soak-24h":
        return evaluate_soak_stability(
            observations,
            duration_hours_target=24.0,
            thresholds=thresholds,
        )
    if case_id == "perf.chaos-degraded-foreground-abba":
        return evaluate_chaos_degraded_foreground_abba(
            observations.get("phases") or [],
            thresholds=thresholds,
            media=media,
            historical_baseline=historical_baseline,
            environment_profile=environment_profile,
        )
    raise ValueError(f"unsupported perf gate case: {case_id}")


def _require_nonneg_int_metric(mapping: Mapping[str, Any], key: str, *, context: str) -> int:
    if key not in mapping or mapping[key] is None or isinstance(mapping[key], bool):
        raise ProbeError(f"{context} omitted required integer metric {key!r}", "FAIL", cleanup_status="FAIL")
    raw = mapping[key]
    try:
        val = float(raw)
    except (TypeError, ValueError) as exc:
        raise ProbeError(f"{context} reported non-numeric {key!r}={raw!r}", "FAIL", cleanup_status="FAIL") from exc
    if not math.isfinite(val) or val < 0.0 or float(int(val)) != val:
        raise ProbeError(
            f"{context} reported invalid non-negative integer {key!r}={raw!r}",
            "FAIL",
            cleanup_status="FAIL",
        )
    return int(val)


def _scanner_window_point(
    parsed_st: Mapping[str, Any],
    *,
    sampled_start_secs: float,
    sampled_at_secs: float,
    stage: str,
    workload_id: str | None = None,
) -> dict[str, Any]:
    work_sources = parsed_st.get("work_sources") or {}
    active_ops = sum(
        int((work_sources.get(src) or {}).get("queued", 0))
        + int((work_sources.get(src) or {}).get("executed", 0))
        for src in SCANNER_WORK_SOURCES
    )
    point: dict[str, Any] = {
        "sampled_start_secs": float(sampled_start_secs),
        "sampled_at_secs": float(sampled_at_secs),
        "stage": stage,
        "objects_scanned": int(parsed_st.get("objects_scanned", 0)),
        "active_ops": active_ops,
    }
    if workload_id is not None:
        point["workload_id"] = workload_id
    return point


def _heal_window_point(
    obs_map: Mapping[str, Any],
    *,
    sampled_start_secs: float,
    sampled_at_secs: float,
    stage: str,
    workload_id: str | None = None,
) -> dict[str, Any]:
    """Validate an in-workload EC Heal observation without fabricating zero defaults."""

    ctx = f"fault_controller('observe', workload_id={workload_id!r})"
    healed_key = "healed_items" if "healed_items" in obs_map else "healed_items_total"
    healed_items = _require_nonneg_int_metric(obs_map, healed_key, context=ctx)
    heal_errors = _require_nonneg_int_metric(obs_map, "heal_errors", context=ctx)
    deg_pools = _require_nonneg_int_metric(obs_map, "degraded_pools", context=ctx)
    deg_drives = _require_nonneg_int_metric(obs_map, "degraded_drives", context=ctx)
    point: dict[str, Any] = {
        "sampled_start_secs": float(sampled_start_secs),
        "sampled_at_secs": float(sampled_at_secs),
        "stage": stage,
        "healed_items": healed_items,
        "heal_errors": heal_errors,
        "degraded_pools": deg_pools,
        "degraded_drives": deg_drives,
    }
    if workload_id is not None:
        point["workload_id"] = workload_id
    return point


def _fetch_live_v5_admin_json(
    client: Client,
    path: str,
    opener: Any = None,
    *,
    endpoint_idx: int = 0,
) -> dict[str, Any]:
    """Execute an evidence-free V5 management GET matching Client._admin's signing and status mapping."""

    ep_idx = endpoint_idx % len(client.admin_endpoints)
    if not path.startswith("/rustfs/admin/v5/") or client.admin_endpoints[ep_idx] in client.endpoints:
        raise ProbeError("Expected V5 on a distinct management listener", "BLOCKED")
    url = client.admin_endpoints[ep_idx] + path
    now = datetime.now(timezone.utc)
    stamp, day = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
    host = parse.urlsplit(url).netloc
    payload = hashlib.sha256(b"").hexdigest()
    headers = {"host": host, "x-amz-content-sha256": payload, "x-amz-date": stamp}
    if client.session:
        headers["x-amz-security-token"] = client.session
    signed = ";".join(sorted(headers))
    canonical_uri, canonical_query = canonical_sigv4_target(path)
    canonical = "GET\n" + canonical_uri + "\n" + canonical_query + "\n"
    canonical += "".join(f"{k}:{headers[k]}\n" for k in sorted(headers))
    canonical += "\n" + signed + "\n" + payload
    scope = f"{day}/{client.region}/s3/aws4_request"
    msg = "AWS4-HMAC-SHA256\n" + stamp + "\n" + scope + "\n" + hashlib.sha256(canonical.encode()).hexdigest()
    signing_key = ("AWS4" + client.secret).encode()
    for part in (day, client.region, "s3", "aws4_request"):
        signing_key = hmac.new(signing_key, part.encode(), hashlib.sha256).digest()
    sig = hmac.new(signing_key, msg.encode(), hashlib.sha256).hexdigest()
    headers["Authorization"] = (
        f"AWS4-HMAC-SHA256 Credential={client.access}/{scope}, SignedHeaders={signed}, Signature={sig}"
    )
    http_opener = opener if opener is not None else client.http
    try:
        try:
            response = http_opener.open(request.Request(url, headers=headers, method="GET"), timeout=client.timeout)
        except error.HTTPError as exc:
            response = exc
        with response:
            status = response.code
            raw = response.read(8 * 1024 * 1024 + 1)
    except OSError as exc:
        raise ProbeError("Admin request failed or timed out: " + client._redact(str(exc)), "FAIL") from exc
    if len(raw) > 8 * 1024 * 1024:
        raise ProbeError("response exceeded the 8 MiB evidence limit", "FAIL")
    try:
        parsed = json.loads(raw)
    except ValueError:
        parsed = None
    if status in (401, 403):
        raise ProbeError("Admin credentials lack the required read permissions", "BLOCKED")
    if status in (404, 405):
        raise ProbeError("Candidate does not expose the required Admin endpoint", "UNSUPPORTED")
    if status != 200:
        raise ProbeError(f"Admin returned HTTP {status}", "FAIL")
    if not isinstance(parsed, dict):
        raise ProbeError("Admin returned invalid JSON", "FAIL")
    return parsed


def _fetch_consistent_scanner_status(
    admin: Any,
    *,
    opener: Any = None,
    save_evidence: bool = True,
) -> dict[str, Any]:
    """Fetch a node-consistent or fleet-aggregated /rustfs/admin/v5/scanner?view=DETAIL snapshot.

    Never round-robins a single monotonic counter stream across different process-local
    nodes: when ``admin`` is a multi-endpoint ``Client``, aggregates ``fleet_source_work``
    across all management endpoints (matching ``_fleet_scanner_status``).
    """

    path = "/rustfs/admin/v5/scanner?view=DETAIL"
    if isinstance(admin, Client):
        n_eps = len(admin.admin_endpoints)
        first = (
            admin.admin(path, endpoint_index=0)
            if save_evidence
            else _fetch_live_v5_admin_json(admin, path, opener, endpoint_idx=0)
        )
        if n_eps <= 1 or not isinstance(first.get("metrics"), Mapping):
            return first
        nodes = [first] + [
            (
                admin.admin(path, endpoint_index=idx)
                if save_evidence
                else _fetch_live_v5_admin_json(admin, path, opener, endpoint_idx=idx)
            )
            for idx in range(1, n_eps)
        ]
        parsed_nodes = [parse_scanner_status(node) for node in nodes]
        totals: dict[str, dict[str, int]] = {}
        for source in SCANNER_WORK_SOURCES:
            if all(pn["work_sources"][source]["present"] for pn in parsed_nodes):
                totals[source] = {
                    field: sum(pn["work_sources"][source][field] for pn in parsed_nodes)
                    for field in ("checked", "queued", "executed", "failed", "skipped", "missed")
                }
        leader = next(
            (
                node
                for node in nodes
                if isinstance(node.get("metrics"), Mapping)
                and node["metrics"].get("leader_lock_held_by_this_process")
            ),
            first,
        )
        return {
            **leader,
            "fleet_source_work": totals,
            "fleet_objects_scanned": sum(pn["objects_scanned"] for pn in parsed_nodes),
            "source_work_endpoints": list(admin.admin_endpoints),
        }
    return admin.admin(path)


_POLL_EVENT_STRUCT = struct.Struct("<idqdqi")


class _ChaosActivitySampler:
    """Samples Scanner and EC Heal progress strictly while a foreground workload is active.

    Uses an evidence-free V5 management read path when backed by a live ``Client`` (avoiding
    one ``Evidence.save`` file write per 5 ms request), samples a consistent fleet-wide
    aggregate across multi-node clusters, preserves transition boundaries and discontinuity
    markers under bounded sample compaction, and discards any observation completing after
    workload exit.
    """

    def __init__(
        self,
        *,
        admin: Any,
        fault_controller: Callable[[str, dict[str, Any]], dict[str, Any]],
        spec: Mapping[str, Any],
        phase_start: float,
        clock_fn: Callable[[], float],
        interval_seconds: float = 0.005,
        join_timeout_seconds: float = 5.0,
        max_samples_per_workload: int = 4096,
    ) -> None:
        self._admin = admin
        self._fault_controller = fault_controller
        self._spec = dict(spec)
        self._phase_start = phase_start
        self._clock_fn = clock_fn
        self._interval_seconds = max(0.001, float(interval_seconds))
        self._join_timeout_seconds = max(0.05, float(join_timeout_seconds))
        self._max_samples_per_workload = max(8, int(max_samples_per_workload))
        self._lock = threading.Lock()
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._active_workload: tuple[str, float] | None = None
        self._first_scanner_raw: dict[str, Any] | None = None
        self._last_scanner_raw: dict[str, Any] | None = None
        self._samples_by_workload: dict[str, list[tuple[dict[str, Any], dict[str, Any]]]] = {}
        self._workload_order: list[str] = []
        self._total_polls_completed = 0
        self._fatal_error: BaseException | None = None

    @staticmethod
    def _sample_signature(scan_pt: Mapping[str, Any], heal_pt: Mapping[str, Any]) -> tuple[int, int, int, int, int, int]:
        return (
            int(scan_pt["objects_scanned"]),
            int(scan_pt["active_ops"]),
            int(heal_pt["healed_items"]),
            int(heal_pt["heal_errors"]),
            int(heal_pt["degraded_pools"]),
            int(heal_pt["degraded_drives"]),
        )

    @staticmethod
    def _is_anomalous_pair(pair: tuple[dict[str, Any], dict[str, Any]]) -> bool:
        _s, h = pair
        return int(h.get("heal_errors", 0)) > 0 or (
            int(h.get("degraded_pools", 0)) <= 0 and int(h.get("degraded_drives", 0)) <= 0
        )

    def _commit_pair_locked(
        self,
        wid: str,
        scan_pt: dict[str, Any],
        heal_pt: dict[str, Any],
    ) -> None:
        if wid not in self._samples_by_workload:
            self._samples_by_workload[wid] = []
            self._workload_order.append(wid)
        buf = self._samples_by_workload[wid]
        buf.append((scan_pt, heal_pt))
        if len(buf) <= self._max_samples_per_workload:
            return
        # 1) Prefer evicting an interior steady-state duplicate (sig(i-1) == sig(i) == sig(i+1)),
        # which NEVER removes any counter/state transition boundary while keeping steady
        # checkpoints spread across all sub-windows.
        best_steady_idx: int | None = None
        best_steady_gap = float("inf")
        for cand in range(1, len(buf) - 1):
            if self._is_anomalous_pair(buf[cand]):
                continue
            sig_prev = self._sample_signature(*buf[cand - 1])
            sig_cur = self._sample_signature(*buf[cand])
            sig_next = self._sample_signature(*buf[cand + 1])
            if sig_prev == sig_cur == sig_next:
                gap = float(buf[cand + 1][0]["sampled_at_secs"]) - float(buf[cand - 1][0]["sampled_start_secs"])
                if gap < best_steady_gap:
                    best_steady_gap = gap
                    best_steady_idx = cand
        if best_steady_idx is not None:
            buf.pop(best_steady_idx)
            return
        # 2) If distinct transitions exceed max_samples_per_workload, mark an explicit
        # discontinuity on the following sample so nonconsecutive observations are NEVER
        # treated as a contiguous advancing interval to infer false overlap.
        evict_idx: int | None = None
        for cand in range(4, len(buf) - 2):
            if not self._is_anomalous_pair(buf[cand]):
                evict_idx = cand
                break
        if evict_idx is None and len(buf) > 4:
            evict_idx = 4
        if evict_idx is not None:
            if evict_idx + 1 < len(buf):
                buf[evict_idx + 1][0]["discontinuity_before"] = True
                buf[evict_idx + 1][1]["discontinuity_before"] = True
            buf.pop(evict_idx)

    def refine_workload_window(
        self,
        workload_id: str,
        bench_start_secs: float | None,
        bench_end_secs: float | None,
    ) -> None:
        """Prune out-of-benchmark setup/teardown observations once translated bounds are known."""

        with self._lock:
            buf = self._samples_by_workload.get(workload_id)
            if not buf:
                return
            if bench_start_secs is None or bench_end_secs is None or bench_end_secs <= bench_start_secs:
                self._samples_by_workload[workload_id] = []
                return
            bs = float(bench_start_secs)
            be = float(bench_end_secs)
            kept: list[tuple[dict[str, Any], dict[str, Any]]] = []
            dropped_since_last = False
            for s_pt, h_pt in buf:
                s0 = float(s_pt["sampled_start_secs"])
                h1 = float(h_pt["sampled_at_secs"])
                if bs - 1e-6 <= s0 and h1 <= be + 1e-6:
                    if dropped_since_last and kept:
                        s_pt = {**s_pt, "discontinuity_before": True}
                        h_pt = {**h_pt, "discontinuity_before": True}
                    kept.append((s_pt, h_pt))
                    dropped_since_last = False
                else:
                    if kept:
                        dropped_since_last = True
            self._samples_by_workload[workload_id] = kept

    def start(self) -> None:
        self._stop.clear()
        self._wake.clear()
        self._thread = threading.Thread(
            target=self._loop,
            daemon=True,
            name=f"chaos-activity-sampler-g{self._spec.get('group')}-p{self._spec.get('phase')}",
        )
        self._thread.start()

    def enter_workload(self, workload_id: str, start_secs: float) -> None:
        with self._lock:
            self._active_workload = (workload_id, float(start_secs))
        self._wake.set()

    def exit_workload(self, workload_id: str) -> None:
        with self._lock:
            if self._active_workload is not None and self._active_workload[0] == workload_id:
                self._active_workload = None
            err = self._fatal_error
        if err is not None:
            raise err

    def _loop(self) -> None:
        is_live_client = isinstance(self._admin, Client)
        opener = (
            request.build_opener(request.ProxyHandler({}), NoSignedRedirects())
            if is_live_client
            else None
        )
        while not self._stop.is_set():
            self._wake.wait(timeout=0.01)
            if self._stop.is_set():
                break
            with self._lock:
                active = self._active_workload
                if active is None:
                    self._wake.clear()
                    continue
            wid, wl_start = active
            s_start = max(0.0, self._clock_fn() - self._phase_start)
            try:
                st_raw = _fetch_consistent_scanner_status(
                    self._admin,
                    opener=opener,
                    save_evidence=False,
                )
                s_end = max(s_start, self._clock_fn() - self._phase_start)
                parsed_st = parse_scanner_status(st_raw)
                h_start = max(s_end, self._clock_fn() - self._phase_start)
                obs_raw = dict(
                    self._fault_controller(
                        "observe",
                        {
                            **self._spec,
                            "stage": "foreground_workload",
                            "workload_id": wid,
                        },
                    )
                    or {}
                )
                h_end = max(h_start, self._clock_fn() - self._phase_start)
                scan_pt = _scanner_window_point(
                    parsed_st,
                    sampled_start_secs=s_start,
                    sampled_at_secs=s_end,
                    stage="foreground_workload",
                    workload_id=wid,
                )
                heal_pt = _heal_window_point(
                    obs_raw,
                    sampled_start_secs=h_start,
                    sampled_at_secs=h_end,
                    stage="foreground_workload",
                    workload_id=wid,
                )
            except BaseException as exc:  # noqa: BLE001
                with self._lock:
                    if self._fatal_error is None:
                        self._fatal_error = exc
                self._stop.set()
                break

            with self._lock:
                # Commit the observation ONLY if the same foreground workload is still running.
                if (
                    not self._stop.is_set()
                    and self._active_workload is not None
                    and self._active_workload[0] == wid
                    and s_start >= wl_start - 1e-9
                ):
                    self._total_polls_completed += 1
                    if self._first_scanner_raw is None:
                        self._first_scanner_raw = dict(st_raw)
                    self._last_scanner_raw = dict(st_raw)
                    self._commit_pair_locked(wid, scan_pt, heal_pt)
            self._stop.wait(self._interval_seconds)

    def stop(self) -> dict[str, Any]:
        with self._lock:
            self._active_workload = None
        self._stop.set()
        self._wake.set()
        if self._thread is not None:
            self._thread.join(timeout=self._join_timeout_seconds)
        dangling = self._thread is not None and self._thread.is_alive()
        tname = self._thread.name if self._thread is not None else "chaos-activity-sampler"
        with self._lock:
            scanner_samples: list[dict[str, Any]] = []
            heal_samples: list[dict[str, Any]] = []
            for wid in self._workload_order:
                for s_pt, h_pt in self._samples_by_workload.get(wid, ()):
                    scanner_samples.append(s_pt)
                    heal_samples.append(h_pt)
            err = self._fatal_error
            if dangling and err is None:
                err = ProbeError(
                    f"_ChaosActivitySampler thread ({tname}) survived {self._join_timeout_seconds:.2f}s "
                    "stop timeout; aborting before fault recovery completes or another phase starts",
                    "FAIL",
                    cleanup_status="FAIL",
                )
            return {
                "fatal_error": err,
                "dangling_thread": dangling,
                "dangling_thread_name": tname if dangling else None,
                "stopped_cleanly": not dangling,
                "polls_completed": self._total_polls_completed,
                "status_before": dict(self._first_scanner_raw or {}),
                "status_after": dict(self._last_scanner_raw or {}),
                "scanner_window_samples": scanner_samples,
                "heal_window_samples": heal_samples,
            }


class AdminSnapshotPoller:
    """Runs N-way concurrent Admin snapshot polling (/rustfs/admin/v5/dataUsage & /scanner).

    Uses per-worker thread-local HTTP openers when backed by a live ``Client`` so
    requests execute in parallel without touching ``Client.evidence.save`` on each
    poll (eliminating unlocked filename races and unbounded local disk I/O), while
    recording bounded aggregate & per-worker foreground-overlap telemetry.
    """

    def __init__(
        self,
        admin: Any,
        *,
        concurrency: int = CHAOS_MIN_ADMIN_POLL_CONCURRENCY,
        interval_seconds: float = 0.05,
        join_timeout_seconds: float = 5.0,
        clock_fn: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] = time.sleep,
        time_origin: float | None = None,
        max_evidence_samples: int = 8,
        max_memory_events: int = 16384,
    ) -> None:
        if concurrency < 1:
            raise ValueError("AdminSnapshotPoller requires concurrency >= 1")
        if join_timeout_seconds <= 0:
            raise ValueError("AdminSnapshotPoller requires join_timeout_seconds > 0")
        self._admin = admin
        self.concurrency = concurrency
        self._interval_seconds = interval_seconds
        self._join_timeout_seconds = float(join_timeout_seconds)
        self._clock_fn = clock_fn
        self._sleep_fn = sleep_fn
        self._time_origin = time_origin
        self._max_evidence_samples = max(1, int(max_evidence_samples))
        self._max_memory_events = max(128, int(max_memory_events))
        self._stop = threading.Event()
        self._all_started = threading.Event()
        self._wave_barrier: threading.Barrier | None = None
        self._lock = threading.Lock()
        self._threads: list[threading.Thread] = []
        self._started_workers = 0
        self._event_seq = 0
        self._in_flight = 0
        self._peak_in_flight = 0
        self._requests_completed = 0
        self._error_count = 0
        self._max_poll_latency_ms = 0.0
        self._max_stall_secs = 0.0
        self._current_workload_id: str | None = None
        self._worker_stats: list[dict[str, Any]] = []
        self._workload_stats: dict[str, dict[str, Any]] = {}
        self._poll_events: list[tuple[int, float, int, float, int, bool]] = []
        self._event_spool: Any | None = None
        self._closed = False
        self._sampled_polls: list[dict[str, Any]] = []

    def _next_seq_locked(self) -> int:
        self._event_seq += 1
        return self._event_seq

    def _iter_recorded_events_locked(self) -> Iterator[tuple[int, float, int, float, int, bool]]:
        if self._event_spool is not None:
            self._event_spool.seek(0)
            chunk_bytes = _POLL_EVENT_STRUCT.size * 2048
            while True:
                buf = self._event_spool.read(chunk_bytes)
                if not buf:
                    break
                for w_id, rs, s_sq, re_s, e_sq, ok_i in _POLL_EVENT_STRUCT.iter_unpack(buf):
                    yield (int(w_id), float(rs), int(s_sq), float(re_s), int(e_sq), bool(ok_i))
        yield from self._poll_events

    def _reset_recorded_events_locked(
        self,
        keep_tail: list[tuple[int, float, int, float, int, bool]],
    ) -> None:
        self._poll_events = keep_tail
        if self._event_spool is not None:
            self._event_spool.seek(0)
            self._event_spool.truncate(0)

    def _close_event_spool_locked(self) -> None:
        spool = self._event_spool
        self._event_spool = None
        if spool is not None:
            try:
                spool.close()
            except OSError:
                pass

    @property
    def alive_threads(self) -> tuple[threading.Thread, ...]:
        return tuple(thread for thread in self._threads if thread.is_alive())

    def enter_foreground_window(self, workload_id: str, start_secs: float) -> None:
        with self._lock:
            seq = self._next_seq_locked()
            self._current_workload_id = workload_id
            self._workload_stats.setdefault(
                workload_id,
                {
                    "window_start_secs": float(start_secs),
                    "window_end_secs": None,
                    "orig_enter_secs": float(start_secs),
                    "orig_exit_secs": None,
                    "enter_seq": seq,
                    "exit_seq": None,
                    "finalized": False,
                    "requests_completed": 0,
                    "error_count": 0,
                    "active_worker_ids": set(),
                    "peak_in_flight": 0,
                    "concurrent_20way_intervals": [],
                    "per_worker_fg_counts": {},
                },
            )

    def exit_foreground_window(self, workload_id: str, end_secs: float) -> None:
        with self._lock:
            seq = self._next_seq_locked()
            entry = self._workload_stats.get(workload_id)
            if entry is not None:
                entry["window_end_secs"] = float(end_secs)
                entry["orig_exit_secs"] = float(end_secs)
                entry["exit_seq"] = seq
            if self._current_workload_id == workload_id:
                self._current_workload_id = None

    def _compute_window_overlap_locked(
        self,
        *,
        ws: float,
        we: float | None,
        orig_enter_secs: float | None = None,
        orig_exit_secs: float | None = None,
        enter_seq: int | None = None,
        exit_seq: int | None = None,
    ) -> tuple[int, int, set[int], int, list[list[float]], dict[int, int]]:
        """Compute completions (`e_pt <= end_bound`), clipped post-drain peak, and 20-way intervals."""

        if we is not None and we <= ws:
            return 0, 0, set(), 0, [], {}
        eff_we = (
            float(we)
            if we is not None
            else max([re_s for _, _, _, re_s, _, _ in self._iter_recorded_events_locked()], default=ws + 1e-6)
        )
        if enter_seq is not None and orig_enter_secs is not None and abs(ws - orig_enter_secs) <= 1e-9:
            start_bound = (ws, enter_seq)
        else:
            start_bound = (ws - 1e-9, -1)
        if (
            exit_seq is not None
            and we is not None
            and orig_exit_secs is not None
            and abs(eff_we - orig_exit_secs) <= 1e-9
        ):
            end_bound = (eff_we, exit_seq)
        else:
            end_bound = (eff_we + 1e-9, self._event_seq + 1)

        # Wait until all pre-window (setup) polls already in flight at start_bound have drained
        # so overlapping setup polls cannot inflate active_workers or peak_in_flight.
        drain_bound = start_bound
        for _wid_w, rs, s_seq, re_s, e_seq, _ok in self._iter_recorded_events_locked():
            s_pt = (rs, s_seq)
            e_pt = (re_s, e_seq)
            if s_pt < start_bound and e_pt > start_bound:
                cand_drain = min(e_pt, end_bound)
                if cand_drain > drain_bound:
                    drain_bound = cand_drain

        reqs = 0
        errs = 0
        active_ids: set[int] = set()
        per_worker_fg: dict[int, int] = {}
        sweep_events: list[tuple[float, int, int]] = []
        for wid_worker, rs, s_seq, re_s, e_seq, ok in self._iter_recorded_events_locked():
            s_pt = (rs, s_seq)
            e_pt = (re_s, e_seq)
            if s_pt < start_bound or s_pt > end_bound:
                continue
            c_start = max(s_pt, drain_bound)
            c_end = min(e_pt, end_bound)
            if c_end <= c_start:
                continue
            if ok:
                # Retain clipped intervals for in-flight peak and 20-way overlap windows,
                # while counting completions and active workers strictly when e_pt <= end_bound.
                sweep_events.append((c_start[0], c_start[1], 1))
                sweep_events.append((c_end[0], c_end[1], -1))
                if e_pt <= end_bound:
                    reqs += 1
                    active_ids.add(wid_worker)
                    per_worker_fg[wid_worker] = per_worker_fg.get(wid_worker, 0) + 1
            else:
                errs += 1

        # Sort by (timestamp, sequence, delta) with -1 before +1 on exact boundary ties.
        sweep_events.sort(key=lambda item: (item[0], item[1], item[2]))
        cur_in_flight = 0
        peak = 0
        enter_20way_ts: float | None = None
        intervals_20way: list[list[float]] = []
        for _ts, _sq, delta in sweep_events:
            prev_in_flight = cur_in_flight
            cur_in_flight += delta
            if cur_in_flight > peak:
                peak = cur_in_flight
            if prev_in_flight < CHAOS_MIN_ADMIN_POLL_CONCURRENCY <= cur_in_flight:
                enter_20way_ts = _ts
            elif prev_in_flight >= CHAOS_MIN_ADMIN_POLL_CONCURRENCY > cur_in_flight:
                if enter_20way_ts is not None and _ts > enter_20way_ts:
                    if intervals_20way and abs(enter_20way_ts - intervals_20way[-1][1]) <= 1e-9:
                        intervals_20way[-1][1] = _ts
                    else:
                        intervals_20way.append([enter_20way_ts, _ts])
                enter_20way_ts = None
        return reqs, errs, active_ids, peak, intervals_20way, per_worker_fg

    def _recompute_foreground_worker_totals_locked(self) -> None:
        for row in self._worker_stats:
            row["foreground_requests_completed"] = 0
        for w in self._workload_stats.values():
            for w_idx, cnt in (w.get("per_worker_fg_counts") or {}).items():
                if 0 <= w_idx < len(self._worker_stats):
                    self._worker_stats[w_idx]["foreground_requests_completed"] += int(cnt)

    def refine_foreground_window(
        self,
        workload_id: str,
        bench_start_secs: float | None,
        bench_end_secs: float | None,
    ) -> None:
        """Re-scope workload polling overlap strictly to translated measured benchmark bounds."""

        with self._lock:
            existing = self._workload_stats.get(workload_id)
            if bench_start_secs is None or bench_end_secs is None or bench_end_secs <= bench_start_secs:
                self._workload_stats.pop(workload_id, None)
            else:
                bs = float(bench_start_secs)
                be = float(bench_end_secs)
                orig_en = existing.get("orig_enter_secs") if existing else None
                orig_ex = existing.get("orig_exit_secs") if existing else None
                en_seq = existing.get("enter_seq") if existing else None
                ex_seq = existing.get("exit_seq") if existing else None
                reqs, errs, active_ids, peak, iv_20way, per_w_fg = self._compute_window_overlap_locked(
                    ws=bs,
                    we=be,
                    orig_enter_secs=orig_en,
                    orig_exit_secs=orig_ex,
                    enter_seq=en_seq,
                    exit_seq=ex_seq,
                )
                self._workload_stats[workload_id] = {
                    "window_start_secs": bs,
                    "window_end_secs": be,
                    "orig_enter_secs": orig_en,
                    "orig_exit_secs": orig_ex,
                    "enter_seq": en_seq,
                    "exit_seq": ex_seq,
                    "finalized": True,
                    "requests_completed": reqs,
                    "error_count": errs,
                    "active_worker_ids": active_ids,
                    "peak_in_flight": peak,
                    "concurrent_20way_intervals": iv_20way,
                    "per_worker_fg_counts": per_w_fg,
                }
            self._recompute_foreground_worker_totals_locked()
            # Discard finalized workload events from memory and spool immediately when no
            # active or unfinalized workload remains, retaining only a small tail for next-window drain checks.
            if self._current_workload_id is None and all(
                w.get("finalized") for w in self._workload_stats.values()
            ):
                tail_cap = max(64, self.concurrency * 2)
                self._reset_recorded_events_locked(self._poll_events[-tail_cap:])

    def _poll_live_client(self, worker_idx: int, step: int, path: str, opener: Any) -> None:
        _fetch_live_v5_admin_json(self._admin, path, opener, endpoint_idx=worker_idx + step)

    def _redact_error(self, text: str) -> str:
        out = text
        for attr in ("access", "secret", "session"):
            secret_val = getattr(self._admin, attr, None)
            if isinstance(secret_val, str) and secret_val:
                out = out.replace(secret_val, "[REDACTED]")
        return out[:240]

    def _record_poll_outcome(
        self,
        *,
        worker_idx: int,
        path: str,
        req_start_secs: float,
        start_seq: int,
        req_end_secs: float,
        end_seq: int,
        elapsed_s: float,
        err_msg: str | None,
    ) -> None:
        event_row = (worker_idx, req_start_secs, start_seq, req_end_secs, end_seq, err_msg is None)
        if not self._closed:
            if self._current_workload_id is None and all(
                w.get("finalized") for w in self._workload_stats.values()
            ):
                tail_cap = max(64, self.concurrency * 4)
                self._poll_events.append(event_row)
                if len(self._poll_events) > tail_cap:
                    del self._poll_events[: len(self._poll_events) - tail_cap]
            else:
                self._poll_events.append(event_row)
                if len(self._poll_events) >= self._max_memory_events:
                    if self._event_spool is None:
                        self._event_spool = tempfile.TemporaryFile(mode="w+b")
                    tail_keep = max(64, self.concurrency * 2)
                    flush_rows = self._poll_events[:-tail_keep]
                    self._event_spool.seek(0, os.SEEK_END)
                    self._event_spool.write(
                        b"".join(
                            _POLL_EVENT_STRUCT.pack(w_i, rs, s_sq, re_s, e_sq, 1 if ok_b else 0)
                            for w_i, rs, s_sq, re_s, e_sq, ok_b in flush_rows
                        )
                    )
                    self._poll_events = self._poll_events[-tail_keep:]
        wrec = self._worker_stats[worker_idx]
        if wrec["first_start_secs"] is None or req_start_secs < wrec["first_start_secs"]:
            wrec["first_start_secs"] = req_start_secs
        if wrec["last_end_secs"] is None or req_end_secs > wrec["last_end_secs"]:
            wrec["last_end_secs"] = req_end_secs

        if err_msg is None:
            self._requests_completed += 1
            wrec["requests_completed"] += 1
            self._max_poll_latency_ms = max(self._max_poll_latency_ms, elapsed_s * 1000.0)
            self._max_stall_secs = max(self._max_stall_secs, elapsed_s)
        else:
            self._error_count += 1
            wrec["error_count"] += 1
            self._max_stall_secs = max(self._max_stall_secs, elapsed_s)

        if len(self._sampled_polls) < self._max_evidence_samples or (
            err_msg is not None and sum(1 for s in self._sampled_polls if not s["ok"]) < 4
        ):
            sample_row: dict[str, Any] = {
                "worker_id": worker_idx,
                "path": path,
                "start_secs": req_start_secs,
                "end_secs": req_end_secs,
                "ok": err_msg is None,
            }
            if err_msg is not None:
                sample_row["error"] = err_msg
            if len(self._sampled_polls) >= self._max_evidence_samples:
                for r_idx, existing in enumerate(self._sampled_polls):
                    if existing["ok"]:
                        self._sampled_polls[r_idx] = sample_row
                        break
            else:
                self._sampled_polls.append(sample_row)

    def _worker(self, worker_idx: int) -> None:
        paths = ("/rustfs/admin/v5/dataUsage?view=DETAIL", "/rustfs/admin/v5/scanner?view=DETAIL")
        is_live_client = isinstance(self._admin, Client)
        opener = (
            request.build_opener(request.ProxyHandler({}), NoSignedRedirects())
            if is_live_client
            else None
        )
        with self._lock:
            self._started_workers += 1
            if self._started_workers >= self.concurrency:
                self._all_started.set()
        step = 0
        while not self._stop.is_set():
            if self._wave_barrier is not None and self.concurrency > 1 and not self._stop.is_set():
                try:
                    self._wave_barrier.wait(
                        timeout=min(0.02, max(0.004, self._interval_seconds if self._interval_seconds > 0 else 0.01))
                    )
                except threading.BrokenBarrierError:
                    if self._stop.is_set():
                        break
                    with self._lock:
                        if self._wave_barrier is not None and self._wave_barrier.broken and not self._stop.is_set():
                            self._wave_barrier.reset()
            path = paths[(worker_idx + step) % len(paths)]
            t0 = self._clock_fn()
            with self._lock:
                origin = self._time_origin if self._time_origin is not None else t0
                req_start_secs = max(0.0, t0 - origin)
                start_seq = self._next_seq_locked()
                self._in_flight += 1
                self._peak_in_flight = max(self._peak_in_flight, self._in_flight)
            err_msg: str | None = None
            try:
                if is_live_client:
                    self._poll_live_client(worker_idx, step, path, opener)
                else:
                    self._admin.admin(path)
            except Exception as exc:  # noqa: BLE001
                err_msg = self._redact_error(f"{type(exc).__name__}: {exc}")
            finally:
                t1 = self._clock_fn()
                elapsed_s = max(0.0, t1 - t0)
                with self._lock:
                    origin = self._time_origin if self._time_origin is not None else t0
                    req_end_secs = max(req_start_secs, t1 - origin)
                    end_seq = self._next_seq_locked()
                    self._in_flight = max(0, self._in_flight - 1)
                    self._record_poll_outcome(
                        worker_idx=worker_idx,
                        path=path,
                        req_start_secs=req_start_secs,
                        start_seq=start_seq,
                        req_end_secs=req_end_secs,
                        end_seq=end_seq,
                        elapsed_s=elapsed_s,
                        err_msg=err_msg,
                    )
            step += 1
            if self._interval_seconds > 0 and not self._stop.is_set():
                self._stop.wait(self._interval_seconds)

    def start(self) -> None:
        leftover = self.alive_threads
        if leftover:
            raise RuntimeError(
                f"AdminSnapshotPoller cannot start while {len(leftover)} prior worker thread(s) are still alive"
            )
        self._stop.clear()
        self._all_started.clear()
        self._wave_barrier = threading.Barrier(self.concurrency) if self.concurrency > 1 else None
        if self._time_origin is None:
            self._time_origin = self._clock_fn()
        with self._lock:
            self._close_event_spool_locked()
            self._closed = False
            self._started_workers = 0
            self._event_seq = 0
            self._in_flight = 0
            self._peak_in_flight = 0
            self._requests_completed = 0
            self._error_count = 0
            self._max_poll_latency_ms = 0.0
            self._max_stall_secs = 0.0
            self._current_workload_id = None
            self._poll_events = []
            self._sampled_polls = []
            self._workload_stats = {}
            self._worker_stats = [
                {
                    "worker_id": idx,
                    "requests_completed": 0,
                    "foreground_requests_completed": 0,
                    "error_count": 0,
                    "first_start_secs": None,
                    "last_end_secs": None,
                }
                for idx in range(self.concurrency)
            ]
        self._threads = [
            threading.Thread(target=self._worker, args=(idx,), daemon=True, name=f"admin-snapshot-poll-{idx}")
            for idx in range(self.concurrency)
        ]
        for thread in self._threads:
            thread.start()
        self._all_started.wait(timeout=min(1.0, self._join_timeout_seconds))

    def stop(self) -> dict[str, Any]:
        self._stop.set()
        if self._wave_barrier is not None:
            try:
                self._wave_barrier.abort()
            except threading.BrokenBarrierError:
                pass
        deadline = time.monotonic() + self._join_timeout_seconds
        for thread in self._threads:
            remaining = max(0.0, deadline - time.monotonic())
            thread.join(timeout=remaining)
        alive = [thread for thread in self._threads if thread.is_alive()]
        self._threads = alive
        with self._lock:
            try:
                for wid, wstat in self._workload_stats.items():
                    if not wstat.get("finalized"):
                        reqs, errs, active_ids, peak, iv_20way, per_w_fg = self._compute_window_overlap_locked(
                            ws=wstat["window_start_secs"],
                            we=wstat["window_end_secs"],
                            orig_enter_secs=wstat.get("orig_enter_secs"),
                            orig_exit_secs=wstat.get("orig_exit_secs"),
                            enter_seq=wstat.get("enter_seq"),
                            exit_seq=wstat.get("exit_seq"),
                        )
                        wstat["requests_completed"] = reqs
                        wstat["error_count"] = errs
                        wstat["active_worker_ids"] = active_ids
                        wstat["peak_in_flight"] = peak
                        wstat["concurrent_20way_intervals"] = iv_20way
                        wstat["per_worker_fg_counts"] = per_w_fg
                        wstat["finalized"] = True
                self._recompute_foreground_worker_totals_locked()
            finally:
                self._closed = True
                self._poll_events = []
                self._close_event_spool_locked()
            worker_activity = [dict(row) for row in self._worker_stats]
            active_workers = sum(1 for row in worker_activity if row["requests_completed"] > 0)
            fg_active_workers = sum(1 for row in worker_activity if row["foreground_requests_completed"] > 0)
            fg_requests = sum(int(row["foreground_requests_completed"]) for row in worker_activity)
            workload_overlap = {
                wid: {
                    "window_start_secs": wstat["window_start_secs"],
                    "window_end_secs": wstat["window_end_secs"],
                    "requests_completed": wstat["requests_completed"],
                    "error_count": wstat["error_count"],
                    "active_workers": len(wstat["active_worker_ids"]),
                    "peak_in_flight": wstat["peak_in_flight"],
                    "concurrent_20way_intervals": list(wstat.get("concurrent_20way_intervals") or []),
                }
                for wid, wstat in self._workload_stats.items()
            }
            return {
                "concurrency": self.concurrency,
                "configured_concurrency": self.concurrency,
                "active_workers": active_workers,
                "foreground_active_workers": fg_active_workers,
                "peak_in_flight": self._peak_in_flight,
                "requests_completed": self._requests_completed,
                "foreground_requests_completed": fg_requests,
                "error_count": self._error_count,
                "max_poll_latency_ms": self._max_poll_latency_ms,
                "max_stall_secs": self._max_stall_secs,
                "dangling_threads": len(alive),
                "dangling_thread_names": [thread.name for thread in alive],
                "stopped_cleanly": len(alive) == 0,
                "worker_activity": worker_activity,
                "workload_overlap": workload_overlap,
                "sampled_polls": list(self._sampled_polls),
            }


def _flatten_node_proc(node_snap: Mapping[str, Any]) -> dict[str, Any]:
    stat = node_snap.get("proc_stat") or {}
    status = node_snap.get("proc_status") or {}
    return {
        "total_ticks": int(stat.get("total_ticks", 0)),
        "clk_tck": int(stat.get("clk_tck", 100)),
        "vm_rss_bytes": int(status.get("vm_rss_bytes", 0)),
        "fd_count": int(node_snap.get("fd_count", 0)),
        "io": dict(node_snap.get("proc_io") or {}),
    }


class LivePerfGateDriver:
    """Live benchmark and telemetry orchestrator for dedicated performance clusters."""

    def __init__(
        self,
        *,
        hosts: list[str],
        nodes: list[str],
        workload_profile: str,
        ssh_user: str,
        evidence: Evidence,
        warp_bin: str = "warp",
        admin_client: Any | None = None,
        mode_switcher: Callable[[dict[str, str]], None] | None = None,
        warp_executor: Callable[..., dict[str, Any]] | None = None,
        collector_factory: Callable[[Path], Any] | None = None,
        clock_fn: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] = time.sleep,
        readiness_waiter: Callable[[], None] | None = None,
        readiness_timeout: float = 90.0,
        ssh_runner: Callable[[str, str], dict[str, Any]] | None = None,
        fault_controller: Callable[[str, dict[str, Any]], dict[str, Any]] | None = None,
        poller_join_timeout_seconds: float = 5.0,
    ) -> None:
        self.hosts = hosts
        self.nodes = nodes
        self.profile = WORKLOAD_PROFILES[workload_profile]
        self.ssh_user = ssh_user
        self.evidence = evidence
        self.warp_bin = warp_bin
        self._admin_client = admin_client
        self._mode_switcher = mode_switcher
        self._warp_executor = warp_executor or run_warp_workload
        self._collector_factory = collector_factory
        self._clock_fn = clock_fn
        self._sleep_fn = sleep_fn
        self._readiness_waiter = readiness_waiter
        self.readiness_timeout = readiness_timeout
        self._ssh_runner = ssh_runner
        self._fault_controller = fault_controller
        self._poller_join_timeout_seconds = float(poller_join_timeout_seconds)
        self.created_buckets: set[str] = set()
        self._dropin_written = False

    def _get_admin_client(self) -> Any:
        if self._admin_client is not None:
            return self._admin_client
        endpoints = [endpoint_url(h) if "://" in h else endpoint_url(f"http://{h}") for h in self.hosts]
        return Client(endpoints, endpoints, self.evidence)

    def _exec_ssh(self, node: str, script: str, timeout: float = 60.0) -> dict[str, Any]:
        if self._ssh_runner is not None:
            res = self._ssh_runner(node, script)
        else:
            res = run_command(
                [
                    "ssh",
                    "-o",
                    "BatchMode=yes",
                    "-o",
                    "ConnectTimeout=10",
                    "-o",
                    "StrictHostKeyChecking=accept-new",
                    f"{self.ssh_user}@{node}",
                    script,
                ],
                timeout,
            )
        if res.get("timed_out") or int(res.get("exit_code", 0)) != 0:
            raise ProbeError(
                f"SSH command failed on {node} (exit={res.get('exit_code')}): "
                f"{str(res.get('stderr', '')).strip()[:200]}",
                "INFRA_ERROR",
                cleanup_status="FAIL",
            )
        return res

    def _wait_cluster_ready(self, admin: Any) -> None:
        if self._readiness_waiter is not None:
            self._readiness_waiter()
            return
        deadline = self._clock_fn() + self.readiness_timeout
        last_err: Exception | None = None
        while True:
            all_ready = True
            for idx in range(len(self.hosts)):
                try:
                    try:
                        admin.admin("/rustfs/admin/v5/scanner?view=DETAIL", endpoint_index=idx)
                    except TypeError:
                        admin.admin("/rustfs/admin/v5/scanner?view=DETAIL")
                    if hasattr(admin, "s3"):
                        try:
                            admin.s3("list-buckets", endpoint_index=idx)
                        except TypeError:
                            admin.s3("list-buckets")
                except Exception as exc:  # noqa: BLE001
                    all_ready = False
                    last_err = exc
                    break
            if all_ready:
                return
            if self._clock_fn() >= deadline:
                raise ProbeError(
                    f"Cluster endpoints did not become ready within {self.readiness_timeout}s: {last_err}",
                    "INFRA_ERROR",
                    cleanup_status="FAIL",
                )
            self._sleep_fn(1.0)

    def _apply_cluster_env(self, env_overrides: dict[str, str], admin: Any | None = None) -> None:
        adm = admin if admin is not None else self._get_admin_client()
        if self._mode_switcher is not None:
            self._mode_switcher(env_overrides)
            self._wait_cluster_ready(adm)
            return
        dropin = render_systemd_env(env_overrides)
        self._dropin_written = True
        for node in self.nodes:
            script = (
                "set -euo pipefail; "
                "SUDO=''; [ \"$(id -u)\" -ne 0 ] && SUDO='sudo -n'; "
                "$SUDO mkdir -p /etc/systemd/system/rustfs.service.d; "
                "cat <<'EOF' | $SUDO tee /etc/systemd/system/rustfs.service.d/99-perf-gate.conf >/dev/null\n"
                f"{dropin}"
                "EOF\n"
                "$SUDO systemctl daemon-reload && $SUDO systemctl restart rustfs"
            )
            self._exec_ssh(node, script, 60.0)
        self._wait_cluster_ready(adm)

    def _create_warp_bucket(self, admin: Any, label: str) -> str:
        # CreateBucket can succeed for a bucket already owned by the caller.
        bucket = f"{label}-{secrets.token_hex(10)}"
        listing = admin.s3("list-buckets")
        buckets = listing.get("Buckets")
        if (
            listing.get("ContinuationToken")
            or listing.get("NextToken")
            or not isinstance(buckets, list)
            or any(
                not isinstance(row, Mapping) or not isinstance(row.get("Name"), str) or row["Name"] == bucket
                for row in buckets
            )
        ):
            raise ProbeError(f"Cannot confirm that Warp bucket {bucket} is unused", "BLOCKED")
        admin.s3("create-bucket", "--bucket", bucket)
        self.created_buckets.add(bucket)
        return bucket

    def _cleanup_cluster(self, admin: Any) -> dict[str, Any]:
        errors: list[str] = []
        removed_buckets: list[str] = []
        for bucket in sorted(list(self.created_buckets)):
            if not hasattr(admin, "s3"):
                errors.append(f"admin client cannot clean bucket {bucket}: missing s3() interface")
                continue
            try:
                try:
                    listing = admin.s3("list-object-versions", "--bucket", bucket)
                    for group in ("Versions", "DeleteMarkers"):
                        for row in listing.get(group, []) or []:
                            vid = row.get("VersionId")
                            args = ["delete-object", "--bucket", bucket, "--key", row["Key"]]
                            if vid and vid != "null":
                                args.extend(["--version-id", vid])
                            admin.s3(*args)
                except ProbeError:
                    objs = admin.s3("list-objects-v2", "--bucket", bucket)
                    for row in objs.get("Contents", []) or []:
                        admin.s3("delete-object", "--bucket", bucket, "--key", row["Key"])
                admin.s3("delete-bucket", "--bucket", bucket)
                self.created_buckets.discard(bucket)
                removed_buckets.append(bucket)
            except Exception as exc:  # noqa: BLE001
                errors.append(f"bucket {bucket} cleanup failed: {exc}")

        if self._dropin_written:
            dropin_ok = True
            for node in self.nodes:
                script = (
                    "set -euo pipefail; "
                    "SUDO=''; [ \"$(id -u)\" -ne 0 ] && SUDO='sudo -n'; "
                    "$SUDO rm -f /etc/systemd/system/rustfs.service.d/99-perf-gate.conf; "
                    "$SUDO systemctl daemon-reload && $SUDO systemctl restart rustfs"
                )
                try:
                    self._exec_ssh(node, script, 60.0)
                except Exception as exc:  # noqa: BLE001
                    dropin_ok = False
                    errors.append(f"systemd drop-in cleanup failed on {node}: {exc}")
            try:
                self._wait_cluster_ready(admin)
            except Exception as exc:  # noqa: BLE001
                dropin_ok = False
                errors.append(f"post-cleanup cluster readiness failed: {exc}")
            if dropin_ok:
                self._dropin_written = False

        cleanup_ok = not errors and not self.created_buckets and not self._dropin_written
        return {
            "status": "PASS" if cleanup_ok else "FAIL",
            "removed_buckets": removed_buckets,
            "remaining_buckets": sorted(self.created_buckets),
            "dropin_removed": not self._dropin_written,
            "errors": errors,
        }

    def _env_for_abba_mode(self, mode: str) -> dict[str, str]:
        mode_u = mode.upper()
        if mode_u == "A":
            return {"RUSTFS_SCANNER_ENABLED": "false", "RUSTFS_HEAL_AUTO_HEAL_ENABLE": "false"}
        if mode_u == "B":
            return {
                "RUSTFS_SCANNER_ENABLED": "true",
                "RUSTFS_SCANNER_SPEED": "default",
                "RUSTFS_SCANNER_CYCLE": "30",
            }
        return dict(DEFAULT_ALL_IN_ONE_ENV)

    def _summarize_host_window(
        self, start_snap: Mapping[str, Any], end_snap: Mapping[str, Any]
    ) -> dict[str, float]:
        raw_elapsed = float(end_snap.get("monotonic_s", 0.0)) - float(start_snap.get("monotonic_s", 0.0))
        cpus: list[float] = []
        rss_vals: list[float] = []
        start_nodes = start_snap.get("nodes") or {}
        end_nodes = end_snap.get("nodes") or {}
        for node in self.nodes:
            b_node = start_nodes.get(node)
            a_node = end_nodes.get(node)
            if (
                not isinstance(b_node, Mapping)
                or not isinstance(a_node, Mapping)
                or "error" in b_node
                or "error" in a_node
            ):
                continue
            proc_st = a_node.get("proc_status") or {}
            vm_rss = int(proc_st.get("vm_rss_bytes", 0)) if isinstance(proc_st, Mapping) else 0
            if vm_rss > 0:
                rss_vals.append(float(vm_rss) / (1024.0 * 1024.0))
            raw_cores = a_node.get("nproc") if a_node.get("nproc") is not None else b_node.get("nproc")
            total_host_cores = (
                int(raw_cores)
                if isinstance(raw_cores, (int, float)) and not isinstance(raw_cores, bool)
                else 1
            )
            if total_host_cores <= 0:
                raise ProbeError(
                    f"Node {node} reported non-positive total_host_cores={total_host_cores}",
                    "INFRA_ERROR",
                    cleanup_status="FAIL",
                )
            if raw_elapsed > 0.0 and b_node.get("proc_stat") and a_node.get("proc_stat"):
                try:
                    delta = compute_process_delta(
                        _flatten_node_proc(b_node),
                        _flatten_node_proc(a_node),
                        raw_elapsed,
                        total_host_cores=total_host_cores,
                    )
                    cpus.append(float(delta["cpu_pct_of_host"]))
                except ValueError:
                    pass
        out: dict[str, float] = {}
        if cpus:
            out["cpu_pct_of_host"] = sum(cpus) / len(cpus)
        if rss_vals:
            out["rss_mib"] = sum(rss_vals) / len(rss_vals)
        return out

    def _summarize_diskstats_window(
        self, start_snap: Mapping[str, Any], end_snap: Mapping[str, Any]
    ) -> dict[str, dict[str, float]]:
        raw_elapsed = float(end_snap.get("monotonic_s", 0.0)) - float(start_snap.get("monotonic_s", 0.0))
        if raw_elapsed <= 0.0:
            return {}
        per_dev: dict[str, list[dict[str, float]]] = {}
        start_nodes = start_snap.get("nodes") or {}
        end_nodes = end_snap.get("nodes") or {}
        for node in self.nodes:
            b_node = start_nodes.get(node)
            a_node = end_nodes.get(node)
            if not isinstance(b_node, Mapping) or not isinstance(a_node, Mapping):
                continue
            b_disks = b_node.get("diskstats")
            a_disks = a_node.get("diskstats")
            if not isinstance(b_disks, Mapping) or not isinstance(a_disks, Mapping):
                continue
            try:
                node_delta = compute_diskstats_delta(b_disks, a_disks, raw_elapsed)
            except ValueError:
                continue
            for dev, metrics in node_delta.items():
                per_dev.setdefault(dev, []).append(metrics)
        summary: dict[str, dict[str, float]] = {}
        for dev, entries in per_dev.items():
            n = float(len(entries))
            summary[dev] = {
                metric_key: sum(float(e[metric_key]) for e in entries) / n
                for metric_key in entries[0]
            }
        return summary

    def run_case(self, case_id: str) -> dict[str, Any]:
        if case_id == "perf.chaos-degraded-foreground-abba" and self._fault_controller is None:
            raise ProbeError(
                "perf.chaos-degraded-foreground-abba live execution is blocked until a supported "
                "degraded-pool fault controller is wired and validated on an isolated fleet",
                "BLOCKED",
                cleanup_status="PASS",
            )
        if not self.hosts or not self.nodes:
            raise ProbeError(
                "Dedicated performance hosts (--hosts / WARP_HOST) and nodes (--nodes / RUSTFS_NODES) are required",
                "BLOCKED",
                cleanup_status="FAIL",
            )
        admin = self._get_admin_client()
        telemetry_path = self.evidence.root / "telemetry.jsonl"
        collector = (
            self._collector_factory(telemetry_path)
            if self._collector_factory is not None
            else TelemetryCollector(
                self.nodes,
                telemetry_path,
                interval_seconds=2.0,
                ssh_user=self.ssh_user,
                clock_fn=self._clock_fn,
            )
        )
        collector.start()
        cleanup_done = False
        try:
            if case_id == "perf.scanner-impact-abba":
                phases: list[dict[str, Any]] = []
                current_mode: str | None = None
                for spec in abba_schedule(self.profile.abba_groups):
                    mode = str(spec["mode"]).upper()
                    if mode != current_mode:
                        self._apply_cluster_env(self._env_for_abba_mode(mode), admin)
                        current_mode = mode
                    bucket = self._create_warp_bucket(admin, f"perf-{mode.lower()}-g{spec['group']}p{spec['phase']}")
                    snap_start = collector.collect_once()
                    status_before = (
                        _fetch_consistent_scanner_status(admin) if mode == "C" else {}
                    )
                    workloads = []
                    for method in self.profile.methods:
                        sizes = ("default",) if method == "list" else self.profile.object_sizes
                        for size in sizes:
                            workloads.append(
                                self._warp_executor(
                                    method,
                                    hosts=self.hosts,
                                    bucket=bucket,
                                    output_dir=self.evidence.root / f"g{spec['group']}-p{spec['phase']}-{mode}",
                                    object_size="4KiB" if size == "default" else size,
                                    concurrency=self.profile.concurrency,
                                    duration=self.profile.duration,
                                    objects=self.profile.get_objects,
                                    warp_bin=self.warp_bin,
                                )
                            )
                    status_after = (
                        _fetch_consistent_scanner_status(admin) if mode == "C" else {}
                    )
                    snap_end = collector.collect_once()
                    phases.append(
                        {
                            **spec,
                            "workloads": workloads,
                            "host_telemetry": self._summarize_host_window(snap_start, snap_end),
                            "scanner_status_before": status_before,
                            "scanner_status_after": status_after,
                        }
                    )
                collector.stop()
                cleanup_report = self._cleanup_cluster(admin)
                cleanup_done = True
                return {"phases": phases, "cleanup": cleanup_report}

            if case_id == "perf.scanner-speed-budget-compliance":
                # Measure baseline foreground P99 with scanner disabled first.
                self._apply_cluster_env({"RUSTFS_SCANNER_ENABLED": "false"}, admin)
                base_wl = self._warp_executor(
                    "mixed",
                    hosts=self.hosts,
                    bucket=self._create_warp_bucket(admin, "perf-speed-baseline"),
                    output_dir=self.evidence.root / "speed-baseline",
                    object_size="4KiB",
                    concurrency=self.profile.concurrency,
                    duration=self.profile.duration,
                    objects=self.profile.get_objects,
                    warp_bin=self.warp_bin,
                )
                base_p99 = max(0.001, float(base_wl["latency_ms"]["p99"]))
                speed_runs: list[dict[str, Any]] = []
                for speed in SPEED_PROFILES:
                    env = dict(DEFAULT_ALL_IN_ONE_ENV)
                    env["RUSTFS_SCANNER_SPEED"] = speed
                    self._apply_cluster_env(env, admin)
                    bucket = self._create_warp_bucket(admin, f"perf-speed-{speed}")
                    snap_start = collector.collect_once()
                    st_before = parse_scanner_status(_fetch_consistent_scanner_status(admin))
                    t0 = self._clock_fn()
                    wl = self._warp_executor(
                        "mixed",
                        hosts=self.hosts,
                        bucket=bucket,
                        output_dir=self.evidence.root / f"speed-{speed}",
                        object_size="4KiB",
                        concurrency=self.profile.concurrency,
                        duration=self.profile.duration,
                        objects=self.profile.get_objects,
                        warp_bin=self.warp_bin,
                    )
                    elapsed_s = max(0.001, self._clock_fn() - t0)
                    raw_after = _fetch_consistent_scanner_status(admin)
                    snap_end = collector.collect_once()
                    st_after = parse_scanner_status(raw_after)
                    scanned_delta = max(0, st_after["objects_scanned"] - st_before["objects_scanned"])
                    speed_runs.append(
                        {
                            "speed": speed,
                            "scan_objects_per_sec": scanned_delta / elapsed_s,
                            "foreground_p99_ratio": float(wl["latency_ms"]["p99"]) / base_p99,
                            "scanner_status": raw_after,
                            "diskstats_delta": self._summarize_diskstats_window(snap_start, snap_end),
                        }
                    )
                collector.stop()
                cleanup_report = self._cleanup_cluster(admin)
                cleanup_done = True
                return {"speed_runs": speed_runs, "cleanup": cleanup_report}

            if case_id in {"perf.scanner-soak-6h", "perf.scanner-soak-24h"}:
                target_hours = 24.0 if case_id.endswith("24h") else 6.0
                min_windows = max(4, int(os.environ.get("RUSTFS_SOAK_MIN_WINDOWS", "4")))
                self._apply_cluster_env(dict(DEFAULT_ALL_IN_ONE_ENV), admin)
                bucket = self._create_warp_bucket(admin, "perf-soak-mixed")
                status_before = _fetch_consistent_scanner_status(admin)
                soak_samples: list[dict[str, Any]] = []
                start_mono = self._clock_fn()
                idx = 0
                while (
                    len(soak_samples) < min_windows
                    or (self._clock_fn() - start_mono) < target_hours * 3600.0
                    or (soak_samples[-1]["elapsed_hours"] - soak_samples[0]["elapsed_hours"]) < target_hours * 0.95
                ):
                    iter_start = self._clock_fn()
                    wl = self._warp_executor(
                        "mixed",
                        hosts=self.hosts,
                        bucket=bucket,
                        output_dir=self.evidence.root / f"soak-w{idx:03d}",
                        object_size="4KiB",
                        concurrency=self.profile.concurrency,
                        duration=self.profile.duration,
                        objects=self.profile.get_objects,
                        warp_bin=self.warp_bin,
                    )
                    host_snap = collector.collect_once()
                    st_raw = _fetch_consistent_scanner_status(admin)
                    st = parse_scanner_status(st_raw)
                    node_metrics: dict[str, dict[str, Any]] = {}
                    node_errors: dict[str, str] = {}
                    raw_nodes = host_snap.get("nodes") or {}
                    for node in self.nodes:
                        ninfo = raw_nodes.get(node)
                        if not isinstance(ninfo, Mapping):
                            node_errors[node] = "missing node telemetry snapshot"
                            continue
                        if "error" in ninfo:
                            node_errors[node] = str(ninfo["error"])
                            continue
                        proc_st = ninfo.get("proc_status")
                        vm_rss = int(proc_st.get("vm_rss_bytes", 0)) if isinstance(proc_st, Mapping) else 0
                        fd_cnt = int(ninfo.get("fd_count", -1))
                        if not isinstance(proc_st, Mapping) or vm_rss <= 0 or fd_cnt < 0:
                            node_errors[node] = (
                                f"invalid proc_status/fd telemetry (vm_rss_bytes={vm_rss}, fd_count={fd_cnt})"
                            )
                            continue
                        node_metrics[node] = {
                            "rss_mib": float(vm_rss) / (1024.0 * 1024.0),
                            "fd_count": fd_cnt,
                        }
                    elapsed_h = (self._clock_fn() - start_mono) / 3600.0
                    soak_samples.append(
                        {
                            "elapsed_hours": elapsed_h,
                            "nodes": node_metrics,
                            "node_errors": node_errors,
                            "cycle_duration_seconds": st["cycle_duration_seconds"],
                            "p99_ms": float(wl["latency_ms"]["p99"]),
                            "p999_ms": float(wl["latency_ms"]["p999"]),
                            "foreground_errors": int(wl.get("error_count", 0)),
                            "queues": st["queues"],
                        }
                    )
                    idx += 1
                    if (
                        len(soak_samples) < min_windows
                        or (self._clock_fn() - start_mono) < target_hours * 3600.0
                        or (soak_samples[-1]["elapsed_hours"] - soak_samples[0]["elapsed_hours"]) < target_hours * 0.95
                    ) and self._clock_fn() <= iter_start:
                        self._sleep_fn(1.0)
                        if self._clock_fn() <= iter_start:
                            raise ProbeError(
                                "Monotonic clock did not advance during soak execution",
                                "INFRA_ERROR",
                                cleanup_status="FAIL",
                            )

                status_after = _fetch_consistent_scanner_status(admin)
                final_usage = admin.admin("/rustfs/admin/v5/dataUsage?view=DETAIL")
                collector.stop()
                cleanup_report = self._cleanup_cluster(admin)
                cleanup_done = True
                return {
                    "samples": soak_samples,
                    "scanner_status_before": status_before,
                    "scanner_status_after": status_after,
                    "final_datausageinfo": final_usage,
                    "cleanup": cleanup_report,
                }

            if case_id == "perf.chaos-degraded-foreground-abba":
                assert self._fault_controller is not None
                phases: list[dict[str, Any]] = []
                current_mode: str | None = None
                fg_methods = ("put", "get", "head", "list")
                unrecovered_fault_spec: dict[str, Any] | None = None
                try:
                    for spec in chaos_abba_schedule(self.profile.abba_groups):
                        mode = str(spec["mode"]).upper()
                        if mode != current_mode:
                            env_cfg = (
                                self._env_for_abba_mode("A") if mode == "A" else self._env_for_abba_mode("C")
                            )
                            self._apply_cluster_env(env_cfg, admin)
                            current_mode = mode
                        bucket = self._create_warp_bucket(
                            admin, f"perf-chaos-{mode.lower()}-g{spec['group']}p{spec['phase']}"
                        )
                        snap_start = collector.collect_once()
                        poller: AdminSnapshotPoller | None = None
                        activity_sampler: _ChaosActivitySampler | None = None
                        recovery_armed = False
                        fault_info: dict[str, Any] = {}
                        recovery_info: dict[str, Any] = {}
                        recovery_error: str | None = None
                        fault_injected_at_secs: float | None = None
                        recovery_started_secs: float | None = None
                        status_before: dict[str, Any] = {}
                        status_after: dict[str, Any] = {}
                        scanner_window_samples: list[dict[str, Any]] = []
                        heal_window_samples: list[dict[str, Any]] = []
                        workloads: list[dict[str, Any]] = []
                        progress_samples: list[dict[str, Any]] = []
                        measured_stalls: list[float] = []
                        phase_start = self._clock_fn()
                        primary_exc: BaseException | None = None
                        poll_summary: dict[str, Any] | None = None
                        sampler_summary: dict[str, Any] | None = None
                        try:
                            if mode == "B":
                                # Arm recovery BEFORE calling inject so partially applied faults
                                # that raise during degradation confirmation still run idempotent rollback.
                                recovery_armed = True
                                unrecovered_fault_spec = dict(spec)
                                fault_info = dict(self._fault_controller("inject", dict(spec)) or {})
                                fault_injected_at_secs = max(0.0, self._clock_fn() - phase_start)
                                poller = AdminSnapshotPoller(
                                    admin,
                                    concurrency=CHAOS_MIN_ADMIN_POLL_CONCURRENCY,
                                    interval_seconds=0.02,
                                    join_timeout_seconds=self._poller_join_timeout_seconds,
                                    clock_fn=self._clock_fn,
                                    sleep_fn=self._sleep_fn,
                                    time_origin=phase_start,
                                )
                                poller.start()
                                activity_sampler = _ChaosActivitySampler(
                                    admin=admin,
                                    fault_controller=self._fault_controller,
                                    spec=spec,
                                    phase_start=phase_start,
                                    clock_fn=self._clock_fn,
                                    interval_seconds=0.005,
                                    join_timeout_seconds=self._poller_join_timeout_seconds,
                                )
                                activity_sampler.start()
                            for method in fg_methods:
                                sizes = ("default",) if method in {"head", "list"} else (self.profile.object_sizes[0],)
                                for size in sizes:
                                    resolved_size = "4KiB" if size == "default" else size
                                    workload_id = (
                                        f"g{spec['group']}-p{spec['phase']}-{mode.lower()}-{method}-{resolved_size}"
                                    )
                                    wl_start = max(0.0, self._clock_fn() - phase_start)
                                    if poller is not None:
                                        poller.enter_foreground_window(workload_id, wl_start)
                                    if activity_sampler is not None:
                                        activity_sampler.enter_workload(workload_id, wl_start)
                                    try:
                                        warp_invoked_phase_s = max(wl_start, self._clock_fn() - phase_start)
                                        wl = dict(
                                            self._warp_executor(
                                                method,
                                                hosts=self.hosts,
                                                bucket=bucket,
                                                output_dir=self.evidence.root
                                                / f"chaos-g{spec['group']}-p{spec['phase']}-{mode}-{method}",
                                                object_size=resolved_size,
                                                concurrency=self.profile.concurrency,
                                                duration=self.profile.duration,
                                                objects=self.profile.get_objects,
                                                warp_bin=self.warp_bin,
                                            )
                                        )
                                    finally:
                                        wl_end = max(wl_start, self._clock_fn() - phase_start)
                                        if poller is not None:
                                            poller.exit_foreground_window(workload_id, wl_end)
                                        if activity_sampler is not None:
                                            activity_sampler.exit_workload(workload_id)
                                    wl.setdefault("workload_id", workload_id)
                                    wl["wrapper_phase_start_secs"] = wl_start
                                    wl["wrapper_phase_end_secs"] = wl_end
                                    wrapper_dur = max(0.0, wl_end - wl_start)
                                    # Translate Warp's independently measured benchmark bounds into the phase
                                    # clock using the monotonic subprocess anchor captured alongside
                                    # process_wall_start_s (excluding pre-subprocess wrapper setup).
                                    proc_anchor_s = warp_invoked_phase_s
                                    proc_anchor_end_s = wl_end
                                    raw_p_phase_s = wl.get("process_phase_start_secs")
                                    raw_p_mono_s = wl.get("process_mono_start_s")
                                    raw_p_mono_e = wl.get("process_mono_end_s")
                                    if (
                                        isinstance(raw_p_phase_s, (int, float))
                                        and not isinstance(raw_p_phase_s, bool)
                                        and math.isfinite(float(raw_p_phase_s))
                                    ):
                                        proc_anchor_s = max(wl_start, float(raw_p_phase_s))
                                    elif (
                                        isinstance(raw_p_mono_s, (int, float))
                                        and not isinstance(raw_p_mono_s, bool)
                                        and math.isfinite(float(raw_p_mono_s))
                                    ):
                                        cand_mono_s = float(raw_p_mono_s) - phase_start
                                        if self._clock_fn is time.monotonic or (
                                            wl_start - 1e-6 <= cand_mono_s <= wl_end + 1e-6
                                        ):
                                            proc_anchor_s = max(wl_start, cand_mono_s)
                                    if (
                                        isinstance(raw_p_mono_e, (int, float))
                                        and not isinstance(raw_p_mono_e, bool)
                                        and math.isfinite(float(raw_p_mono_e))
                                    ):
                                        cand_mono_e = float(raw_p_mono_e) - phase_start
                                        if self._clock_fn is time.monotonic or (
                                            proc_anchor_s <= cand_mono_e <= wl_end + 1e-6
                                        ):
                                            proc_anchor_end_s = min(wl_end, max(proc_anchor_s, cand_mono_e))
                                    bounds_independent = wl.get("benchmark_bounds_independent") is not False
                                    bench_phase_s: float | None = None
                                    bench_phase_e: float | None = None
                                    raw_bp_s = wl.get("benchmark_phase_start_secs")
                                    raw_bp_e = wl.get("benchmark_phase_end_secs")
                                    if (
                                        bounds_independent
                                        and isinstance(raw_bp_s, (int, float))
                                        and isinstance(raw_bp_e, (int, float))
                                        and not isinstance(raw_bp_s, bool)
                                        and not isinstance(raw_bp_e, bool)
                                        and math.isfinite(float(raw_bp_s))
                                        and math.isfinite(float(raw_bp_e))
                                        and float(raw_bp_e) > float(raw_bp_s)
                                    ):
                                        bench_phase_s = float(raw_bp_s)
                                        bench_phase_e = float(raw_bp_e)
                                    elif bounds_independent:
                                        b_epoch_s = wl.get("benchmark_start_s")
                                        b_epoch_e = wl.get("benchmark_end_s")
                                        p_wall_s = wl.get("process_wall_start_s")
                                        p_wall_e = wl.get("process_wall_end_s")
                                        b_offset = wl.get("benchmark_offset_secs")
                                        b_dur = wl.get("duration_seconds")
                                        if (
                                            isinstance(b_epoch_s, (int, float))
                                            and isinstance(b_epoch_e, (int, float))
                                            and isinstance(p_wall_s, (int, float))
                                            and isinstance(p_wall_e, (int, float))
                                            and not any(
                                                isinstance(x, bool) for x in (b_epoch_s, b_epoch_e, p_wall_s, p_wall_e)
                                            )
                                            and float(b_epoch_e) > float(b_epoch_s)
                                            and float(b_epoch_s) >= float(p_wall_s) - 0.5
                                            and float(b_epoch_e) <= float(p_wall_e) + 0.5
                                        ):
                                            off_s = max(0.0, float(b_epoch_s) - float(p_wall_s))
                                            span_s = float(b_epoch_e) - float(b_epoch_s)
                                            cand_s = proc_anchor_s + off_s
                                            cand_e = (
                                                min(proc_anchor_end_s, cand_s + span_s)
                                                if proc_anchor_end_s > cand_s
                                                else (cand_s + span_s)
                                            )
                                            if cand_e > cand_s:
                                                bench_phase_s, bench_phase_e = cand_s, cand_e
                                        elif (
                                            isinstance(b_offset, (int, float))
                                            and not isinstance(b_offset, bool)
                                            and math.isfinite(float(b_offset))
                                            and float(b_offset) >= 0.0
                                            and isinstance(b_dur, (int, float))
                                            and not isinstance(b_dur, bool)
                                            and math.isfinite(float(b_dur))
                                            and float(b_dur) > 0.0
                                        ):
                                            cand_s = proc_anchor_s + float(b_offset)
                                            cand_e = (
                                                min(proc_anchor_end_s, cand_s + float(b_dur))
                                                if proc_anchor_end_s > cand_s
                                                else (cand_s + float(b_dur))
                                            )
                                            if cand_e > cand_s:
                                                bench_phase_s, bench_phase_e = cand_s, cand_e
                                        elif (
                                            isinstance(b_dur, (int, float))
                                            and not isinstance(b_dur, bool)
                                            and math.isfinite(float(b_dur))
                                            and float(b_dur) > 0.0
                                            and wrapper_dur > 0.0
                                            and abs(wrapper_dur - float(b_dur)) <= 0.05
                                        ):
                                            # Measured benchmark duration accounts for the entire wrapper call
                                            # (no unaligned setup/teardown gap).
                                            bench_phase_s, bench_phase_e = wl_start, wl_end

                                    if bench_phase_s is not None and bench_phase_e is not None:
                                        wl["benchmark_phase_start_secs"] = bench_phase_s
                                        wl["benchmark_phase_end_secs"] = bench_phase_e
                                        wl["chaos_overlap_bounds_aligned"] = True
                                        if poller is not None:
                                            poller.refine_foreground_window(
                                                str(wl["workload_id"]),
                                                bench_phase_s,
                                                bench_phase_e,
                                            )
                                        if activity_sampler is not None:
                                            activity_sampler.refine_workload_window(
                                                str(wl["workload_id"]),
                                                bench_phase_s,
                                                bench_phase_e,
                                            )
                                    else:
                                        wl["chaos_overlap_bounds_aligned"] = False
                                        if poller is not None:
                                            poller.refine_foreground_window(str(wl["workload_id"]), None, None)
                                        if activity_sampler is not None:
                                            activity_sampler.refine_workload_window(str(wl["workload_id"]), None, None)

                                    has_own_observed_bounds = (
                                        wl.get("observed_window_start_secs") is not None
                                        or wl.get("observed_window_end_secs") is not None
                                    )
                                    if (
                                        bounds_independent
                                        and bench_phase_s is not None
                                        and bench_phase_e is not None
                                        and not has_own_observed_bounds
                                        and wl.get("window_start_secs") is None
                                        and wl.get("window_end_secs") is None
                                    ):
                                        wl["window_start_secs"] = bench_phase_s
                                        wl["window_end_secs"] = bench_phase_e
                                    workloads.append(wl)
                                    wl_progress = wl.get("progress_samples")
                                    if isinstance(wl_progress, list) and wl_progress:
                                        for pt in wl_progress:
                                            if isinstance(pt, Mapping):
                                                progress_samples.append(
                                                    {
                                                        "workload_id": wl["workload_id"],
                                                        "method": method,
                                                        "object_size": wl.get("object_size", resolved_size),
                                                        **dict(pt),
                                                    }
                                                )
                                    source_fmt = str(wl.get("source_format") or "").strip().lower()
                                    is_summary_only = source_fmt in {"summary", "text-summary", "warp-summary-json"}
                                    raw_stall = None if is_summary_only else wl.get("max_stall_secs")
                                    if raw_stall is None and not is_summary_only:
                                        raw_stall = wl.get("stall_secs")
                                    if (
                                        isinstance(raw_stall, (int, float))
                                        and not isinstance(raw_stall, bool)
                                        and math.isfinite(float(raw_stall))
                                        and float(raw_stall) >= 0.0
                                    ):
                                        measured_stalls.append(float(raw_stall))
                        except BaseException as exc:  # noqa: BLE001
                            primary_exc = exc
                        finally:
                            if activity_sampler is not None:
                                sampler_summary = activity_sampler.stop()
                                status_before = sampler_summary["status_before"]
                                status_after = sampler_summary["status_after"]
                                scanner_window_samples = sampler_summary["scanner_window_samples"]
                                heal_window_samples = sampler_summary["heal_window_samples"]
                                if primary_exc is None and sampler_summary["fatal_error"] is not None:
                                    primary_exc = sampler_summary["fatal_error"]
                            poll_summary = poller.stop() if poller is not None else None
                            if poll_summary is not None:
                                self.evidence.save(
                                    f"chaos-g{spec['group']}-p{spec['phase']}-admin-polling",
                                    poll_summary,
                                )
                            if recovery_armed:
                                recovery_started_secs = max(0.0, self._clock_fn() - phase_start)
                                try:
                                    recovery_info = dict(self._fault_controller("recover", dict(spec)) or {})
                                except Exception as rec_exc:  # noqa: BLE001
                                    recovery_error = f"{type(rec_exc).__name__}: {rec_exc}"
                                    recovery_info = {"fault_recovered": False, "recovery_error": recovery_error}
                                if recovery_error is None and recovery_info.get("fault_recovered") is True:
                                    unrecovered_fault_spec = None

                        if recovery_armed and (
                            unrecovered_fault_spec is not None or recovery_info.get("fault_recovered") is not True
                        ):
                            suffix = (
                                f" (triggered after {type(primary_exc).__name__}: {primary_exc})"
                                if primary_exc is not None
                                else ""
                            )
                            raise ProbeError(
                                f"Mode B group={spec['group']} phase={spec['phase']} degraded-pool fault recovery "
                                f"was not confirmed (fault_recovered={recovery_info.get('fault_recovered')!r}, "
                                f"error={recovery_error!r}); aborting immediately before subsequent phases{suffix}",
                                "FAIL",
                                cleanup_status="FAIL",
                            )
                        if sampler_summary is not None and sampler_summary.get("dangling_thread"):
                            dangling_err = sampler_summary.get("fatal_error")
                            if isinstance(dangling_err, ProbeError):
                                raise dangling_err
                            raise ProbeError(
                                f"_ChaosActivitySampler left a live thread ({sampler_summary.get('dangling_thread_name')}) "
                                f"after {self._poller_join_timeout_seconds:.2f}s stop timeout; aborting phase",
                                "FAIL",
                                cleanup_status="FAIL",
                            )
                        if primary_exc is not None:
                            raise primary_exc
                        if poll_summary is not None and int(poll_summary.get("dangling_threads", 0)) > 0:
                            dangling_names = ", ".join(poll_summary.get("dangling_thread_names") or [])
                            raise ProbeError(
                                f"AdminSnapshotPoller left {poll_summary['dangling_threads']} live thread(s) "
                                f"after {self._poller_join_timeout_seconds:.2f}s stop timeout ({dangling_names}); "
                                "aborting phase to prevent Mode A contamination",
                                "FAIL",
                                cleanup_status="FAIL",
                            )
                        snap_end = collector.collect_once()
                        phase_entry: dict[str, Any] = {
                            **spec,
                            "workloads": workloads,
                            "host_telemetry": self._summarize_host_window(snap_start, snap_end),
                            "progress_samples": progress_samples,
                        }
                        if measured_stalls and len(measured_stalls) == len(workloads):
                            phase_entry["foreground_stall_secs"] = max(measured_stalls)
                        if mode == "B":
                            in_win_healed_before = heal_window_samples[0]["healed_items"] if heal_window_samples else 0
                            in_win_healed_after = heal_window_samples[-1]["healed_items"] if heal_window_samples else 0
                            in_win_healed_delta = max(0, in_win_healed_after - in_win_healed_before)
                            in_win_heal_errors = max(
                                (int(pt["heal_errors"]) for pt in heal_window_samples),
                                default=0,
                            )
                            phase_entry["scanner_status_before"] = status_before
                            phase_entry["scanner_status_after"] = status_after
                            phase_entry["scanner_window_samples"] = scanner_window_samples
                            phase_entry["admin_polling"] = poll_summary
                            phase_entry["ec_heal_fault"] = {
                                **fault_info,
                                "fault_injected_at_secs": fault_injected_at_secs,
                                "healed_items_before": in_win_healed_before,
                                "healed_items_after": in_win_healed_after,
                                "healed_items_delta": in_win_healed_delta,
                                "heal_errors": in_win_heal_errors,
                                "heal_window_samples": heal_window_samples,
                                "recovery_started_secs": recovery_started_secs,
                                "fault_recovered": recovery_info.get("fault_recovered") is True,
                                "recovery": recovery_info,
                            }
                        phases.append(phase_entry)
                finally:
                    if unrecovered_fault_spec is not None and self._fault_controller is not None:
                        try:
                            last_rec = dict(self._fault_controller("recover", dict(unrecovered_fault_spec)) or {})
                            if last_rec.get("fault_recovered") is True:
                                unrecovered_fault_spec = None
                        except Exception:  # noqa: BLE001
                            pass
                collector.stop()
                cleanup_report = self._cleanup_cluster(admin)
                if unrecovered_fault_spec is not None:
                    cleanup_report = {
                        **cleanup_report,
                        "status": "FAIL",
                        "unrecovered_fault": dict(unrecovered_fault_spec),
                    }
                cleanup_done = True
                return {"phases": phases, "cleanup": cleanup_report}

            raise ValueError(f"unsupported perf gate case: {case_id}")
        finally:
            collector.stop()
            if not cleanup_done:
                try:
                    self._cleanup_cluster(admin)
                except Exception:  # noqa: BLE001
                    pass


def execute_perf_case(
    case_id: str,
    artifacts_dir: Path,
    provenance: Mapping[str, Any],
    *,
    environment_profile: str = "performance-4x4-dedicated",
    workload_profile: str = "nightly",
    media: str = "flash",
    catalog_path: Path = ROOT / "validation-cases.json",
    thresholds: PerfGateThresholds | None = None,
    historical_baseline: Mapping[str, Any] | None = None,
    observations: Mapping[str, Any] | None = None,
    executor: Callable[[str, Evidence], Mapping[str, Any]] | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Execute or evaluate one performance gate case and write canonical receipts + dashboard report."""

    artifacts_dir = Path(artifacts_dir)
    evidence = Evidence(artifacts_dir / "evidence" / case_id)
    started_at = utc_now()
    cases_dir = artifacts_dir / "cases"
    cases_dir.mkdir(parents=True, exist_ok=True)
    receipt_path = cases_dir / f"{case_id}.json"

    prefix = f"evidence/{case_id}/"
    evaluation: dict[str, Any] = {"gate": case_id, "passed": False, "failures": [], "assertion_groups": {}}
    execution_mode = "offline-evaluator" if observations is not None else "live"
    try:
        case_source_status = load_perf_catalog_case(catalog_path, case_id)["source_status"]
    except (OSError, ValueError, KeyError, json.JSONDecodeError):
        case_source_status = "planned" if case_id in PLANNED_PERF_CASES else "implemented"

    try:
        if observations is not None:
            collected = dict(observations)
        elif executor is not None:
            collected = dict(executor(case_id, evidence))
        else:
            hosts_raw = os.environ.get("WARP_HOST", "")
            nodes_raw = os.environ.get("RUSTFS_NODES", "")
            driver = LivePerfGateDriver(
                hosts=[h for h in re.split(r"[\s,]+", hosts_raw.strip()) if h],
                nodes=[n for n in re.split(r"[\s,]+", nodes_raw.strip()) if n],
                workload_profile=workload_profile,
                ssh_user=os.environ.get("RUSTFS_SSH_USER", "azureuser"),
                evidence=evidence,
            )
            collected = driver.run_case(case_id)

        obs_file = evidence.save("observations", collected)
        evaluation = evaluate_perf_case(
            case_id,
            collected,
            media=media,
            thresholds=thresholds,
            historical_baseline=historical_baseline,
            environment_profile=environment_profile,
        )
        eval_file = evidence.save("gate-evaluation", evaluation)

        cleanup_raw = collected.get("cleanup")
        cleanup_status = (
            "PASS"
            if isinstance(cleanup_raw, Mapping) and cleanup_raw.get("status") == "PASS"
            else "FAIL"
        )
        cleanup_info = dict(cleanup_raw) if isinstance(cleanup_raw, Mapping) else {"reason": "missing cleanup report"}
        cleanup_file = evidence.save("cleanup", {**cleanup_info, "status": cleanup_status})

        eval_passed = bool(evaluation.get("passed"))
        is_planned = case_source_status == "planned"
        dash_verdict = (
            ("BLOCKED" if (eval_passed and cleanup_status == "PASS") else "FAIL")
            if is_planned
            else ("PASS" if (eval_passed and cleanup_status == "PASS") else "FAIL")
        )
        dashboard = build_dashboard_report(
            case_id,
            evaluation,
            provenance=provenance,
            metadata={"workload_profile": workload_profile, "media": media, "environment_profile": environment_profile},
            execution_mode=execution_mode,
            verdict_override=dash_verdict,
            offline_evaluation_passed=eval_passed if execution_mode == "offline-evaluator" else None,
        )
        dash_file = evidence.save("dashboard-report", dashboard)
        _atomic_write_json(artifacts_dir / f"dashboard-report-{case_id}.json", dashboard)
        _atomic_write_json(
            artifacts_dir / "dashboard-report.json",
            {**dashboard, "cases": {case_id: dashboard}},
        )

        evidence_files = [prefix + eval_file, prefix + dash_file, prefix + obs_file]
        receipt = build_validation_receipt(
            case_id,
            evaluation,
            catalog_path=catalog_path,
            profile=environment_profile,
            provenance=provenance,
            cleanup_status=cleanup_status,
            cleanup_evidence_rel=prefix + cleanup_file,
            evidence_files=evidence_files,
            started_at=started_at,
            finished_at=utc_now(),
            execution_mode=execution_mode,
        )
    except ProbeError as exc:
        err_file = evidence.save("probe-error", {"verdict": exc.verdict, "reason": str(exc)})
        receipt = {
            "schema_version": 1,
            "case_id": case_id,
            "source_status": case_source_status,
            "execution_mode": execution_mode,
            "profile": environment_profile,
            "migration_status": "unverified",
            "verdict": exc.verdict,
            "started_at": started_at,
            "finished_at": utc_now(),
            "cleanup_status": exc.cleanup_status if exc.cleanup_status in {"PASS", "FAIL"} else "FAIL",
            "provenance": dict(provenance),
            "assertions": [],
            "evidence": [prefix + err_file],
            "reason": str(exc),
        }
    except Exception as exc:  # noqa: BLE001
        err_file = evidence.save("runner-error", {"type": type(exc).__name__, "reason": str(exc)})
        receipt = {
            "schema_version": 1,
            "case_id": case_id,
            "source_status": case_source_status,
            "execution_mode": execution_mode,
            "profile": environment_profile,
            "migration_status": "unverified",
            "verdict": "INFRA_ERROR",
            "started_at": started_at,
            "finished_at": utc_now(),
            "cleanup_status": "FAIL",
            "provenance": dict(provenance),
            "assertions": [],
            "evidence": [prefix + err_file],
            "reason": f"{type(exc).__name__}: {exc}",
        }

    _atomic_write_json(receipt_path, receipt)
    return receipt, evaluation


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--validation-case", help="Canonical perf.scanner-* or perf.chaos-* case ID")
    parser.add_argument("--cases", default="perf.scanner-impact-abba", help="Comma-separated case IDs or 'all'")
    parser.add_argument("--candidate-manifest", type=Path, help="Candidate manifest JSON")
    parser.add_argument("--testing-commit", help="40-hex auto-testing commit SHA")
    parser.add_argument(
        "--validation-artifacts-dir",
        "--artifacts-dir",
        dest="artifacts_dir",
        type=Path,
        help="Fresh directory for receipts, dashboard JSON, and Markdown reports",
    )
    parser.add_argument(
        "--profile",
        choices=("smoke", "nightly", "weekly", "monthly"),
        default=os.environ.get("RUSTFS_PERF_GATE_PROFILE", "nightly"),
        help="Workload scale profile (smoke=2k, nightly=50k, weekly=200k, monthly=250k objects)",
    )
    parser.add_argument(
        "--environment-profile",
        choices=("performance-4x4-dedicated", "configured-endpoint"),
        default="performance-4x4-dedicated",
        help="Target environment recorded in validation receipt",
    )
    parser.add_argument(
        "--media",
        choices=("flash", "hdd"),
        default=os.environ.get("RUSTFS_PERF_MEDIA", "flash"),
    )
    parser.add_argument(
        "--baseline-json",
        type=Path,
        default=(Path(os.environ["RUSTFS_PERF_BASELINE"]) if os.environ.get("RUSTFS_PERF_BASELINE") else None),
        help="Optional historical release baseline JSON",
    )
    parser.add_argument("--observations-file", type=Path, help="Pre-recorded JSON observations for offline evaluation")
    parser.add_argument("--rc-bin", default=os.environ.get("RUSTFS_RC_BIN", "rc"))
    parser.add_argument("--binary-sha256", help="Override candidate binary SHA-256")
    parser.add_argument("--catalog", type=Path, default=ROOT / "validation-cases.json")
    parser.add_argument("--dry-run", action="store_true", help="Print preregistered plan and thresholds")
    parser.add_argument("-y", "--yes", action="store_true", help="Accept non-interactive execution")
    args = parser.parse_args(argv)

    try:
        selected = select_perf_cases(args.validation_case or args.cases)
        wl_profile = WORKLOAD_PROFILES[args.profile]
        thresholds = PerfGateThresholds()

        if args.dry_run:
            print(
                json.dumps(
                    {
                        "cases": selected,
                        "workload_profile": args.profile,
                        "media": args.media,
                        "seed_plan": build_deep_namespace_seed_plan(
                            wl_profile.seed_objects,
                            depth=wl_profile.namespace_depth,
                            fanout=wl_profile.namespace_fanout,
                        ),
                        "abba_schedule": abba_schedule(wl_profile.abba_groups),
                        "chaos_abba_schedule": chaos_abba_schedule(wl_profile.abba_groups),
                        "speed_profiles": list(SPEED_PROFILES),
                        "thresholds": thresholds.to_dict(),
                    },
                    indent=2,
                )
            )
            return 0

        if not args.artifacts_dir or not args.candidate_manifest:
            raise ProbeError(
                "--validation-artifacts-dir and --candidate-manifest are required unless --dry-run is set",
                "INFRA_ERROR",
            )
        if args.artifacts_dir.exists():
            raise ProbeError(f"Artifacts directory already exists: {args.artifacts_dir}", "INFRA_ERROR")

        provenance = build_provenance(
            args.candidate_manifest,
            testing_commit=args.testing_commit,
            rc_bin=args.rc_bin,
            binary_sha256=args.binary_sha256,
        )
        baseline = (
            json.loads(args.baseline_json.read_text(encoding="utf-8"))
            if args.baseline_json is not None
            else None
        )
        preloaded: dict[str, Any] = {}
        if args.observations_file is not None:
            loaded = json.loads(args.observations_file.read_text(encoding="utf-8"))
            if isinstance(loaded, dict) and any(key in loaded for key in ALL_PERF_CASES):
                preloaded = loaded
            elif isinstance(loaded, dict) and len(selected) == 1:
                preloaded = {selected[0]: loaded}
            else:
                raise ProbeError("Invalid --observations-file structure", "INFRA_ERROR")
            for case_id in selected:
                if not isinstance(preloaded.get(case_id), dict):
                    raise ProbeError(f"Missing or invalid observations for {case_id}", "INFRA_ERROR")

        args.artifacts_dir.mkdir(parents=True)
        _atomic_write_json(
            args.artifacts_dir / "run-configuration.json",
            {
                "selected_cases": selected,
                "workload_profile": args.profile,
                "environment_profile": args.environment_profile,
                "media": args.media,
                "thresholds": thresholds.to_dict(),
                "provenance": provenance,
            },
        )

        results: list[dict[str, Any]] = []
        evaluations: dict[str, dict[str, Any]] = {}
        dashboards: dict[str, dict[str, Any]] = {}
        for case_id in selected:
            receipt, ev = execute_perf_case(
                case_id,
                args.artifacts_dir,
                provenance,
                environment_profile=args.environment_profile,
                workload_profile=args.profile,
                media=args.media,
                catalog_path=args.catalog,
                thresholds=thresholds,
                historical_baseline=baseline,
                observations=preloaded[case_id] if args.observations_file is not None else None,
            )
            results.append(receipt)
            evaluations[case_id] = ev
            per_case_dash = args.artifacts_dir / f"dashboard-report-{case_id}.json"
            if per_case_dash.is_file():
                dashboards[case_id] = json.loads(per_case_dash.read_text(encoding="utf-8"))

        if all(res["verdict"] == "PASS" for res in results):
            agg_verdict = "PASS"
        elif any(res["verdict"] in {"FAIL", "INFRA_ERROR"} for res in results):
            agg_verdict = "FAIL"
        elif any(res["verdict"] == "BLOCKED" for res in results):
            agg_verdict = "BLOCKED"
        else:
            agg_verdict = "FAIL"
        aggregated_dashboard: dict[str, Any] = {
            "schema_version": 1,
            "report_type": "scanner-performance-gate",
            "generated_at": utc_now(),
            "execution_mode": "offline-evaluator" if args.observations_file is not None else "live",
            "verdict": agg_verdict,
            "selected_cases": selected,
            "provenance": dict(provenance),
            "metadata": {
                "workload_profile": args.profile,
                "media": args.media,
                "environment_profile": args.environment_profile,
            },
            "cases": dashboards,
        }
        if len(selected) == 1 and selected[0] in dashboards:
            single = dashboards[selected[0]]
            aggregated_dashboard["case_id"] = single["case_id"]
            aggregated_dashboard["evaluation"] = single["evaluation"]
        _atomic_write_json(args.artifacts_dir / "dashboard-report.json", aggregated_dashboard)

        markdown = render_markdown_summary(results, evaluations)
        (args.artifacts_dir / "summary.md").write_text(markdown, encoding="utf-8")
        (args.artifacts_dir / "report.md").write_text(markdown, encoding="utf-8")
        _atomic_write_json(
            args.artifacts_dir / "summary.json",
            {
                "verdicts": dict(Counter(res["verdict"] for res in results)),
                "results": results,
            },
        )
        return 0 if all(res["verdict"] == "PASS" for res in results) else 1
    except (OSError, ValueError, ProbeError) as exc:
        print(f"scanner perf gate runner: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
