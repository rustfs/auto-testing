#!/usr/bin/env python3
"""Regression and contract tests for RustFS Issue #10746.

Covers scanner convergence and certification on traditional HDD deployments
when wide multi-prefix buckets coexist with unhealable orphan UUID ``part.1``
residue lacking ``xl.meta``, foreground S3 PUT/GET latency SLA enforcement
under active scanning, and detection of ``.usage-cache.bin.bkp`` backup
timeout loops and ``capacity scan timed out`` retry storms.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from datetime import datetime, timezone
import hashlib
import hmac
from http.client import HTTPConnection, HTTPException, HTTPSConnection
import json
import os
from pathlib import Path
import re
import secrets
import socket
import subprocess
import tempfile
import threading
import time
from typing import Any, Mapping, Sequence
import unittest
from urllib import parse
import uuid

from scripts.heal_timeout_followup import canonical_query
from scripts.perf_gate.telemetry import parse_datausageinfo, parse_scanner_status
from scripts.perf_gate.warp_runner import compute_percentiles
from scripts.sts_root_regression import stop_process
from scripts.validation_scanner_usage.client import ProbeError, bucket_view
from scripts.validation_scanner_usage.cycle import CycleTracker


ISSUE_ID = 10746
WIDE_PREFIX_COUNT = 160
DEFAULT_REGION = "us-east-1"

SCANNER_HDD_CONVERGENCE_ENV: dict[str, str] = {
    "RUSTFS_SCANNER_ENABLED": "true",
    "RUSTFS_SCANNER_SPEED": "fastest",
    "RUSTFS_SCANNER_CYCLE_MAX_DURATION_SECS": "0",
    "RUSTFS_SCANNER_CACHE_SAVE_TIMEOUT_SECS": "600",
}

_CACHE_BACKUP_TIMEOUT_RE = re.compile(
    r"scanner\s+cache\s+backup\s+save\s+timed\s+out",
    re.IGNORECASE,
)
_USAGE_CACHE_BKP_ERROR_RE = re.compile(
    r"\.usage-cache\.bin\.bkp[^\n]*(?:timed\s+out|timeout|failed|error)"
    r"|(?:timed\s+out|timeout|failed|error)[^\n]*\.usage-cache\.bin\.bkp",
    re.IGNORECASE,
)
_CAPACITY_SCAN_TIMEOUT_RE = re.compile(
    r"capacity\s+scan\s+timed\s+out",
    re.IGNORECASE,
)


def _as_nonneg_int(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


def _extract_bucket_failure_debt(
    payload: Mapping[str, Any] | None,
    bucket: str,
) -> tuple[int, list[str]]:
    """Extract bucket_failure_debt for a target bucket from admin payloads."""
    if not isinstance(payload, Mapping):
        return 0, []

    violations: list[str] = []
    observed = 0

    def _inspect_debt_field(raw: Any, source_label: str) -> None:
        nonlocal observed
        if raw is None:
            return
        if isinstance(raw, bool):
            violations.append(f"{source_label} has invalid boolean bucket_failure_debt")
            return
        if isinstance(raw, int):
            if raw < 0:
                violations.append(f"{source_label} has negative bucket_failure_debt={raw}")
            else:
                observed = max(observed, raw)
            return
        if isinstance(raw, Mapping):
            bucket_val = raw.get(bucket)
            if bucket_val is not None:
                parsed = _as_nonneg_int(bucket_val)
                if parsed is None:
                    violations.append(
                        f"{source_label}[{bucket!r}] has invalid debt value {bucket_val!r}"
                    )
                else:
                    observed = max(observed, parsed)
            nested_buckets = raw.get("buckets")
            if isinstance(nested_buckets, Mapping) and bucket in nested_buckets:
                parsed = _as_nonneg_int(nested_buckets[bucket])
                if parsed is None:
                    violations.append(
                        f"{source_label}.buckets[{bucket!r}] has invalid debt value {nested_buckets[bucket]!r}"
                    )
                else:
                    observed = max(observed, parsed)
            total_val = raw.get("total")
            if total_val is not None:
                parsed_total = _as_nonneg_int(total_val)
                if parsed_total is None:
                    violations.append(f"{source_label}.total has invalid debt value {total_val!r}")
                elif bucket not in raw and not (isinstance(nested_buckets, Mapping) and bucket in nested_buckets):
                    observed = max(observed, parsed_total)
            return
        violations.append(f"{source_label} has unsupported bucket_failure_debt type {type(raw).__name__}")

    for key in ("bucket_failure_debt", "bucketFailureDebt", "bucket_failure_debts"):
        if key in payload:
            _inspect_debt_field(payload.get(key), key)

    for section_key in ("checkpoint", "usage", "scanner"):
        section = payload.get(section_key)
        if isinstance(section, Mapping):
            for key in ("bucket_failure_debt", "bucketFailureDebt"):
                if key in section:
                    _inspect_debt_field(section.get(key), f"{section_key}.{key}")

    buckets_usage = payload.get("buckets_usage")
    if isinstance(buckets_usage, Mapping):
        bucket_entry = buckets_usage.get(bucket)
        if isinstance(bucket_entry, Mapping):
            for key in ("bucket_failure_debt", "bucketFailureDebt", "failure_debt"):
                if key in bucket_entry:
                    _inspect_debt_field(bucket_entry.get(key), f"buckets_usage.{bucket}.{key}")

    return observed, violations


def evaluate_hdd_orphan_convergence(
    datausage_payload: Mapping[str, Any],
    scanner_status_payload: Mapping[str, Any] | None = None,
    *,
    bucket: str,
    expected_objects: int,
    expected_size: int,
    max_bucket_failure_debt: int = 0,
    min_cycle: int = 0,
    cycle_tracker: CycleTracker | None = None,
) -> dict[str, Any]:
    """Evaluate datausageinfo and scanner/status convergence in the presence of orphan residue."""
    violations: list[str] = []

    if not isinstance(datausage_payload, Mapping):
        return {
            "converged": False,
            "violations": ["datausageinfo payload must be a JSON object"],
            "objects_count": None,
            "size": None,
            "bucket_failure_debt": 0,
            "scanner_cycle": None,
            "usage_value_state": "unknown",
        }

    if cycle_tracker is not None:
        try:
            cycle_tracker.observe(dict(datausage_payload), 0)
        except ProbeError as exc:
            violations.append(f"cycle tracker violation: {exc}")

    parsed_usage = parse_datausageinfo(datausage_payload)
    try:
        view = bucket_view(dict(datausage_payload), bucket)
    except ProbeError as exc:
        return {
            "converged": False,
            "violations": violations + [f"bucket_view validation failed: {exc}"],
            "objects_count": None,
            "size": None,
            "bucket_failure_debt": 0,
            "scanner_cycle": _as_nonneg_int(datausage_payload.get("scanner_cycle")),
            "usage_value_state": "invalid",
        }

    if datausage_payload.get("usage_snapshot_converged") is not True:
        violations.append(
            f"usage_snapshot_converged is {datausage_payload.get('usage_snapshot_converged')!r}, expected True"
        )
    if not parsed_usage["complete"]:
        violations.append("usage_snapshot_complete is not True")
    if not view["present"]:
        violations.append(f"bucket {bucket!r} is missing from buckets_usage")
    else:
        if not view["converged"]:
            violations.append(f"bucket {bucket!r} view is not converged (state={view['state']!r})")
        if view["state"] != "certified":
            violations.append(f"bucket {bucket!r} usage_value_state is {view['state']!r}, expected 'certified'")
        if view["count"] != expected_objects:
            violations.append(
                f"bucket {bucket!r} objects_count={view['count']} does not match expected healthy count {expected_objects}"
            )
        if view["size"] != expected_size:
            violations.append(
                f"bucket {bucket!r} size={view['size']} does not match expected healthy size {expected_size}"
            )

    scanner_cycle = _as_nonneg_int(datausage_payload.get("scanner_cycle"))
    if scanner_status_payload is not None:
        try:
            parsed_status = parse_scanner_status(scanner_status_payload)
        except Exception as exc:  # noqa: BLE001 - surface malformed numeric telemetry as violation
            violations.append(f"invalid scanner/status payload: {exc}")
            parsed_status = {}
        status_cycle = _as_nonneg_int(parsed_status.get("scanner_cycle"))
        if scanner_cycle is None:
            scanner_cycle = status_cycle
        if status_cycle is not None and status_cycle <= min_cycle:
            violations.append(
                f"scanner/status cycle {status_cycle} did not advance beyond min_cycle={min_cycle}"
            )
    if scanner_cycle is None:
        violations.append("scanner_cycle missing or invalid")
    elif scanner_cycle <= min_cycle:
        violations.append(f"scanner_cycle {scanner_cycle} did not advance beyond min_cycle={min_cycle}")

    debt_usage, debt_usage_errors = _extract_bucket_failure_debt(datausage_payload, bucket)
    debt_status, debt_status_errors = _extract_bucket_failure_debt(scanner_status_payload, bucket)
    violations.extend(debt_usage_errors)
    violations.extend(debt_status_errors)
    bucket_failure_debt = max(debt_usage, debt_status)
    if bucket_failure_debt > max_bucket_failure_debt:
        violations.append(
            f"stuck bucket_failure_debt={bucket_failure_debt} exceeds allowed maximum {max_bucket_failure_debt}"
        )

    return {
        "converged": not violations,
        "violations": violations,
        "objects_count": view["count"],
        "size": view["size"],
        "bucket_failure_debt": bucket_failure_debt,
        "scanner_cycle": scanner_cycle,
        "usage_value_state": view["state"],
    }


def evaluate_foreground_io_sla(
    samples: Sequence[Mapping[str, Any]],
    *,
    max_p95_ms: float = 500.0,
    max_p99_ms: float = 1500.0,
    max_error_count: int = 0,
    max_5xx_count: int = 0,
    max_timeout_count: int = 0,
    scanner_env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Verify foreground S3 PUT/GET p95/p99 latencies and error rates stay within SLA bounds."""
    violations: list[str] = []

    if scanner_env is not None:
        for key, expected_val in SCANNER_HDD_CONVERGENCE_ENV.items():
            actual_val = scanner_env.get(key)
            if actual_val != expected_val:
                violations.append(f"scanner env {key}={actual_val!r}, expected {expected_val!r}")

    if not samples:
        return {
            "passed": False,
            "violations": violations + ["no foreground S3 I/O samples recorded"],
            "put_percentiles": None,
            "get_percentiles": None,
            "error_count": 0,
            "http_5xx_count": 0,
            "timeout_count": 0,
            "total_samples": 0,
        }

    put_latencies: list[float] = []
    get_latencies: list[float] = []
    error_count = 0
    http_5xx_count = 0
    timeout_count = 0

    for idx, sample in enumerate(samples):
        op = str(sample.get("op", "")).upper()
        if op not in {"PUT", "GET"}:
            violations.append(f"sample #{idx} has unsupported S3 op {sample.get('op')!r}")
            continue
        status = sample.get("status")
        timed_out = bool(sample.get("timed_out", False))
        error = sample.get("error")
        latency_ms = sample.get("latency_ms")

        if timed_out:
            timeout_count += 1
        if isinstance(status, int) and 500 <= status < 600:
            http_5xx_count += 1

        failed = timed_out or bool(error) or (not isinstance(status, int)) or not (200 <= status < 300)
        if failed:
            error_count += 1
            continue

        if isinstance(latency_ms, bool) or not isinstance(latency_ms, (int, float)) or latency_ms < 0:
            violations.append(f"sample #{idx} has invalid latency_ms={latency_ms!r}")
            continue
        if op == "PUT":
            put_latencies.append(float(latency_ms))
        else:
            get_latencies.append(float(latency_ms))

    if not put_latencies:
        violations.append("missing successful foreground PUT latency samples")
    if not get_latencies:
        violations.append("missing successful foreground GET latency samples")

    put_pct = compute_percentiles(put_latencies) if put_latencies else None
    get_pct = compute_percentiles(get_latencies) if get_latencies else None

    for op_name, pct in (("PUT", put_pct), ("GET", get_pct)):
        if pct is None:
            continue
        if pct["p95"] > max_p95_ms:
            violations.append(
                f"foreground {op_name} p95 latency {pct['p95']:.2f}ms exceeds SLA {max_p95_ms:.2f}ms"
            )
        if pct["p99"] > max_p99_ms:
            violations.append(
                f"foreground {op_name} p99 latency {pct['p99']:.2f}ms exceeds SLA {max_p99_ms:.2f}ms"
            )

    if error_count > max_error_count:
        violations.append(f"foreground S3 error_count={error_count} exceeds allowed {max_error_count}")
    if http_5xx_count > max_5xx_count:
        violations.append(f"foreground S3 http_5xx_count={http_5xx_count} exceeds allowed {max_5xx_count}")
    if timeout_count > max_timeout_count:
        violations.append(f"foreground S3 timeout_count={timeout_count} exceeds allowed {max_timeout_count}")

    return {
        "passed": not violations,
        "violations": violations,
        "put_percentiles": put_pct,
        "get_percentiles": get_pct,
        "error_count": error_count,
        "http_5xx_count": http_5xx_count,
        "timeout_count": timeout_count,
        "total_samples": len(samples),
    }


def scan_scanner_logs_for_hdd_stalls(
    log_text: str,
    *,
    max_cache_backup_timeouts: int = 0,
    max_capacity_scan_timeouts: int = 0,
) -> dict[str, Any]:
    """Scan RustFS logs for .usage-cache.bin.bkp backup timeout loops and capacity scan retry storms."""
    cache_backup_save_timeouts = 0
    usage_cache_bkp_errors = 0
    capacity_scan_timeouts = 0
    matched_lines: list[str] = []

    for raw_line in log_text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        matched = False
        if _CACHE_BACKUP_TIMEOUT_RE.search(line):
            cache_backup_save_timeouts += 1
            matched = True
        if _USAGE_CACHE_BKP_ERROR_RE.search(line):
            usage_cache_bkp_errors += 1
            matched = True
        if _CAPACITY_SCAN_TIMEOUT_RE.search(line):
            capacity_scan_timeouts += 1
            matched = True
        if matched and len(matched_lines) < 50:
            matched_lines.append(line)

    effective_backup_timeouts = max(cache_backup_save_timeouts, usage_cache_bkp_errors)
    loop_detected = effective_backup_timeouts > max_cache_backup_timeouts
    retry_storm_detected = capacity_scan_timeouts > max_capacity_scan_timeouts

    violations: list[str] = []
    if loop_detected:
        violations.append(
            f"detected {effective_backup_timeouts} .usage-cache.bin.bkp / scanner cache backup save timeout event(s)"
        )
    if retry_storm_detected:
        violations.append(
            f"detected {capacity_scan_timeouts} capacity scan timed out retry storm event(s)"
        )

    return {
        "passed": not violations,
        "cache_backup_save_timeouts": cache_backup_save_timeouts,
        "usage_cache_bkp_errors": usage_cache_bkp_errors,
        "capacity_scan_timeouts": capacity_scan_timeouts,
        "loop_detected": loop_detected,
        "retry_storm_detected": retry_storm_detected,
        "violations": violations,
        "matched_lines": matched_lines,
    }


def _sigv4_headers(
    host_header: str,
    access_key: str,
    secret_key: str,
    method: str,
    path: str,
    query: Sequence[tuple[str, str]] = (),
    body: bytes = b"",
    content_type: str | None = None,
    region: str = DEFAULT_REGION,
) -> dict[str, str]:
    amz_date = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    date_stamp = amz_date[:8]
    payload_hash = hashlib.sha256(body).hexdigest()
    headers = {
        "host": host_header,
        "x-amz-content-sha256": payload_hash,
        "x-amz-date": amz_date,
    }
    if content_type:
        headers["content-type"] = content_type
    signed_names = sorted(headers)
    signed_headers = ";".join(signed_names)
    canonical_headers = "".join(f"{name}:{headers[name]}\n" for name in signed_names)
    canonical_uri = parse.quote(path or "/", safe="/-_.~")
    canonical_request = "\n".join(
        [
            method,
            canonical_uri,
            canonical_query(query),
            canonical_headers,
            signed_headers,
            payload_hash,
        ]
    )
    scope = f"{date_stamp}/{region}/s3/aws4_request"
    string_to_sign = "\n".join(
        [
            "AWS4-HMAC-SHA256",
            amz_date,
            scope,
            hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
        ]
    )
    signing_key = ("AWS4" + secret_key).encode("utf-8")
    for part in (date_stamp, region, "s3", "aws4_request"):
        signing_key = hmac.new(signing_key, part.encode("utf-8"), hashlib.sha256).digest()
    signature = hmac.new(signing_key, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()
    headers["Authorization"] = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, "
        f"SignedHeaders={signed_headers}, Signature={signature}"
    )
    return headers


def _endpoint_request(
    endpoint: str,
    access_key: str,
    secret_key: str,
    method: str,
    path: str,
    *,
    query: Sequence[tuple[str, str]] = (),
    body: bytes = b"",
    content_type: str | None = None,
    timeout: float = 15.0,
) -> tuple[int, bytes]:
    parsed = parse.urlsplit(endpoint.rstrip("/"))
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise ValueError(f"unsupported endpoint URL: {endpoint!r}")
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    host_header = parsed.netloc
    headers = _sigv4_headers(
        host_header,
        access_key,
        secret_key,
        method,
        path,
        query=query,
        body=body,
        content_type=content_type,
    )
    qs = canonical_query(query)
    target = f"{path}?{qs}" if qs else path
    conn_cls = HTTPSConnection if parsed.scheme == "https" else HTTPConnection
    with closing(conn_cls(parsed.hostname, port, timeout=timeout)) as conn:
        conn.request(method, target, body=body, headers=headers)
        response = conn.getresponse()
        return response.status, response.read()


@contextmanager
def _four_disk_hdd_scanner_rustfs(binary: Path, access_key: str, secret_key: str, root: Path):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]

    disks: list[Path] = []
    for idx in range(4):
        disk = root / f"disk-{idx}"
        disk.mkdir(parents=True, exist_ok=True)
        disks.append(disk)
    log_dir = root / "logs"
    log_dir.mkdir(exist_ok=True)

    env = {
        "PATH": os.environ.get("PATH", os.defpath),
        "NO_PROXY": "*",
        "no_proxy": "*",
        "RUSTFS_UNSAFE_BYPASS_DISK_CHECK": "true",
        "RUSTFS_CONSOLE_ENABLE": "false",
        "RUSTFS_CONSOLE_ADDRESS": "127.0.0.1:0",
        "RUSTFS_OBS_LOG_DIRECTORY": str(log_dir),
        "RUSTFS_OBS_LOGGER_LEVEL": "info",
        "RUSTFS_SCANNER_CYCLE": "1",
        "RUSTFS_SCANNER_START_DELAY_SECS": "0",
        **SCANNER_HDD_CONVERGENCE_ENV,
    }
    cmd = [
        str(binary.resolve()),
        "--address",
        f"127.0.0.1:{port}",
        "--access-key",
        access_key,
        "--secret-key",
        secret_key,
        "--region",
        DEFAULT_REGION,
        *(str(disk) for disk in disks),
    ]
    server_log = root / "server.log"
    with server_log.open("ab") as log_stream:
        process = subprocess.Popen(
            cmd,
            env=env,
            cwd=root,
            start_new_session=True,
            stdin=subprocess.DEVNULL,
            stdout=log_stream,
            stderr=log_stream,
        )
    try:
        deadline = time.monotonic() + 60.0
        while time.monotonic() < deadline:
            if process.poll() is not None:
                raise RuntimeError(f"RustFS exited during startup ({process.returncode})")
            try:
                with closing(HTTPConnection("127.0.0.1", port, timeout=1.0)) as conn:
                    conn.request("GET", "/health/ready")
                    response = conn.getresponse()
                    response.read()
                    if response.status == 200:
                        break
            except OSError:
                pass
            time.sleep(0.2)
        else:
            raise RuntimeError("RustFS readiness deadline expired")
        yield f"http://127.0.0.1:{port}", disks, [server_log, log_dir]
    finally:
        stop_process(process)


def _inject_orphan_part1_residue(disks: Sequence[Path], bucket: str) -> list[Path]:
    """Create <disk>/<bucket>/orphan-obj/<uuid>/part.1 without xl.meta on accessible disk roots."""
    orphan_uuid = str(uuid.uuid4())
    created: list[Path] = []
    for disk in disks:
        if not disk.is_dir():
            continue
        orphan_dir = disk / bucket / "orphan-obj" / orphan_uuid
        orphan_dir.mkdir(parents=True, exist_ok=True)
        part_file = orphan_dir / "part.1"
        part_file.write_bytes(b"orphan-part1-without-xl-meta" * 64)
        xl_meta = orphan_dir / "xl.meta"
        if xl_meta.exists():
            xl_meta.unlink()
        created.append(part_file)
    return created


def _resolve_accessible_data_dirs() -> list[Path]:
    raw = os.environ.get("RUSTFS_DATA_DIR", "").strip()
    if not raw:
        return []
    candidates: list[Path] = []
    for chunk in raw.replace(",", os.pathsep).split(os.pathsep):
        cleaned = chunk.strip()
        if cleaned:
            path = Path(cleaned)
            if path.is_dir():
                candidates.append(path)
    return candidates


def _collect_log_text(log_paths: Sequence[Path]) -> str:
    chunks: list[str] = []
    for path in log_paths:
        if path.is_file():
            chunks.append(path.read_text(encoding="utf-8", errors="replace"))
        elif path.is_dir():
            for child in sorted(path.glob("*.log")):
                if child.is_file():
                    chunks.append(child.read_text(encoding="utf-8", errors="replace"))
    return "\n".join(chunks)


class ScannerHddOrphanConvergenceContractTests(unittest.TestCase):
    """Offline contract tests verifying #10746 convergence, SLA gates, and log detectors."""

    def test_convergence_passes_with_wide_multi_prefix_bucket_and_orphan_part1_residue(self) -> None:
        bucket = "hdd-wide-prefixes"
        expected_objects = 160
        expected_size = 160 * 1024
        tracker = CycleTracker()

        datausage_payload = {
            "scanner_cycle": 7,
            "scanner_epoch": 2,
            "usage_snapshot_complete": True,
            "usage_snapshot_converged": True,
            "usage_snapshot_partial": False,
            "usage_snapshot_observational": False,
            "usage_snapshot_admin_projection": False,
            "usage_snapshot_pending_buckets": [],
            "buckets_usage": {
                bucket: {
                    "objects_count": expected_objects,
                    "size": expected_size,
                    "versions_count": expected_objects,
                    "delete_markers_count": 0,
                    "usage_value_state": "certified",
                    "usage_certification": {
                        "epoch": 2,
                        "cycle": 7,
                        "certified_at": {"secs_since_epoch": 1800000100, "nanos_since_epoch": 0},
                    },
                }
            },
        }
        scanner_status_payload = {
            "scanner_cycle": 7,
            "leader_epoch": 2,
            "last_cycle_duration_seconds": 18.4,
            "objects_scanned": expected_objects,
            "bucket_failure_debt": {bucket: 0},
            "work_sources": {
                "usage": {"checked": 160, "queued": 160, "executed": 160, "failed": 0, "skipped": 0, "missed": 0},
                "heal": {"checked": 1, "queued": 0, "executed": 0, "failed": 0, "skipped": 0, "missed": 0},
            },
        }

        result = evaluate_hdd_orphan_convergence(
            datausage_payload,
            scanner_status_payload,
            bucket=bucket,
            expected_objects=expected_objects,
            expected_size=expected_size,
            min_cycle=6,
            cycle_tracker=tracker,
        )
        self.assertTrue(result["converged"], result["violations"])
        self.assertEqual(result["objects_count"], expected_objects)
        self.assertEqual(result["size"], expected_size)
        self.assertEqual(result["bucket_failure_debt"], 0)
        self.assertEqual(result["usage_value_state"], "certified")
        self.assertEqual(result["scanner_cycle"], 7)

    def test_convergence_rejects_unconverged_observed_inflated_or_debt_states(self) -> None:
        bucket = "hdd-wide-prefixes"

        def base_usage() -> dict[str, Any]:
            return {
                "scanner_cycle": 5,
                "scanner_epoch": 1,
                "usage_snapshot_complete": True,
                "usage_snapshot_converged": True,
                "usage_snapshot_pending_buckets": [],
                "buckets_usage": {
                    bucket: {
                        "objects_count": 160,
                        "size": 160 * 512,
                        "versions_count": 160,
                        "delete_markers_count": 0,
                        "usage_value_state": "certified",
                        "usage_certification": {
                            "epoch": 1,
                            "cycle": 5,
                            "certified_at": {"secs_since_epoch": 1800000200, "nanos_since_epoch": 0},
                        },
                    }
                },
            }

        cases: list[tuple[str, dict[str, Any], dict[str, Any], str]] = [
            (
                "not_converged",
                {**base_usage(), "usage_snapshot_converged": False},
                {"scanner_cycle": 5, "leader_epoch": 1, "bucket_failure_debt": 0},
                "usage_snapshot_converged",
            ),
            (
                "observed_state",
                {
                    **base_usage(),
                    "buckets_usage": {
                        bucket: {
                            "objects_count": 160,
                            "size": 160 * 512,
                            "usage_value_state": "observed",
                        }
                    },
                },
                {"scanner_cycle": 5, "leader_epoch": 1, "bucket_failure_debt": 0},
                "observed",
            ),
            (
                "orphan_inflated_size",
                {
                    **base_usage(),
                    "buckets_usage": {
                        bucket: {
                            **base_usage()["buckets_usage"][bucket],
                            "size": 160 * 512 + 4096,
                        }
                    },
                },
                {"scanner_cycle": 5, "leader_epoch": 1, "bucket_failure_debt": 0},
                "does not match expected healthy size",
            ),
            (
                "stuck_bucket_failure_debt_map",
                base_usage(),
                {"scanner_cycle": 5, "leader_epoch": 1, "bucket_failure_debt": {bucket: 2}},
                "bucket_failure_debt=2",
            ),
            (
                "stuck_bucket_failure_debt_scalar",
                {**base_usage(), "bucket_failure_debt": 1},
                {"scanner_cycle": 5, "leader_epoch": 1},
                "bucket_failure_debt=1",
            ),
        ]

        for name, usage_payload, status_payload, expected_msg in cases:
            with self.subTest(case=name):
                res = evaluate_hdd_orphan_convergence(
                    usage_payload,
                    status_payload,
                    bucket=bucket,
                    expected_objects=160,
                    expected_size=160 * 512,
                )
                self.assertFalse(res["converged"])
                self.assertTrue(
                    any(expected_msg in v for v in res["violations"]),
                    f"expected {expected_msg!r} in {res['violations']}",
                )

        tracker = CycleTracker()
        tracker.observe(base_usage(), 0)
        regressed = base_usage()
        regressed["scanner_cycle"] = 4
        regressed_res = evaluate_hdd_orphan_convergence(
            regressed,
            {"scanner_cycle": 4, "leader_epoch": 1, "bucket_failure_debt": 0},
            bucket=bucket,
            expected_objects=160,
            expected_size=160 * 512,
            cycle_tracker=tracker,
        )
        self.assertFalse(regressed_res["converged"])
        self.assertTrue(any("regressed" in v for v in regressed_res["violations"]))

    def test_foreground_io_sla_gate_enforces_scanner_env_and_latency_bounds(self) -> None:
        self.assertEqual(SCANNER_HDD_CONVERGENCE_ENV["RUSTFS_SCANNER_SPEED"], "fastest")
        self.assertEqual(SCANNER_HDD_CONVERGENCE_ENV["RUSTFS_SCANNER_CYCLE_MAX_DURATION_SECS"], "0")
        self.assertEqual(SCANNER_HDD_CONVERGENCE_ENV["RUSTFS_SCANNER_CACHE_SAVE_TIMEOUT_SECS"], "600")

        healthy_samples = [
            {"op": "PUT", "latency_ms": 12.0 + (idx % 25), "status": 200, "timed_out": False}
            for idx in range(50)
        ] + [
            {"op": "GET", "latency_ms": 8.0 + (idx % 20), "status": 200, "timed_out": False}
            for idx in range(50)
        ]
        ok = evaluate_foreground_io_sla(
            healthy_samples,
            max_p95_ms=100.0,
            max_p99_ms=200.0,
            scanner_env=SCANNER_HDD_CONVERGENCE_ENV,
        )
        self.assertTrue(ok["passed"], ok["violations"])
        self.assertEqual(ok["error_count"], 0)
        self.assertEqual(ok["http_5xx_count"], 0)
        self.assertEqual(ok["timeout_count"], 0)
        self.assertLessEqual(ok["put_percentiles"]["p95"], 100.0)
        self.assertLessEqual(ok["get_percentiles"]["p99"], 200.0)

        bad_p95 = list(healthy_samples) + [
            {"op": "PUT", "latency_ms": 420.0, "status": 200, "timed_out": False}
            for _ in range(10)
        ]
        res_p95 = evaluate_foreground_io_sla(bad_p95, max_p95_ms=100.0, max_p99_ms=500.0)
        self.assertFalse(res_p95["passed"])
        self.assertTrue(any("PUT p95" in v for v in res_p95["violations"]))

        bad_503 = list(healthy_samples) + [
            {"op": "GET", "latency_ms": 15.0, "status": 503, "timed_out": False}
        ]
        res_503 = evaluate_foreground_io_sla(bad_503, max_p95_ms=100.0, max_p99_ms=200.0)
        self.assertFalse(res_503["passed"])
        self.assertEqual(res_503["http_5xx_count"], 1)
        self.assertEqual(res_503["error_count"], 1)

        bad_timeout = list(healthy_samples) + [
            {"op": "PUT", "latency_ms": 5000.0, "status": None, "timed_out": True}
        ]
        res_timeout = evaluate_foreground_io_sla(bad_timeout, max_p95_ms=100.0, max_p99_ms=200.0)
        self.assertFalse(res_timeout["passed"])
        self.assertEqual(res_timeout["timeout_count"], 1)

        drifted_env = {**SCANNER_HDD_CONVERGENCE_ENV, "RUSTFS_SCANNER_CACHE_SAVE_TIMEOUT_SECS": "5"}
        res_env = evaluate_foreground_io_sla(healthy_samples, scanner_env=drifted_env)
        self.assertFalse(res_env["passed"])
        self.assertTrue(any("RUSTFS_SCANNER_CACHE_SAVE_TIMEOUT_SECS" in v for v in res_env["violations"]))

        res_empty = evaluate_foreground_io_sla([])
        self.assertFalse(res_empty["passed"])

    def test_log_scanner_detects_usage_cache_backup_loops_and_capacity_scan_storms(self) -> None:
        clean_log = "\n".join(
            [
                "2026-12-21T00:01:00Z INFO scanner cycle=1 started",
                "2026-12-21T00:01:04Z INFO scanner cycle=1 certified bucket=wide-bucket objects=160",
            ]
        )
        clean = scan_scanner_logs_for_hdd_stalls(clean_log)
        self.assertTrue(clean["passed"], clean["violations"])
        self.assertEqual(clean["cache_backup_save_timeouts"], 0)
        self.assertEqual(clean["capacity_scan_timeouts"], 0)
        self.assertFalse(clean["loop_detected"])
        self.assertFalse(clean["retry_storm_detected"])

        backup_loop_log = "\n".join(
            [
                "2026-12-21T00:02:00Z WARN scanner cache backup save timed out path=.rustfs.sys/buckets/b/.usage-cache.bin.bkp",
                "2026-12-21T00:02:05Z WARN scanner cache backup save timed out path=.rustfs.sys/buckets/b/.usage-cache.bin.bkp",
            ]
        )
        backup_res = scan_scanner_logs_for_hdd_stalls(backup_loop_log)
        self.assertFalse(backup_res["passed"])
        self.assertTrue(backup_res["loop_detected"])
        self.assertFalse(backup_res["retry_storm_detected"])
        self.assertEqual(backup_res["cache_backup_save_timeouts"], 2)
        self.assertEqual(backup_res["usage_cache_bkp_errors"], 2)

        storm_log = "\n".join(
            [
                "2026-12-21T00:03:00Z ERROR capacity scan timed out for bucket=wide-bucket",
                "2026-12-21T00:03:02Z ERROR capacity scan timed out for bucket=wide-bucket",
                "2026-12-21T00:03:04Z ERROR capacity scan timed out for bucket=wide-bucket",
            ]
        )
        storm_res = scan_scanner_logs_for_hdd_stalls(storm_log)
        self.assertFalse(storm_res["passed"])
        self.assertFalse(storm_res["loop_detected"])
        self.assertTrue(storm_res["retry_storm_detected"])
        self.assertEqual(storm_res["capacity_scan_timeouts"], 3)

        combined_res = scan_scanner_logs_for_hdd_stalls(backup_loop_log + "\n" + storm_log)
        self.assertFalse(combined_res["passed"])
        self.assertTrue(combined_res["loop_detected"])
        self.assertTrue(combined_res["retry_storm_detected"])
        self.assertEqual(len(combined_res["violations"]), 2)


class ScannerHddOrphanConvergenceLiveTests(unittest.TestCase):
    """Live endpoint/binary test for #10746 wide-prefix + orphan convergence under foreground load."""

    @unittest.skipUnless(
        os.environ.get("RUSTFS_ENDPOINT") or os.environ.get("RUSTFS_TEST_BIN"),
        "set RUSTFS_ENDPOINT or RUSTFS_TEST_BIN to execute live scanner HDD convergence test",
    )
    def test_wide_prefix_orphan_convergence_under_foreground_s3_load(self) -> None:
        external_endpoint = os.environ.get("RUSTFS_ENDPOINT", "").strip()
        admin_endpoint = os.environ.get("RUSTFS_ADMIN_ENDPOINT", "").strip() or external_endpoint
        test_bin = os.environ.get("RUSTFS_TEST_BIN", "").strip()

        if external_endpoint:
            access_key = (
                os.environ.get("RUSTFS_ACCESS_KEY")
                or os.environ.get("AWS_ACCESS_KEY_ID")
                or "rustfsadmin"
            )
            secret_key = (
                os.environ.get("RUSTFS_SECRET_KEY")
                or os.environ.get("AWS_SECRET_ACCESS_KEY")
                or "rustfsadmin"
            )
            data_dirs = _resolve_accessible_data_dirs()
            self._run_live_exercise(
                s3_endpoint=external_endpoint,
                admin_endpoint=admin_endpoint,
                access_key=access_key,
                secret_key=secret_key,
                data_dirs=data_dirs,
                log_paths=[],
                cleanup_bucket=True,
            )
            return

        access_key = f"hdd10746-{secrets.token_hex(4)}"
        secret_key = f"hdd10746-secret-{secrets.token_hex(8)}"
        with tempfile.TemporaryDirectory(prefix="rustfs-10746-") as tmpdir:
            with _four_disk_hdd_scanner_rustfs(Path(test_bin), access_key, secret_key, Path(tmpdir)) as (
                endpoint,
                disks,
                log_paths,
            ):
                self._run_live_exercise(
                    s3_endpoint=endpoint,
                    admin_endpoint=endpoint,
                    access_key=access_key,
                    secret_key=secret_key,
                    data_dirs=disks,
                    log_paths=log_paths,
                    cleanup_bucket=False,
                )

    def _run_live_exercise(
        self,
        *,
        s3_endpoint: str,
        admin_endpoint: str,
        access_key: str,
        secret_key: str,
        data_dirs: Sequence[Path],
        log_paths: Sequence[Path],
        cleanup_bucket: bool,
    ) -> None:
        bucket = f"hdd-orphan-10746-{secrets.token_hex(4)}"
        created_keys: list[str] = []
        expected_objects = 0
        expected_size = 0
        state_lock = threading.Lock()
        io_samples: list[dict[str, Any]] = []

        status, body = _endpoint_request(s3_endpoint, access_key, secret_key, "PUT", f"/{bucket}")
        self.assertEqual(status, 200, f"CreateBucket failed: HTTP {status} {body.decode('utf-8', 'replace')}")

        try:
            # Seed 160 distinct prefixes to reproduce wide-prefix HDD scanner pressure.
            seed_items: list[tuple[str, bytes]] = []
            for idx in range(WIDE_PREFIX_COUNT):
                key = f"prefix-{idx:03d}/obj-{idx:03d}.bin"
                payload = (f"seed-{idx:03d}-".encode("ascii") * 64)[:512]
                seed_items.append((key, payload))

            def _put_seed(item: tuple[str, bytes]) -> tuple[str, int]:
                key, payload = item
                req_status, req_body = _endpoint_request(
                    s3_endpoint,
                    access_key,
                    secret_key,
                    "PUT",
                    f"/{bucket}/{key}",
                    body=payload,
                    content_type="application/octet-stream",
                )
                if req_status != 200:
                    raise AssertionError(
                        f"seed PutObject {key} failed: HTTP {req_status} {req_body.decode('utf-8', 'replace')}"
                    )
                return key, len(payload)

            with ThreadPoolExecutor(max_workers=8) as pool:
                for key, size in pool.map(_put_seed, seed_items):
                    created_keys.append(key)
                    expected_objects += 1
                    expected_size += size

            # Inject unhealable orphan UUID part.1 residue without xl.meta when disk roots are local.
            if data_dirs:
                injected = _inject_orphan_part1_residue(data_dirs, bucket)
                self.assertGreater(len(injected), 0, "expected at least one accessible disk root for orphan injection")

            # Capture baseline scanner cycle before foreground traffic + convergence wait.
            baseline_cycle = 0
            try:
                usage_status, usage_body = _endpoint_request(
                    admin_endpoint,
                    access_key,
                    secret_key,
                    "GET",
                    "/rustfs/admin/v3/datausageinfo",
                )
                if usage_status == 200:
                    baseline_payload = json.loads(usage_body.decode("utf-8"))
                    baseline_cycle = _as_nonneg_int(baseline_payload.get("scanner_cycle")) or 0
            except (OSError, HTTPException, ValueError):
                baseline_cycle = 0

            # Drive concurrent foreground PUT/GET traffic while polling convergence.
            def _foreground_worker(worker_id: int) -> None:
                for op_idx in range(6):
                    put_key = f"fg-{worker_id:02d}/live-{op_idx:02d}.bin"
                    put_payload = f"fg-{worker_id}-{op_idx}".encode("ascii") * 32
                    t0 = time.monotonic()
                    try:
                        p_status, _ = _endpoint_request(
                            s3_endpoint,
                            access_key,
                            secret_key,
                            "PUT",
                            f"/{bucket}/{put_key}",
                            body=put_payload,
                            content_type="application/octet-stream",
                            timeout=10.0,
                        )
                        latency = (time.monotonic() - t0) * 1000.0
                        with state_lock:
                            io_samples.append(
                                {"op": "PUT", "latency_ms": latency, "status": p_status, "timed_out": False}
                            )
                            if 200 <= p_status < 300:
                                created_keys.append(put_key)
                                nonlocal expected_objects, expected_size
                                expected_objects += 1
                                expected_size += len(put_payload)
                    except TimeoutError:
                        with state_lock:
                            io_samples.append(
                                {"op": "PUT", "latency_ms": (time.monotonic() - t0) * 1000.0, "status": None, "timed_out": True}
                            )
                    except (OSError, HTTPException) as exc:
                        with state_lock:
                            io_samples.append(
                                {
                                    "op": "PUT",
                                    "latency_ms": (time.monotonic() - t0) * 1000.0,
                                    "status": None,
                                    "timed_out": False,
                                    "error": str(exc),
                                }
                            )

                    get_key = seed_items[(worker_id * 6 + op_idx) % len(seed_items)][0]
                    t1 = time.monotonic()
                    try:
                        g_status, _ = _endpoint_request(
                            s3_endpoint,
                            access_key,
                            secret_key,
                            "GET",
                            f"/{bucket}/{get_key}",
                            timeout=10.0,
                        )
                        latency = (time.monotonic() - t1) * 1000.0
                        with state_lock:
                            io_samples.append(
                                {"op": "GET", "latency_ms": latency, "status": g_status, "timed_out": False}
                            )
                    except TimeoutError:
                        with state_lock:
                            io_samples.append(
                                {"op": "GET", "latency_ms": (time.monotonic() - t1) * 1000.0, "status": None, "timed_out": True}
                            )
                    except (OSError, HTTPException) as exc:
                        with state_lock:
                            io_samples.append(
                                {
                                    "op": "GET",
                                    "latency_ms": (time.monotonic() - t1) * 1000.0,
                                    "status": None,
                                    "timed_out": False,
                                    "error": str(exc),
                                }
                            )

            timeout_secs = float(os.environ.get("RUSTFS_SCANNER_CONVERGENCE_TIMEOUT_SECS", "90"))
            deadline = time.monotonic() + timeout_secs
            last_eval: dict[str, Any] | None = None
            tracker = CycleTracker()

            with ThreadPoolExecutor(max_workers=4) as fg_pool:
                futures = [fg_pool.submit(_foreground_worker, wid) for wid in range(4)]
                while any(not fut.done() for fut in futures):
                    try:
                        usage_status, usage_body = _endpoint_request(
                            admin_endpoint,
                            access_key,
                            secret_key,
                            "GET",
                            "/rustfs/admin/v3/datausageinfo",
                            timeout=10.0,
                        )
                        if usage_status == 200:
                            tracker.observe(json.loads(usage_body.decode("utf-8")), 0)
                    except (OSError, HTTPException, ValueError):
                        pass
                    time.sleep(0.25)
                for fut in futures:
                    fut.result()

            while time.monotonic() < deadline:
                usage_status, usage_body = _endpoint_request(
                    admin_endpoint,
                    access_key,
                    secret_key,
                    "GET",
                    "/rustfs/admin/v3/datausageinfo",
                    timeout=10.0,
                )
                scanner_payload: Mapping[str, Any] | None = None
                try:
                    sc_status, sc_body = _endpoint_request(
                        admin_endpoint,
                        access_key,
                        secret_key,
                        "GET",
                        "/rustfs/admin/v3/scanner/status",
                        timeout=10.0,
                    )
                    if sc_status == 200:
                        scanner_payload = json.loads(sc_body.decode("utf-8"))
                except (OSError, HTTPException, ValueError):
                    scanner_payload = None

                if usage_status == 200:
                    usage_payload = json.loads(usage_body.decode("utf-8"))
                    last_eval = evaluate_hdd_orphan_convergence(
                        usage_payload,
                        scanner_payload,
                        bucket=bucket,
                        expected_objects=expected_objects,
                        expected_size=expected_size,
                        min_cycle=baseline_cycle,
                        cycle_tracker=tracker,
                    )
                    if any("cycle tracker violation" in v for v in last_eval["violations"]):
                        self.fail(f"scanner cycle/epoch invariant violated: {last_eval['violations']}")
                    if last_eval["converged"]:
                        break
                time.sleep(0.5)
            else:
                self.fail(
                    f"scanner did not converge within {timeout_secs}s for ({expected_objects} objects, {expected_size} B): {last_eval}"
                )

            max_p95_ms = float(os.environ.get("RUSTFS_FG_SLA_P95_MS", "1000"))
            max_p99_ms = float(os.environ.get("RUSTFS_FG_SLA_P99_MS", "2500"))
            sla = evaluate_foreground_io_sla(
                io_samples,
                max_p95_ms=max_p95_ms,
                max_p99_ms=max_p99_ms,
            )
            self.assertTrue(sla["passed"], f"foreground S3 SLA breached: {sla['violations']}")

            if log_paths:
                log_scan = scan_scanner_logs_for_hdd_stalls(_collect_log_text(log_paths))
                self.assertTrue(log_scan["passed"], f"scanner stall patterns detected in logs: {log_scan['violations']}")
        finally:
            if cleanup_bucket:
                for key in created_keys:
                    try:
                        _endpoint_request(s3_endpoint, access_key, secret_key, "DELETE", f"/{bucket}/{key}", timeout=5.0)
                    except (OSError, HTTPException):
                        pass
                try:
                    _endpoint_request(s3_endpoint, access_key, secret_key, "DELETE", f"/{bucket}", timeout=5.0)
                except (OSError, HTTPException):
                    pass


if __name__ == "__main__":
    unittest.main()
