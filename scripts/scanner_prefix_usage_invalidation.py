#!/usr/bin/env python3
"""Verify prefix usage cache invalidation reflects mutations within the 30s TTL (backlog#3289, rustfs#9566)."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from http.client import HTTPConnection, HTTPException
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
from threading import Barrier
import time

if __package__:
    from .heal_timeout_followup import HOST, REGION, canonical_query, sigv4_headers, signed_request
    from .sts_root_regression import stop_process
else:
    from heal_timeout_followup import HOST, REGION, canonical_query, sigv4_headers, signed_request
    from sts_root_regression import stop_process


CASE_ID = "scanner.prefix-usage-invalidation"
BUCKET = "prefix-usage-invalidation"
PREFIX = "alpha/"
OBJ_A1 = "alpha/one.bin"
OBJ_A2 = "alpha/two.bin"
OBJ_B1 = "beta/one.bin"
PAYLOAD_A1 = b"a" * 1024
PAYLOAD_A2 = b"b" * 2048
PAYLOAD_B1 = b"c" * 512
CACHE_TTL_SECS = 30.0


def verify_prefix_usage_response(
    status: int,
    body: bytes,
    *,
    expected_bucket: str,
    expected_prefix: str,
) -> dict:
    text = body.decode("utf-8", "replace")
    if status != 200:
        raise ValueError(f"prefix usage GET returned HTTP {status}: {text}")
    parsed = json.loads(text)
    if parsed.get("bucket") != expected_bucket or parsed.get("prefix") != expected_prefix.strip("/"):
        raise ValueError(f"prefix usage response targeted wrong scope: {parsed}")
    usage = parsed.get("usage")
    if not isinstance(usage, dict):
        raise ValueError(f"prefix usage response omitted usage object: {parsed}")
    for field in ("size", "objects", "versions", "deleteMarkers"):
        value = usage.get(field)
        if type(value) is not int or value < 0:
            raise ValueError(f"prefix usage field {field!r} must be a non-negative int: {parsed}")
    sets_reporting = parsed.get("setsReporting")
    sets_total = parsed.get("setsTotal")
    if type(sets_reporting) is not int or type(sets_total) is not int or sets_total < 1:
        raise ValueError(f"prefix usage response has invalid set counts: {parsed}")
    return parsed


def assert_converged_and_monotonic(
    samples: list[dict],
    *,
    expected_size: int,
    expected_objects: int,
    stale_size: int,
    phase: str,
) -> None:
    if not samples:
        raise ValueError(f"{phase}: no post-convergence prefix usage samples collected")
    for idx, sample in enumerate(samples):
        usage = sample["usage"]
        if usage["size"] == stale_size and stale_size != expected_size:
            raise ValueError(
                f"{phase}: sample #{idx} regressed to stale cached size {stale_size} after converging to {expected_size}: {sample}"
            )
        if usage["size"] != expected_size or usage["objects"] != expected_objects:
            raise ValueError(
                f"{phase}: sample #{idx} diverged from expected ({expected_objects} objects, {expected_size} B): {sample}"
            )


@contextmanager
def four_disk_scanner_rustfs(binary: Path, access_key: str, secret_key: str, root: Path):
    with socket.socket() as listener, socket.socket() as management:
        listener.bind((HOST, 0))
        port = listener.getsockname()[1]
        management.bind((HOST, 0))
        admin_port = management.getsockname()[1]
    volumes = []
    for idx in range(4):
        disk = root / f"disk-{idx}"
        disk.mkdir(parents=True, exist_ok=True)
        volumes.append(str(disk))
    (root / "logs").mkdir(exist_ok=True)
    env = {
        "PATH": os.environ.get("PATH", os.defpath),
        "NO_PROXY": "*",
        "no_proxy": "*",
        "RUSTFS_UNSAFE_BYPASS_DISK_CHECK": "true",
        "RUSTFS_CONSOLE_ENABLE": "false",
        "RUSTFS_CONSOLE_ADDRESS": f"{HOST}:{admin_port}",
        "RUSTFS_ADMIN_LEGACY_ON_S3": "false",
        "RUSTFS_OBS_LOG_DIRECTORY": str(root / "logs"),
        "RUSTFS_OBS_LOGGER_LEVEL": "warn",
        "RUSTFS_SCANNER_ENABLED": "true",
        "RUSTFS_SCANNER_CYCLE": "1",
        "RUSTFS_SCANNER_START_DELAY_SECS": "0",
    }
    cmd = [
        str(binary.resolve()),
        "--address",
        f"{HOST}:{port}",
        "--access-key",
        access_key,
        "--secret-key",
        secret_key,
        "--region",
        REGION,
        *volumes,
    ]
    with (root / "server.log").open("ab") as log:
        process = subprocess.Popen(
            cmd, env=env, cwd=root, start_new_session=True, stdin=subprocess.DEVNULL, stdout=log, stderr=log
        )
    try:
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if process.poll() is not None:
                raise RuntimeError(f"RustFS exited during startup ({process.returncode})")
            try:
                with closing(HTTPConnection(HOST, port, timeout=1)) as conn:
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
        yield port, admin_port
    finally:
        stop_process(process)


def fetch_prefix_usage(
    port: int,
    access_key: str,
    secret_key: str,
    bucket: str = BUCKET,
    prefix: str = PREFIX,
    *,
    conn: HTTPConnection | None = None,
) -> dict:
    path = f"/rustfs/admin/v5/buckets/{bucket}/usage"
    query = [("prefix", prefix), ("view", "DETAIL")]
    if conn is None:
        status, body = signed_request(port, access_key, secret_key, "GET", path, query)
    else:
        headers = sigv4_headers(f"{HOST}:{port}", access_key, secret_key, "GET", path, query)
        target = f"{path}?{canonical_query(query)}"
        conn.request("GET", target, headers=headers)
        response = conn.getresponse()
        status, body = response.status, response.read()
    if status == 200:
        result = json.loads(body)
        if result.get("name") != f"buckets/{bucket}/usage" or not isinstance(result.get("detail"), dict):
            raise ValueError("missing scoped V5 prefix detail")
        body = json.dumps(result["detail"]).encode()
    return verify_prefix_usage_response(status, body, expected_bucket=bucket, expected_prefix=prefix)


def wait_for_bucket_usage(
    port: int,
    access_key: str,
    secret_key: str,
    *,
    expected_size: int,
    expected_objects: int,
    min_cycle: int,
    timeout_secs: float,
    phase: str,
) -> tuple[int, float]:
    """Wait for a certified scanner cycle on /datausageinfo without touching PREFIX_USAGE_CACHE."""
    started = time.monotonic()
    deadline = started + timeout_secs
    last = None
    conn = HTTPConnection(HOST, port, timeout=15)
    try:
        while time.monotonic() < deadline:
            try:
                path = "/rustfs/admin/v5/dataUsage"
                query = [("view", "DETAIL")]
                headers = sigv4_headers(f"{HOST}:{port}", access_key, secret_key, "GET", path, query)
                conn.request("GET", f"{path}?{canonical_query(query)}", headers=headers)
                response = conn.getresponse()
                body = response.read()
            except (OSError, HTTPException):
                conn.close()
                conn = HTTPConnection(HOST, port, timeout=15)
                time.sleep(0.25)
                continue
            if response.status == 200:
                last = json.loads(body.decode("utf-8"))
                entry = (last.get("buckets_usage") or {}).get(BUCKET)
                cert = entry.get("usage_certification") if isinstance(entry, dict) else None
                cert_cycle = cert.get("cycle") if isinstance(cert, dict) else None
                if (
                    isinstance(entry, dict)
                    and entry.get("usage_value_state") == "certified"
                    and isinstance(cert_cycle, int)
                    and cert_cycle > min_cycle
                    and entry.get("size") == expected_size
                    and entry.get("objects_count") == expected_objects
                ):
                    return cert_cycle, time.monotonic() - started
            time.sleep(0.25)
    finally:
        conn.close()
    raise TimeoutError(
        f"{phase}: certified bucket usage did not reach ({expected_objects} objects, {expected_size} B, cycle>{min_cycle}) within {timeout_secs}s: {last}"
    )


def concurrent_prefix_samples(
    port: int,
    access_key: str,
    secret_key: str,
    *,
    workers: int = 4,
    reads_per_worker: int = 4,
) -> list[dict]:
    # Start the cold readers together. A sibling query shares the bucket
    # but must never inherit the result of a concurrent alpha/ request.
    start = Barrier(workers + 1, timeout=15)

    def worker(prefix: str) -> list[dict]:
        with closing(HTTPConnection(HOST, port, timeout=15)) as conn:
            start.wait()
            return [fetch_prefix_usage(port, access_key, secret_key, prefix=prefix, conn=conn) for _ in range(reads_per_worker)]

    with ThreadPoolExecutor(max_workers=workers + 1) as pool:
        readers = [pool.submit(worker, PREFIX) for _ in range(workers)]
        sibling = pool.submit(worker, "beta/")
        results = [sample for reader in readers for sample in reader.result()]
        assert_converged_and_monotonic(
            sibling.result(),
            expected_size=len(PAYLOAD_B1),
            expected_objects=1,
            stale_size=0,
            phase="concurrent sibling beta/",
        )
    return results


def exercise(binary: Path) -> dict:
    access_key = f"prefix-usage-{secrets.token_hex(6)}"
    secret_key = f"prefix-secret-{secrets.token_hex(12)}"

    with tempfile.TemporaryDirectory(prefix="rustfs-prefix-usage-9566-") as directory:
        root = Path(directory)
        with four_disk_scanner_rustfs(binary, access_key, secret_key, root) as (port, admin_port):
            status, body = signed_request(port, access_key, secret_key, "PUT", f"/{BUCKET}")
            if status != 200:
                raise ValueError(f"CreateBucket failed with HTTP {status}: {body.decode('utf-8', 'replace')}")
            for key, data in ((OBJ_A1, PAYLOAD_A1), (OBJ_B1, PAYLOAD_B1)):
                status, body = signed_request(
                    port,
                    access_key,
                    secret_key,
                    "PUT",
                    f"/{BUCKET}/{key}",
                    body=data,
                    content_type="application/octet-stream",
                )
                if status != 200:
                    raise ValueError(f"PutObject {key} failed with HTTP {status}: {body.decode('utf-8', 'replace')}")

            # Step 1: Wait for initial certified scan and warm the 30-second prefix usage cache.
            cycle1, _ = wait_for_bucket_usage(
                admin_port,
                access_key,
                secret_key,
                expected_size=len(PAYLOAD_A1) + len(PAYLOAD_B1),
                expected_objects=2,
                min_cycle=0,
                timeout_secs=45.0,
                phase="initial-scan",
            )
            warm_time = time.monotonic()
            initial = concurrent_prefix_samples(admin_port, access_key, secret_key)
            assert_converged_and_monotonic(
                initial,
                expected_size=len(PAYLOAD_A1),
                expected_objects=1,
                stale_size=0,
                phase="initial-prefix-warm",
            )

            # Step 2: Mutate alpha/ (triggers dirty-usage invalidation), wait for certified scan,
            # then query concurrently well inside the 30s TTL of Step 1's cached entry.
            status, body = signed_request(
                port,
                access_key,
                secret_key,
                "PUT",
                f"/{BUCKET}/{OBJ_A2}",
                body=PAYLOAD_A2,
                content_type="application/octet-stream",
            )
            if status != 200:
                raise ValueError(f"PutObject {OBJ_A2} failed with HTTP {status}: {body.decode('utf-8', 'replace')}")

            cycle2, _ = wait_for_bucket_usage(
                admin_port,
                access_key,
                secret_key,
                expected_size=len(PAYLOAD_A1) + len(PAYLOAD_A2) + len(PAYLOAD_B1),
                expected_objects=3,
                min_cycle=cycle1,
                timeout_secs=25.0,
                phase="post-put-scan",
            )
            second_warm_time = time.monotonic()
            post_put_samples = concurrent_prefix_samples(admin_port, access_key, secret_key)
            grow_elapsed = time.monotonic() - warm_time
            if grow_elapsed >= CACHE_TTL_SECS:
                raise TimeoutError(
                    f"post-put reads exceeded 30s cache TTL ({grow_elapsed:.2f}s), cannot prove invalidation beat TTL"
                )
            assert_converged_and_monotonic(
                post_put_samples,
                expected_size=len(PAYLOAD_A1) + len(PAYLOAD_A2),
                expected_objects=2,
                stale_size=len(PAYLOAD_A1),
                phase="post-put-invalidation",
            )

            # Step 3: Delete alpha/one.bin and verify invalidation refreshes within 30s of Step 2's cache fill.
            status, body = signed_request(port, access_key, secret_key, "DELETE", f"/{BUCKET}/{OBJ_A1}")
            if status not in (200, 204):
                raise ValueError(f"DeleteObject {OBJ_A1} failed with HTTP {status}: {body.decode('utf-8', 'replace')}")

            wait_for_bucket_usage(
                admin_port,
                access_key,
                secret_key,
                expected_size=len(PAYLOAD_A2) + len(PAYLOAD_B1),
                expected_objects=2,
                min_cycle=cycle2,
                timeout_secs=25.0,
                phase="post-delete-scan",
            )
            post_delete_samples = concurrent_prefix_samples(admin_port, access_key, secret_key)
            shrink_elapsed = time.monotonic() - second_warm_time
            if shrink_elapsed >= CACHE_TTL_SECS:
                raise TimeoutError(
                    f"post-delete reads exceeded 30s cache TTL ({shrink_elapsed:.2f}s), cannot prove invalidation beat TTL"
                )
            assert_converged_and_monotonic(
                post_delete_samples,
                expected_size=len(PAYLOAD_A2),
                expected_objects=1,
                stale_size=len(PAYLOAD_A1) + len(PAYLOAD_A2),
                phase="post-delete-invalidation",
            )

            # Sibling prefix beta/ stays exact.
            beta = fetch_prefix_usage(admin_port, access_key, secret_key, prefix="beta/")
            if beta["usage"]["size"] != len(PAYLOAD_B1) or beta["usage"]["objects"] != 1:
                raise ValueError(f"sibling prefix beta/ drifted: {beta}")

    return {
        "case_id": CASE_ID,
        "initial_size": initial[0]["usage"]["size"],
        "grown_size": post_put_samples[-1]["usage"]["size"],
        "grow_elapsed_secs": round(grow_elapsed, 3),
        "shrunk_size": post_delete_samples[-1]["usage"]["size"],
        "shrink_elapsed_secs": round(shrink_elapsed, 3),
        "within_cache_ttl": grow_elapsed < CACHE_TTL_SECS and shrink_elapsed < CACHE_TTL_SECS,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rustfs-bin", required=True, type=Path)
    args = parser.parse_args()
    result = exercise(args.rustfs_bin)
    print(json.dumps(result))


if __name__ == "__main__":
    main()
