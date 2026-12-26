#!/usr/bin/env python3
"""Verify Console Bucket Settings batch permission queries accept both CORS spellings (#10673)."""

import argparse
from contextlib import closing, contextmanager
from datetime import UTC, datetime
import hashlib
import hmac
from http.client import HTTPConnection, HTTPException
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import time

if __package__:
    from .sts_root_regression import stop_process
else:
    from sts_root_regression import stop_process


HOST = "127.0.0.1"
REGION = "us-east-1"
BUCKET = "bucket-settings-10673"
PERMISSIONS_PATH = "/rustfs/admin/v4/account/permissions"
S3_READY_PATH = "/health/ready"
CONSOLE_READY_PATH = "/rustfs/console/health/ready"
UNKNOWN_ACTION = "s3:NotARealBucketAction"


def build_bucket_settings_checks(bucket: str = BUCKET, cors_action: str = "s3:PutBucketCORS"):
    return [
        {"id": "0", "action": "s3:PutBucketPolicy", "bucket": bucket, "authType": "REST-HEADER"},
        {"id": "1", "action": "s3:DeleteBucketPolicy", "bucket": bucket, "authType": "REST-HEADER"},
        {"id": "2", "action": "s3:PutBucketEncryption", "bucket": bucket, "authType": "REST-HEADER"},
        {"id": "3", "action": cors_action, "bucket": bucket, "authType": "REST-HEADER"},
        {"id": "4", "action": "s3:PutBucketTagging", "bucket": bucket, "authType": "REST-HEADER"},
        {"id": "5", "action": "s3:PutBucketVersioning", "bucket": bucket, "authType": "REST-HEADER"},
        {"id": "6", "action": "admin:SetBucketQuota"},
        {"id": "7", "action": "s3:PutBucketObjectLockConfiguration", "bucket": bucket, "authType": "REST-HEADER"},
    ]


def sigv4_headers(host_port: str, access_key: str, secret_key: str, method: str, path: str, body: bytes = b""):
    amz_date = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    date_stamp = amz_date[:8]
    payload_hash = hashlib.sha256(body).hexdigest()
    headers = {
        "host": host_port,
        "x-amz-content-sha256": payload_hash,
        "x-amz-date": amz_date,
    }
    if body:
        headers["content-type"] = "application/json"
    signed_names = sorted(headers)
    signed_headers = ";".join(signed_names)
    canonical_headers = "".join(f"{name}:{headers[name]}\n" for name in signed_names)
    canonical_request = "\n".join([method, path, "", canonical_headers, signed_headers, payload_hash])
    scope = f"{date_stamp}/{REGION}/s3/aws4_request"
    string_to_sign = "\n".join([
        "AWS4-HMAC-SHA256",
        amz_date,
        scope,
        hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
    ])
    signing_key = ("AWS4" + secret_key).encode("utf-8")
    for part in (date_stamp, REGION, "s3", "aws4_request"):
        signing_key = hmac.new(signing_key, part.encode("utf-8"), hashlib.sha256).digest()
    signature = hmac.new(signing_key, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()
    headers["Authorization"] = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, SignedHeaders={signed_headers}, Signature={signature}"
    )
    return headers


def signed_request(port: int, access_key: str, secret_key: str, method: str, path: str, body: bytes = b""):
    headers = sigv4_headers(f"{HOST}:{port}", access_key, secret_key, method, path, body)
    with closing(HTTPConnection(HOST, port, timeout=15)) as conn:
        conn.request(method, path, body=body, headers=headers)
        response = conn.getresponse()
        return response.status, response.read()


def verify_permissions_response(status: int, body: bytes, expected_checks: list[dict]):
    if status != 200:
        raise ValueError(f"POST {PERMISSIONS_PATH} returned HTTP {status}: {body.decode('utf-8', 'replace')}")
    try:
        parsed = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(
            f"POST {PERMISSIONS_PATH} returned invalid JSON ({exc}): {body.decode('utf-8', 'replace')}"
        ) from exc
    results = parsed.get("results") if isinstance(parsed, dict) else None
    if not isinstance(results, list) or len(results) != len(expected_checks):
        raise ValueError(f"unexpected permission decision payload: {parsed}")
    by_id = {
        item.get("id"): item.get("decision")
        for item in results
        if isinstance(item, dict) and isinstance(item.get("id"), str)
    }
    if len(by_id) != len(expected_checks):
        raise ValueError(f"duplicate or missing permission decision ids: {parsed}")
    for item in expected_checks:
        if by_id.get(item["id"]) != "allowed":
            raise ValueError(f"expected check {item['id']} ({item['action']}) to be allowed, got {by_id}")
    return parsed


def verify_invalid_action_response(status: int, body: bytes):
    text = body.decode("utf-8", "replace")
    if status != 400:
        raise ValueError(f"POST {PERMISSIONS_PATH} with unknown action returned HTTP {status} (expected 400): {text}")
    lowered = text.lower()
    if "invalid permission action" not in lowered and "invalidrequest" not in lowered:
        raise ValueError(f"POST {PERMISSIONS_PATH} HTTP 400 body did not report an invalid permission action: {text}")
    return text


def read_log_tail(log_path: Path, max_bytes: int = 4096) -> str:
    if not log_path.exists():
        return ""
    data = log_path.read_bytes()
    if len(data) > max_bytes:
        data = data[-max_bytes:]
    return data.decode("utf-8", "replace").strip()


def _format_startup_error(message: str, log_path: Path) -> str:
    tail = read_log_tail(log_path)
    if not tail:
        return message
    return f"{message}\n--- server.log tail ---\n{tail}"


def probe_ready(port: int, path: str, timeout: float = 1.0) -> bool:
    with closing(HTTPConnection(HOST, port, timeout=timeout)) as conn:
        conn.request("GET", path)
        response = conn.getresponse()
        response.read()
        return response.status == 200


def wait_for_listeners_ready(
    process,
    endpoints: list[tuple[str, int, str]],
    log_path: Path,
    *,
    timeout_seconds: float = 60.0,
    poll_interval: float = 0.2,
    probe=probe_ready,
) -> None:
    deadline = time.monotonic() + timeout_seconds
    pending = list(endpoints)
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(_format_startup_error(f"RustFS exited during startup ({process.returncode})", log_path))
        still_pending = []
        for label, port, path in pending:
            try:
                if not probe(port, path):
                    still_pending.append((label, port, path))
            except (OSError, HTTPException):
                still_pending.append((label, port, path))
        if not still_pending:
            return
        pending = still_pending
        time.sleep(poll_interval)
    pending_desc = ", ".join(f"{label} (:{port}{path})" for label, port, path in pending)
    raise RuntimeError(
        _format_startup_error(f"RustFS readiness deadline expired waiting for {pending_desc}", log_path)
    )


@contextmanager
def local_rustfs(binary: Path, access_key: str, secret_key: str, root: Path):
    with socket.socket() as s3_listener, socket.socket() as console_listener:
        s3_listener.bind((HOST, 0))
        console_listener.bind((HOST, 0))
        s3_port = s3_listener.getsockname()[1]
        console_port = console_listener.getsockname()[1]
    volumes = []
    for idx in range(4):
        disk = root / f"disk-{idx}"
        disk.mkdir(parents=True, exist_ok=True)
        volumes.append(str(disk))
    (root / "logs").mkdir(exist_ok=True)
    log_path = root / "server.log"
    env = {
        "PATH": os.environ.get("PATH", os.defpath),
        "NO_PROXY": "*",
        "no_proxy": "*",
        "RUSTFS_UNSAFE_BYPASS_DISK_CHECK": "true",
        "RUSTFS_CONSOLE_ENABLE": "true",
        "RUSTFS_CONSOLE_ADDRESS": f"{HOST}:{console_port}",
        "RUSTFS_OBS_LOG_DIRECTORY": str(root / "logs"),
        "RUSTFS_OBS_LOGGER_LEVEL": "warn",
    }
    cmd = [
        str(binary.resolve()),
        "--address",
        f"{HOST}:{s3_port}",
        "--console-enable",
        "--console-address",
        f"{HOST}:{console_port}",
        "--access-key",
        access_key,
        "--secret-key",
        secret_key,
        "--region",
        REGION,
        *volumes,
    ]
    with log_path.open("ab") as log:
        process = subprocess.Popen(
            cmd, env=env, cwd=root, start_new_session=True, stdin=subprocess.DEVNULL, stdout=log, stderr=log
        )
    try:
        wait_for_listeners_ready(
            process,
            [("s3", s3_port, S3_READY_PATH), ("console", console_port, CONSOLE_READY_PATH)],
            log_path,
        )
        yield s3_port, console_port
    finally:
        stop_process(process)


def exercise(binary: Path):
    access_key = f"root-{secrets.token_hex(8)}"
    secret_key = f"secret-{secrets.token_hex(12)}"
    with tempfile.TemporaryDirectory(prefix="rustfs-permissions-10673-") as directory:
        root = Path(directory)
        with local_rustfs(binary, access_key, secret_key, root) as (s3_port, console_port):
            status, body = signed_request(s3_port, access_key, secret_key, "PUT", f"/{BUCKET}")
            if status != 200:
                raise ValueError(f"CreateBucket failed with HTTP {status}: {body.decode('utf-8', 'replace')}")

            for cors_action in ("s3:PutBucketCORS", "s3:PutBucketCors", "s3:GetBucketCORS", "s3:DeleteBucketCORS"):
                checks = build_bucket_settings_checks(BUCKET, cors_action=cors_action)
                payload = json.dumps({"checks": checks}, separators=(",", ":")).encode("utf-8")
                for port in (s3_port, console_port):
                    perm_status, perm_body = signed_request(
                        port, access_key, secret_key, "POST", PERMISSIONS_PATH, payload
                    )
                    verify_permissions_response(perm_status, perm_body, checks)

            bad_checks = build_bucket_settings_checks(BUCKET, cors_action=UNKNOWN_ACTION)
            bad_payload = json.dumps({"checks": bad_checks}, separators=(",", ":")).encode("utf-8")
            for port in (s3_port, console_port):
                bad_status, bad_body = signed_request(
                    port, access_key, secret_key, "POST", PERMISSIONS_PATH, bad_payload
                )
                verify_invalid_action_response(bad_status, bad_body)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rustfs-bin", type=Path, required=True, help="Path to the RustFS binary under test")
    args = parser.parse_args()
    exercise(args.rustfs_bin)
    print("PASS: Console Bucket Settings batch permission queries succeeded for all CORS action spellings")


if __name__ == "__main__":
    main()
