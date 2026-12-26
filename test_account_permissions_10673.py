"""Regression tests for Console Bucket Settings batch permission queries (rustfs#10673)."""

import hashlib
import hmac
from http.client import RemoteDisconnected
import json
import os
from pathlib import Path
import tempfile
import unittest

from scripts.account_permissions_10673 import (
    BUCKET,
    CONSOLE_READY_PATH,
    PERMISSIONS_PATH,
    REGION,
    S3_READY_PATH,
    build_bucket_settings_checks,
    exercise,
    sigv4_headers,
    verify_invalid_action_response,
    verify_permissions_response,
    wait_for_listeners_ready,
)


def _expected_sigv4_signature(
    host_port: str,
    secret_key: str,
    method: str,
    path: str,
    amz_date: str,
    body: bytes,
) -> tuple[str, str, str]:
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
    date_stamp = amz_date[:8]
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
    return payload_hash, signed_headers, signature


class _FakeProcess:
    def __init__(self, returncodes):
        self._returncodes = list(returncodes)
        self.returncode = None

    def poll(self):
        if self._returncodes:
            self.returncode = self._returncodes.pop(0)
        return self.returncode


class AccountPermissions10673Tests(unittest.TestCase):
    def test_bucket_settings_batch_matches_exact_8_check_console_order(self):
        checks = build_bucket_settings_checks("repro-bucket", cors_action="s3:PutBucketCORS")
        self.assertEqual(
            [(item["id"], item["action"]) for item in checks],
            [
                ("0", "s3:PutBucketPolicy"),
                ("1", "s3:DeleteBucketPolicy"),
                ("2", "s3:PutBucketEncryption"),
                ("3", "s3:PutBucketCORS"),
                ("4", "s3:PutBucketTagging"),
                ("5", "s3:PutBucketVersioning"),
                ("6", "admin:SetBucketQuota"),
                ("7", "s3:PutBucketObjectLockConfiguration"),
            ],
        )
        self.assertNotIn("bucket", checks[6])
        self.assertEqual(checks[3]["authType"], "REST-HEADER")

    def test_sigv4_headers_sign_json_permissions_payload(self):
        payload = json.dumps({"checks": build_bucket_settings_checks()}).encode("utf-8")
        headers = sigv4_headers("127.0.0.1:9001", "rustfsadmin", "rustfsadmin", "POST", PERMISSIONS_PATH, payload)
        expected_hash, expected_signed, expected_sig = _expected_sigv4_signature(
            "127.0.0.1:9001", "rustfsadmin", "POST", PERMISSIONS_PATH, headers["x-amz-date"], payload
        )
        self.assertEqual(headers["x-amz-content-sha256"], expected_hash)
        self.assertEqual(headers["content-type"], "application/json")
        self.assertEqual(
            headers["Authorization"],
            f"AWS4-HMAC-SHA256 Credential=rustfsadmin/{headers['x-amz-date'][:8]}/{REGION}/s3/aws4_request, "
            f"SignedHeaders={expected_signed}, Signature={expected_sig}",
        )

        empty_headers = sigv4_headers("127.0.0.1:9000", "rustfsadmin", "rustfsadmin", "PUT", f"/{BUCKET}", b"")
        empty_hash, empty_signed, empty_sig = _expected_sigv4_signature(
            "127.0.0.1:9000", "rustfsadmin", "PUT", f"/{BUCKET}", empty_headers["x-amz-date"], b""
        )
        self.assertNotIn("content-type", empty_headers)
        self.assertEqual(empty_headers["x-amz-content-sha256"], empty_hash)
        self.assertEqual(
            empty_headers["Authorization"],
            f"AWS4-HMAC-SHA256 Credential=rustfsadmin/{empty_headers['x-amz-date'][:8]}/{REGION}/s3/aws4_request, "
            f"SignedHeaders={empty_signed}, Signature={empty_sig}",
        )

    def test_permissions_verifier_accepts_all_allowed_and_rejects_400_denied_or_malformed(self):
        checks = build_bucket_settings_checks(BUCKET)
        ok_body = json.dumps({"results": [{"id": item["id"], "decision": "allowed"} for item in checks]}).encode("utf-8")
        parsed = verify_permissions_response(200, ok_body, checks)
        self.assertEqual(len(parsed["results"]), 8)

        with self.assertRaisesRegex(ValueError, "HTTP 400"):
            verify_permissions_response(
                400,
                b"<Error><Code>InvalidRequest</Code><Message>invalid permission action</Message></Error>",
                checks,
            )

        denied_results = [{"id": item["id"], "decision": "unknown" if item["id"] == "3" else "allowed"} for item in checks]
        with self.assertRaisesRegex(ValueError, "s3:PutBucketCORS"):
            verify_permissions_response(200, json.dumps({"results": denied_results}).encode("utf-8"), checks)

        duplicate_id_results = [
            {"id": "3" if item["id"] == "4" else item["id"], "decision": "allowed"} for item in checks
        ]
        with self.assertRaisesRegex(ValueError, "duplicate or missing"):
            verify_permissions_response(200, json.dumps({"results": duplicate_id_results}).encode("utf-8"), checks)

        short_results = [{"id": item["id"], "decision": "allowed"} for item in checks[:-1]]
        with self.assertRaisesRegex(ValueError, "unexpected permission decision payload"):
            verify_permissions_response(200, json.dumps({"results": short_results}).encode("utf-8"), checks)

        extra_results = [{"id": item["id"], "decision": "allowed"} for item in checks] + [
            {"id": "8", "decision": "allowed"}
        ]
        with self.assertRaisesRegex(ValueError, "unexpected permission decision payload"):
            verify_permissions_response(200, json.dumps({"results": extra_results}).encode("utf-8"), checks)

        with self.assertRaisesRegex(ValueError, "invalid JSON"):
            verify_permissions_response(200, b"<html>not json</html>", checks)

        with self.assertRaisesRegex(ValueError, "unexpected permission decision payload"):
            verify_permissions_response(200, b"[]", checks)

    def test_invalid_action_verifier_requires_400_with_invalid_action_reason(self):
        xml_400 = b"<Error><Code>InvalidRequest</Code><Message>invalid permission action</Message></Error>"
        self.assertIn("invalid permission action", verify_invalid_action_response(400, xml_400))

        with self.assertRaisesRegex(ValueError, "expected 400"):
            verify_invalid_action_response(200, b'{"results": []}')

        with self.assertRaisesRegex(ValueError, "expected 400"):
            verify_invalid_action_response(500, b"internal error")

        with self.assertRaisesRegex(ValueError, "did not report an invalid permission action"):
            verify_invalid_action_response(400, b"<Error><Code>MalformedXML</Code></Error>")

    def test_wait_for_listeners_ready_polls_both_ports_handles_http_exceptions_and_preserves_logs(self):
        with tempfile.TemporaryDirectory(prefix="rustfs-ready-test-") as directory:
            log_path = Path(directory) / "server.log"
            log_path.write_text("boot line 1\nfatal: console port bind failed\n", encoding="utf-8")

            attempts = {9000: 0, 9001: 0}

            def flaky_probe(port: int, path: str) -> bool:
                attempts[port] += 1
                if port == 9000:
                    self.assertEqual(path, S3_READY_PATH)
                    return attempts[port] >= 1
                self.assertEqual(path, CONSOLE_READY_PATH)
                if attempts[port] == 1:
                    raise ConnectionRefusedError("console not listening yet")
                if attempts[port] == 2:
                    raise RemoteDisconnected("remote closed during startup")
                return attempts[port] >= 3

            wait_for_listeners_ready(
                _FakeProcess([None, None, None]),
                [("s3", 9000, S3_READY_PATH), ("console", 9001, CONSOLE_READY_PATH)],
                log_path,
                timeout_seconds=2.0,
                poll_interval=0.0,
                probe=flaky_probe,
            )
            self.assertEqual(attempts[9000], 1)
            self.assertEqual(attempts[9001], 3)

            with self.assertRaises(RuntimeError) as exit_ctx:
                wait_for_listeners_ready(
                    _FakeProcess([1]),
                    [("s3", 9000, S3_READY_PATH), ("console", 9001, CONSOLE_READY_PATH)],
                    log_path,
                    timeout_seconds=2.0,
                    poll_interval=0.0,
                    probe=lambda _p, _path: False,
                )
            self.assertIn("exited during startup (1)", str(exit_ctx.exception))
            self.assertIn("fatal: console port bind failed", str(exit_ctx.exception))

            with self.assertRaises(RuntimeError) as timeout_ctx:
                wait_for_listeners_ready(
                    _FakeProcess([None]),
                    [("s3", 9000, S3_READY_PATH), ("console", 9001, CONSOLE_READY_PATH)],
                    log_path,
                    timeout_seconds=0.01,
                    poll_interval=0.005,
                    probe=lambda port, _path: port == 9000,
                )
            self.assertIn("console (:9001/rustfs/console/health/ready)", str(timeout_ctx.exception))
            self.assertIn("fatal: console port bind failed", str(timeout_ctx.exception))

    @unittest.skipUnless(os.environ.get("RUSTFS_BIN"), "set RUSTFS_BIN to test a local RustFS binary")
    def test_bucket_settings_permissions_batch_on_local_binary(self):
        exercise(Path(os.environ["RUSTFS_BIN"]))


if __name__ == "__main__":
    unittest.main()
