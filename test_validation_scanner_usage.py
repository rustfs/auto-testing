#!/usr/bin/env python3
"""Test the usage runner, not the RustFS product, with explicit local doubles."""

from __future__ import annotations

import copy
from contextlib import redirect_stderr
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from uuid import NAMESPACE_DNS, uuid5
from unittest.mock import Mock, patch

from scripts.validation_catalog import catalog_modules, validate_snapshot
from scripts.validation_report import check_result
from scripts.select_validation_cases import select_validation_cases, sweepable_cases
from scripts.validation_scanner_usage.client import Client, Evidence, ProbeError, bucket_view, canonical_sigv4_target, endpoint_url, run_command, sha256
from scripts.validation_scanner_usage.contracts import CASES, assertion_id, catalog_module, select_cases
from scripts.validation_scanner_usage.cycle import CycleTracker
from scripts.validation_scanner_usage.helm_checkpoint import FIXTURE, FIXTURE_SHA256, check_snapshot
from scripts.validation_scanner_usage.native import (
    NATIVE_TEST_BINDINGS,
    evaluate_native_assertion,
    expected_native_test,
    native_test_command,
    run_native,
    validate_native_binding,
)
from scripts.validation_scanner_usage.runner import execute_case, Fixture, main, PublicProbe, render_report

ROOT = Path(__file__).resolve().parent


def certificate(cycle=1):
    return {"epoch": 1, "cycle": cycle, "certified_at": {"secs_since_epoch": 1800000000, "nanos_since_epoch": 0}}


def snapshot(entry=None, **changes):
    value = {"usage_snapshot_complete": True, "usage_snapshot_converged": True,
             "buckets_usage": {"bucket": entry or {"objects_count": 1, "size": 8}}}
    value.update(changes)
    return value


def unpublished_snapshot():
    return {"last_update": None, "usage_snapshot_complete": False, "buckets_usage": {}}


def options(**changes):
    value = dict(endpoints=["http://example.invalid:9000"], admin_endpoints=[],
                 execution="combined", aws_bin="aws", region="us-east-1", request_timeout=1,
                 convergence_timeout=0.002, native_timeout=2, poll_interval=0.001,
                 objects=3, freshness_samples=2, load_seconds=0, helm_chart=None, kube_context=None)
    value.update(changes)
    return SimpleNamespace(**value)


PROVENANCE = {"candidate_url": "https://example.invalid/rustfs.deb", "candidate_sha256": "a" * 64,
              "binary_sha256": "b" * 64, "source_commit": "c" * 40, "testing_commit": "d" * 40,
              "rc_path": "/bin/true", "rc_sha256": "e" * 64}


class FakeClient:
    """Acknowledgement/inventory double used only to exercise runner branches."""
    def __init__(self, endpoints, admin_endpoints, evidence, **_):
        self.endpoints = endpoints
        self.admin_endpoints = admin_endpoints or endpoints
        self.evidence = evidence
        self.buckets = {}
        self.versioned = set()
        self.serial = 0
        self.last_evidence = None
        self.fail_cleanup = False
        self.fail_put = False
        self.pending = False
        self.observed = False
        self.malformed = False
        self.leader_epoch = 1
        self.reset_next_cycle = None
        self.reset_requests = []

    def s3(self, operation, *arguments, endpoint_index=0):
        self.last_evidence = self.evidence.save("fake-s3", {"operation": operation, "arguments": list(map(str, arguments)),
                                                        "endpoint_index": endpoint_index})
        def arg(name, default=None):
            return arguments[arguments.index(name) + 1] if name in arguments else default
        bucket, key = arg("--bucket"), arg("--key")
        if operation == "create-bucket":
            if bucket in self.buckets:
                raise ProbeError("already exists", "FAIL")
            self.buckets[bucket] = []
        elif operation == "put-bucket-versioning":
            self.versioned.add(bucket)
        elif operation == "put-object":
            if self.fail_put:
                raise ProbeError("The service is unavailable (HTTP 503)", "FAIL")
            self.serial += 1
            version = str(self.serial) if bucket in self.versioned else "null"
            if bucket not in self.versioned:
                self.buckets[bucket] = [row for row in self.buckets[bucket] if row["Key"] != key]
            self.buckets[bucket].append({"Key": key, "VersionId": version, "payload": Path(arg("--body")).read_bytes(), "marker": False})
            return {"VersionId": version, "ETag": "test"}
        elif operation == "delete-object":
            version = arg("--version-id")
            if version is not None or bucket not in self.versioned:
                self.buckets[bucket] = [row for row in self.buckets[bucket] if not (row["Key"] == key and (version is None or row["VersionId"] == version))]
            else:
                self.serial += 1
                self.buckets[bucket].append({"Key": key, "VersionId": str(self.serial), "payload": b"", "marker": True})
                return {"VersionId": str(self.serial), "DeleteMarker": True}
        elif operation == "list-objects-v2":
            return {"Contents": [{"Key": row["Key"], "Size": len(row["payload"])} for row in self.buckets[bucket] if not row["marker"]], "IsTruncated": False}
        elif operation == "list-object-versions":
            return {"Versions": [{"Key": row["Key"], "VersionId": row["VersionId"], "Size": len(row["payload"])} for row in self.buckets[bucket] if not row["marker"]],
                    "DeleteMarkers": [{"Key": row["Key"], "VersionId": row["VersionId"]} for row in self.buckets[bucket] if row["marker"]], "IsTruncated": False}
        elif operation == "get-object":
            version = arg("--version-id")
            row = next(row for row in reversed(self.buckets[bucket]) if row["Key"] == key and (version is None or row["VersionId"] == version))
            Path(arguments[-1]).write_bytes(row["payload"])
        elif operation == "delete-bucket":
            if self.fail_cleanup:
                raise ProbeError("cleanup failed")
            assert not self.buckets[bucket]
            del self.buckets[bucket]
        else:
            raise AssertionError(operation)
        return {}

    def admin(self, path="/rustfs/admin/v5/dataUsage?view=DETAIL", endpoint_index=0):
        if self.malformed:
            raise ProbeError("Admin returned invalid JSON")
        if path == "/rustfs/admin/v5/scanner":
            return {"name": "scanner", "etag": '"scanner-revision"'}
        value = {"scanner_cycle": self.reset_next_cycle if self.reset_next_cycle is not None else self.serial,
                 "scanner_epoch": self.leader_epoch, "usage_snapshot_complete": True,
                 "usage_snapshot_converged": not self.pending, "buckets_usage": {}}
        for bucket, rows in self.buckets.items():
            value["buckets_usage"][bucket] = {"objects_count": len({row["Key"] for row in rows}),
                "size": sum(len(row["payload"]) for row in rows), "versions_count": sum(not row["marker"] for row in rows),
                "delete_markers_count": sum(row["marker"] for row in rows),
                "bucket_incarnation": str(uuid5(NAMESPACE_DNS, bucket)),
                "usage_value_state": "observed" if self.observed else "certified",
                "usage_certification": None if self.observed else certificate(self.serial)}
        self.last_evidence = self.evidence.save("fake-admin", value)
        return value

    def admin_post(self, path, body, endpoint_index=0):
        if self.malformed:
            raise ProbeError("Admin returned invalid JSON")
        payload = json.loads(body)
        assert path == "/rustfs/admin/v5/scanner:resetUsage" and payload["validateOnly"] is False
        assert payload["etag"] == '"scanner-revision"' and payload["reason"] and payload["requestId"]
        self.reset_requests.append((path, payload))
        previous_cycle = self.reset_next_cycle if self.reset_next_cycle is not None else self.serial
        self.leader_epoch += 1
        self.reset_next_cycle = previous_cycle + 1
        value = {"status": "reset", "mode": "full-rebuild", "usage_state": "bootstrap-pending",
                 "leader_epoch": self.leader_epoch, "next_cycle": self.reset_next_cycle,
                 "reset_paths": ["buckets/.usage.v2.json"]}
        self.last_evidence = self.evidence.save("fake-admin-post", {"path": path, "body": payload, "response": value})
        return {"name": "operations/scanner-reset-f8ebe75e-4751-4bd7-a5c6-6b638ca4001d", "done": True,
                "metadata": {"state": "SUCCEEDED", "target": "scanner"}, "response": {"state": "COMPLETED", "reset": value}}


class ValueContractTests(unittest.TestCase):
    def test_cycle_tracker_requires_monotonic_cycle_and_stable_epoch(self):
        tracker = CycleTracker()
        first = tracker.observe({"scanner_cycle": 4, "scanner_epoch": 1}, 0)
        self.assertFalse(first["advanced"])
        self.assertEqual(tracker.observe({"scanner_cycle": 4, "scanner_epoch": 1}, 0)["previous_cycle"], 4)
        self.assertTrue(tracker.observe({"scanner_cycle": 5, "scanner_epoch": 1}, 0)["advanced"])
        with self.assertRaisesRegex(ProbeError, "regressed"):
            tracker.observe({"scanner_cycle": 3, "scanner_epoch": 1}, 0)
        with self.assertRaisesRegex(ProbeError, "epoch"):
            tracker.observe({"scanner_cycle": 6, "scanner_epoch": 2}, 0)

    def test_unpublished_snapshot_preserves_the_last_observed_cycle_and_epoch(self):
        tracker = CycleTracker()
        tracker.observe({"scanner_cycle": 4, "scanner_epoch": 1}, 0)
        pending = tracker.observe(unpublished_snapshot(), 0)
        self.assertIsNone(pending["scanner_cycle"])
        self.assertEqual(pending["previous_cycle"], 4)
        self.assertFalse(pending["advanced"])
        with self.assertRaisesRegex(ProbeError, "regressed"):
            tracker.observe({"scanner_cycle": 3, "scanner_epoch": 1}, 0)
        with self.assertRaisesRegex(ProbeError, "changed scanner epoch"):
            tracker.observe({"scanner_cycle": 5, "scanner_epoch": 2}, 0)

    def test_cycle_tracker_rejects_missing_and_malformed_cycle(self):
        tracker = CycleTracker()
        for value in (None, -1, True, "7", 1.0):
            with self.subTest(value=value), self.assertRaisesRegex(ProbeError, "scanner cycle"):
                tracker.observe(unpublished_snapshot() | {"scanner_cycle": value}, 0)
        for changes in ({"usage_snapshot_complete": True}, {"last_update": certificate()["certified_at"]},
                        {"buckets_usage": {"bucket": {"objects_count": 0}}}, {"scanner_epoch": 1}):
            with self.subTest(changes=changes), self.assertRaisesRegex(ProbeError, "scanner cycle"):
                tracker.observe(unpublished_snapshot() | changes, 0)

    def test_cycle_tracker_rejects_malformed_epoch(self):
        tracker = CycleTracker()
        for epoch in (-1, True, "1", 1.0):
            with self.subTest(epoch=epoch), self.assertRaisesRegex(ProbeError, "invalid scanner epoch"):
                tracker.observe({"scanner_cycle": 1, "scanner_epoch": epoch}, 0)

    def test_absence_and_missing_counters_do_not_become_zero(self):
        view = bucket_view({"buckets_usage": {}}, "bucket")
        self.assertEqual((view["count"], view["size"], view["state"]), (None, None, "unknown"))
        view = bucket_view(snapshot({"size": 0}), "bucket")
        self.assertIsNone(view["count"])
        self.assertEqual(view["size"], 0)

    def test_pending_partial_observed_and_unknown_cannot_converge(self):
        for changes in ({"usage_snapshot_converged": False}, {"usage_snapshot_partial": True},
                        {"usage_snapshot_observational": True}, {"usage_snapshot_pending_buckets": ["bucket"]},
                        {"usage_snapshot_admin_projection": True},
                        {"usage_snapshot_complete": False}):
            self.assertFalse(bucket_view(snapshot(**changes), "bucket")["converged"])
        for state in ("carried", "observed", "future-state"):
            entry = {"objects_count": 1, "size": 8, "usage_value_state": state}
            self.assertFalse(bucket_view(snapshot(entry), "bucket")["converged"])
        value = snapshot()
        del value["usage_snapshot_converged"]
        self.assertFalse(bucket_view(value, "bucket")["converged"])

    def test_diagnostic_contract_and_no_last_update_synthesis(self):
        value = snapshot({"objects_count": 1, "size": 8, "usage_value_state": "observed", "usage_certification": certificate()})
        with self.assertRaisesRegex(ProbeError, "Observed"):
            bucket_view(value, "bucket")
        value = snapshot({"objects_count": 1, "size": 8, "usage_value_state": "certified"}, last_update=certificate()["certified_at"])
        with self.assertRaisesRegex(ProbeError, "no per-bucket"):
            bucket_view(value, "bucket")
        value = snapshot({"objects_count": 1, "size": 8, "usage_value_state": "future", "usage_certification": {"future": True}})
        self.assertIsNone(bucket_view(value, "bucket")["certificate"])

    def test_invalid_numeric_and_timestamp_types(self):
        for bad in (-1, True, "1"):
            with self.assertRaises(ProbeError):
                bucket_view(snapshot({"objects_count": bad, "size": 8}), "bucket")
        cert = certificate()
        cert["certified_at"]["nanos_since_epoch"] = 10**9
        with self.assertRaises(ProbeError):
            bucket_view(snapshot({"usage_value_state": "certified", "usage_certification": cert}), "bucket")

    def test_endpoint_rejects_embedded_secrets_and_non_origins(self):
        for bad in ("http://user:pass@host", "file:///etc/passwd", "http://host/path", "http://host?token=a",
                    "http://@host", "http://host:65536", "http://host:secret-port", "http://host\n"):
            with self.assertRaises(ValueError):
                endpoint_url(bad)
        self.assertEqual(endpoint_url("https://host:9001/"), "https://host:9001")

    def test_usage_state_rejects_non_string_json_values(self):
        for state in ([], {}, 1, True):
            with self.subTest(state=state), self.assertRaisesRegex(ProbeError, "usage_value_state") as error:
                bucket_view(snapshot({"objects_count": 1, "size": 8, "usage_value_state": state}), "bucket")
            self.assertEqual(error.exception.verdict, "FAIL")

    def test_signed_admin_requests_canonicalize_path_and_query_separately(self):
        self.assertEqual(canonical_sigv4_target("/rustfs/admin/v5/dataUsage?view=DETAIL&a=2&a=1"),
                         ("/rustfs/admin/v5/dataUsage", "a=1&a=2&view=DETAIL"))
        self.assertEqual(canonical_sigv4_target("/rustfs/admin/v5/dataUsage?view=DETAIL"),
                         ("/rustfs/admin/v5/dataUsage", "view=DETAIL"))
        captured = {}
        class Response:
            code = 200
            headers = {"x-amz-request-id": "unit-request"}
            def read(self, _limit):
                return b'{"ok": true}'
            def __enter__(self):
                return self
            def __exit__(self, *_exc):
                return False
        def fake_open(req, timeout=None):
            captured["url"] = req.full_url
            captured["headers"] = {key.lower(): value for key, value in req.header_items()}
            return Response()
        with tempfile.TemporaryDirectory() as directory:
            client = Client(["http://data.invalid:9000"], ["http://example.invalid"], Evidence(directory), environment={
                "RUSTFS_ACCESS_KEY": "unit-access", "RUSTFS_SECRET_KEY": "unit-secret"})
            target = "/rustfs/admin/v5/dataUsage?view=DETAIL&a=2&a=1"
            with patch.object(client.http, "open", side_effect=fake_open):
                self.assertEqual(client.admin(target), {"ok": True})
            self.assertEqual(captured["url"], "http://example.invalid" + target)
            headers = captured["headers"]
            stamp = headers["x-amz-date"]
            day = stamp[:8]
            payload = hashlib.sha256(b"").hexdigest()
            signed = "host;x-amz-content-sha256;x-amz-date"
            canonical = ("GET\n/rustfs/admin/v5/dataUsage\na=1&a=2&view=DETAIL\n"
                         f"host:{headers['host']}\n"
                         f"x-amz-content-sha256:{headers['x-amz-content-sha256']}\n"
                         f"x-amz-date:{stamp}\n\n{signed}\n{payload}")
            scope = f"{day}/us-east-1/s3/aws4_request"
            message = "AWS4-HMAC-SHA256\n" + stamp + "\n" + scope + "\n" + hashlib.sha256(canonical.encode()).hexdigest()
            key = ("AWS4unit-secret").encode()
            for part in (day, "us-east-1", "s3", "aws4_request"):
                key = hmac.new(key, part.encode(), hashlib.sha256).digest()
            signature = hmac.new(key, message.encode(), hashlib.sha256).hexdigest()
            self.assertEqual(
                headers["authorization"],
                f"AWS4-HMAC-SHA256 Credential=unit-access/{scope}, SignedHeaders={signed}, Signature={signature}")

    def test_signed_admin_requests_never_follow_redirects(self):
        received = []
        class RedirectHandler(BaseHTTPRequestHandler):
            def do_GET(self):
                received.append((self.server.server_port, self.path))
                self.send_response(self.server.response_status)
                self.send_header("Location", self.server.destination)
                self.end_headers()
                self.wfile.write(b'{"redirect":true}')

            def log_message(self, *_):
                pass

        servers = [ThreadingHTTPServer(("127.0.0.1", 0), RedirectHandler) for _ in range(2)]
        for server in servers:
            thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
            thread.start()
            self.addCleanup(thread.join, 2)
            self.addCleanup(server.server_close)
            self.addCleanup(server.shutdown)
            server.response_status = 200
            server.destination = "http://127.0.0.1/unused"
        origin = f"http://127.0.0.1:{servers[0].server_port}"
        with tempfile.TemporaryDirectory() as directory:
            client = Client(["http://data.invalid:9000"], [origin], Evidence(directory), environment={
                "RUSTFS_ACCESS_KEY": "unit-access", "RUSTFS_SECRET_KEY": "unit-secret", "AWS_SESSION_TOKEN": "unit-token"})
            for status in (301, 302, 303, 307, 308):
                for destination in (origin + "/unexpected", f"http://127.0.0.1:{servers[1].server_port}/unexpected"):
                    with self.subTest(status=status, destination=destination):
                        received.clear()
                        servers[0].response_status, servers[0].destination = status, destination
                        with self.assertRaisesRegex(ProbeError, f"HTTP {status}") as error:
                            client.admin()
                        self.assertEqual(error.exception.verdict, "FAIL")
                        self.assertEqual(received, [(servers[0].server_port, "/rustfs/admin/v5/dataUsage?view=DETAIL")])
                        record = json.loads((Path(directory) / client.last_evidence).read_text())
                        self.assertEqual((record["status"], record["url"]), (status, origin + "/rustfs/admin/v5/dataUsage?view=DETAIL"))

    def test_signed_admin_post_includes_body_hash_and_content_type(self):
        captured = {}
        class Response:
            code = 200
            headers = {"x-amz-request-id": "unit-post"}
            def read(self, _limit):
                return b'{"status": "reset"}'
            def __enter__(self):
                return self
            def __exit__(self, *_exc):
                return False
        def fake_open(req, timeout=None):
            captured["method"] = req.get_method()
            captured["data"] = req.data
            captured["url"] = req.full_url
            captured["headers"] = {key.lower(): value for key, value in req.header_items()}
            return Response()
        with tempfile.TemporaryDirectory() as directory:
            client = Client(["http://data.invalid:9000"], ["http://example.invalid"], Evidence(directory), environment={
                "RUSTFS_ACCESS_KEY": "unit-access", "RUSTFS_SECRET_KEY": "unit-secret"})
            body = b'{"mode":"full-rebuild"}'
            target = "/rustfs/admin/v5/scanner:resetUsage"
            with patch.object(client.http, "open", side_effect=fake_open):
                self.assertEqual(client.admin_post(target, body), {"status": "reset"})
            self.assertEqual((captured["method"], captured["data"], captured["url"]),
                             ("POST", body, "http://example.invalid" + target))
            headers = captured["headers"]
            self.assertEqual(headers["content-type"], "application/json")
            stamp = headers["x-amz-date"]
            day = stamp[:8]
            payload = hashlib.sha256(body).hexdigest()
            signed = "content-type;host;x-amz-content-sha256;x-amz-date"
            canonical = ("POST\n" + target.replace(":", "%3A") + "\n\n"
                         f"content-type:{headers['content-type']}\n"
                         f"host:{headers['host']}\n"
                         f"x-amz-content-sha256:{payload}\n"
                         f"x-amz-date:{stamp}\n\n{signed}\n{payload}")
            scope = f"{day}/us-east-1/s3/aws4_request"
            message = "AWS4-HMAC-SHA256\n" + stamp + "\n" + scope + "\n" + hashlib.sha256(canonical.encode()).hexdigest()
            key = ("AWS4unit-secret").encode()
            for part in (day, "us-east-1", "s3", "aws4_request"):
                key = hmac.new(key, part.encode(), hashlib.sha256).digest()
            signature = hmac.new(key, message.encode(), hashlib.sha256).hexdigest()
            self.assertEqual(
                headers["authorization"],
                f"AWS4-HMAC-SHA256 Credential=unit-access/{scope}, SignedHeaders={signed}, Signature={signature}")


class RunnerTests(unittest.TestCase):
    def run_case(self, case=CASES[0], *, configure=lambda _: None, **changes):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.directory = Path(self.tmp.name)
        def factory(*args, **kwargs):
            self.client = FakeClient(*args, **kwargs)
            configure(self.client)
            return self.client
        return execute_case(case, self.directory, options(**changes), PROVENANCE, client_factory=factory)

    def test_static_scenario_runs_oracle_convergence_and_cleanup(self):
        result = self.run_case()
        self.assertEqual(result["verdict"], "PASS", result)
        self.assertEqual(self.client.buckets, {})
        self.assertEqual(len(result["assertions"]), 3)
        self.assertFalse(check_result(catalog_module()["cases"][0], result, gate=True,
                                     artifacts_root=self.directory, target_environments=["configured-endpoint"]))
        self.assertIn("USAGE-01-A03", render_report([result]))

    def test_freshness_samples_new_publications_and_checks_carried_counters(self):
        for carried_size in (48, 47):
            with self.subTest(carried_size=carried_size):
                fixture, evidence = Mock(), Mock()
                fixture.create.return_value = "bucket"
                fixture.oracle.return_value = ({"size": 48}, "listed")
                probe = PublicProbe(Mock(), fixture, evidence, options(
                    endpoints=["node0", "node1"], convergence_timeout=10, poll_interval=0, freshness_samples=2))
                frames = iter([(8, "certified", 32, 1)] * 4 + [(9, "certified", 48, 2), (10, "carried", carried_size, 2)])

                def sample(_bucket):
                    cycle, state, size, certificate = next(frames)
                    probe.observed.append({"scanner_cycle": cycle})
                    return {"state": state, "size": size, "count": 1, "certificate": certificate, "metadata_available": True}

                estimate = {"observed": {"objects": 1, "size": 48}}
                with (patch.object(probe, "seed"), patch.object(probe, "wait_usage") as settle,
                      patch.object(probe, "sample", sample),
                      patch.object(probe, "snapshot_estimate", return_value=estimate)):
                    if carried_size != 48:
                        with self.assertRaisesRegex(ProbeError, "Carried counters changed"):
                            probe.freshness()
                        continue
                    probe.freshness()
                stored = evidence.save.call_args.args[1]
                self.assertEqual(stored["published_cycles"], [9, 10])
                self.assertEqual(stored["snapshot_estimates"], [estimate] * 5)
                self.assertEqual([call.kwargs["endpoint_index"] for call in fixture.put.call_args_list], [0, 1, 0, 1, 0])
                self.assertEqual(settle.call_count, 2)

    def test_freshness_distinguishes_an_unsampled_certificate_from_a_replacement(self):
        original = certificate(94)
        changed_time = {**original, "certified_at": {**original["certified_at"], "nanos_since_epoch": 1}}
        cases = [
            (certificate(95), "BLOCKED"),
            (changed_time, "FAIL"),
            (certificate(93), "FAIL"),
            (certificate(101), "FAIL"),
            (certificate(102), "FAIL"),
            ({**certificate(95), "epoch": 2}, "FAIL"),
            (None, "FAIL"),
        ]
        for carried, verdict in cases:
            with self.subTest(carried=carried):
                fixture = Mock()
                fixture.create.return_value = "bucket"
                fixture.oracle.return_value = ({"count": 64, "size": 67552}, "listed")
                probe = PublicProbe(Mock(), fixture, Mock(), options(poll_interval=0, freshness_samples=1))
                frames = iter([(94, "certified", original), (101, "carried", carried)])

                def sample(_bucket):
                    cycle, state, cert = next(frames)
                    probe.observed.append({"scanner_epoch": 1, "scanner_cycle": cycle})
                    return {"state": state, "certificate": cert, "count": 64, "size": 67552,
                            "metadata_available": True}

                with (patch.object(probe, "seed"), patch.object(probe, "wait_usage"),
                      patch.object(probe, "sample", sample),
                      patch.object(probe, "snapshot_estimate", return_value={})):
                    with self.assertRaises(ProbeError) as error:
                        probe.freshness()
                self.assertEqual(error.exception.verdict, verdict)
                self.assertFalse(probe.passed)

    def test_freshness_requires_the_requested_number_of_distinct_publications(self):
        fixture = Mock()
        fixture.create.return_value = "bucket"
        fixture.oracle.return_value = ({"count": 1, "size": 8}, "listed")
        probe = PublicProbe(Mock(), fixture, Mock(), options(convergence_timeout=10, freshness_samples=2))
        frames = iter([(94, "certified", certificate(94)), (95, "observed", None)])

        def sample(_bucket):
            cycle, state, cert = next(frames)
            probe.observed.append({"scanner_epoch": 1, "scanner_cycle": cycle})
            return {"state": state, "certificate": cert, "count": 1, "size": 8, "metadata_available": True}

        with (patch.object(probe, "seed"), patch.object(probe, "wait_usage"),
              patch.object(probe, "sample", sample),
              patch.object(probe, "snapshot_estimate", return_value={})):
            with patch("scripts.validation_scanner_usage.runner.time.monotonic", side_effect=[0, 0, 0, 20]):
                with self.assertRaisesRegex(ProbeError, "1 of 2") as error:
                    probe.freshness()
        self.assertEqual(error.exception.verdict, "BLOCKED")
        self.assertFalse(probe.passed)

    @staticmethod
    def snapshot_estimate_client(snapshot_value, account_value, paths, info_value=None):
        def admin(path="/rustfs/admin/v5/dataUsage?view=DETAIL", endpoint_index=0):
            paths.append(path)
            if path == "/rustfs/admin/v5/dataUsage?view=DETAIL":
                return copy.deepcopy(snapshot_value)
            if path == "/rustfs/admin/v5/account/usage?view=DETAIL":
                return copy.deepcopy(account_value)
            if path == "/rustfs/admin/v5/cluster?view=DETAIL" and info_value is not None:
                return copy.deepcopy(info_value)
            raise AssertionError(path)
        return SimpleNamespace(admin=admin)

    @staticmethod
    def unmeasured_snapshot_payloads(objects=25, size=250, completed_secs=1800000001,
                                    completed_nanos=500000000, updated_at=1800000001500,
                                    in_flight_reset=False):
        completed_ms = completed_secs * 1000 + completed_nanos // 1_000_000
        snapshot_value = {
            "usage_snapshot_complete": False,
            "usage_snapshot_converged": False,
            "snapshot_view": True,
            "buckets_usage": {},
            "observed_buckets": {
                "bucket": {
                    "objects": objects,
                    "size": size,
                    "completed_at": {"secs_since_epoch": completed_secs, "nanos_since_epoch": completed_nanos},
                }
            },
        }
        if in_flight_reset:
            progress = {
                "stage": "scanning",
                "updated_at": updated_at,
                "objects": max(0, objects // 5),
                "size": max(0, size // 5),
                "sources_observed": 1,
                "sources_total": 2,
                "partial": True,
                "converged": False,
            }
            initial_scan = True
        else:
            progress = None
            initial_scan = False
        account_row = {
            "name": "bucket",
            "initial_scan": initial_scan,
            "observed_usage": {
                "objects": objects,
                "size": size,
                "completed_at": completed_ms,
            },
        }
        if progress is not None:
            account_row["scan_progress"] = progress
        account_value = {"buckets": [account_row]}
        info_value = {
            "objects": {"count": 0, "error": "data usage snapshot unavailable"},
            "usage": {"size": 0, "error": "data usage snapshot unavailable"},
        }
        return snapshot_value, account_value, info_value

    def test_unmeasured_snapshot_estimate_validates_user_facing_api_triad(self):
        snapshot_value, account_value, info_value = self.unmeasured_snapshot_payloads()
        paths = []
        probe = PublicProbe(self.snapshot_estimate_client(snapshot_value, account_value, paths, info_value),
                            Mock(), Mock(), options())
        result = probe.unmeasured_snapshot_estimate("bucket", check_server_info=True)
        self.assertEqual(result["observed"], {"objects": 25, "size": 250, "completed_at_ms": 1800000001500})
        self.assertEqual(result["account_observed"]["objects"], 25)
        self.assertEqual(result["server_info"]["objects"]["error"], "data usage snapshot unavailable")
        self.assertEqual(paths, ["/rustfs/admin/v5/dataUsage?view=DETAIL",
                                 "/rustfs/admin/v5/account/usage?view=DETAIL",
                                 "/rustfs/admin/v5/cluster?view=DETAIL"])

        # Retained observed_usage stays valid even while the next cycle's live
        # initial_scan_progress resets to partial/scanning (#10810 additive contract).
        snap_reset, acct_reset, info_reset = self.unmeasured_snapshot_payloads(in_flight_reset=True)
        probe = PublicProbe(self.snapshot_estimate_client(snap_reset, acct_reset, [], info_reset),
                            Mock(), Mock(), options())
        reset_res = probe.unmeasured_snapshot_estimate("bucket", check_server_info=True)
        self.assertEqual(reset_res["account_observed"]["objects"], 25)
        self.assertEqual(reset_res["account_progress"]["stage"], "scanning")

        # Certified/carried bucket beside an uncertified observed bucket still keeps /info fail-closed.
        snapshot_value["buckets_usage"]["certified-bucket"] = {
            "objects_count": 3, "size": 30, "usage_value_state": "certified",
            "usage_certification": certificate(4)}
        account_value["buckets"].append({
            "name": "certified-bucket", "objects": 3, "size": 30, "usage_value_state": "certified",
            "usage_updated_at": 1800000000000, "initial_scan": False})
        probe = PublicProbe(self.snapshot_estimate_client(snapshot_value, account_value, [], info_value),
                            Mock(), Mock(), options())
        self.assertIsNotNone(probe.unmeasured_snapshot_estimate("bucket", check_server_info=True))

        # Full-set non-partial superseded observations are also legally surfaced on /info (admin_server_info.rs).
        full_info = {"objects": {"count": 28, "error": None}, "usage": {"size": 280, "error": None}}
        probe = PublicProbe(self.snapshot_estimate_client(snapshot_value, account_value, [], full_info),
                            Mock(), Mock(), options())
        full_res = probe.unmeasured_snapshot_estimate("bucket", check_server_info=True)
        self.assertEqual(full_res["server_info"]["objects"]["count"], 28)

    def test_unmeasured_snapshot_estimate_preserves_cross_cycle_non_regression_and_shrinkage(self):
        c1_snap, c1_acct, c1_info = self.unmeasured_snapshot_payloads(
            objects=25, size=250, completed_secs=1800000001, completed_nanos=500000000, updated_at=1800000001500)
        # Subsequent cycle after deletions shrinks observed objects/size while retaining observed_usage during live scan.
        c2_snap, c2_acct, c2_info = self.unmeasured_snapshot_payloads(
            objects=10, size=100, completed_secs=1800000003, completed_nanos=0, updated_at=1800000003500,
            in_flight_reset=True)
        # Even deleting to empty (0/0) converges cleanly without dropping observed_usage.
        c3_snap, c3_acct, c3_info = self.unmeasured_snapshot_payloads(
            objects=0, size=0, completed_secs=1800000005, completed_nanos=0, updated_at=1800000005200)
        frames = iter([(c1_snap, c1_acct, c1_info), (c2_snap, c2_acct, c2_info), (c3_snap, c3_acct, c3_info)])
        current = {}

        def admin(path="/rustfs/admin/v5/dataUsage?view=DETAIL", endpoint_index=0):
            if path == "/rustfs/admin/v5/dataUsage?view=DETAIL":
                current["snap"], current["acct"], current["info"] = next(frames)
                return copy.deepcopy(current["snap"])
            if path == "/rustfs/admin/v5/account/usage?view=DETAIL":
                return copy.deepcopy(current["acct"])
            if path == "/rustfs/admin/v5/cluster?view=DETAIL":
                return copy.deepcopy(current["info"])
            raise AssertionError(path)

        probe = PublicProbe(SimpleNamespace(admin=admin), Mock(), Mock(), options())
        r1 = probe.unmeasured_snapshot_estimate("bucket", check_server_info=True)
        r2 = probe.unmeasured_snapshot_estimate("bucket", check_server_info=True)
        r3 = probe.unmeasured_snapshot_estimate("bucket", check_server_info=True)
        self.assertEqual((r1["observed"]["objects"], r1["observed"]["size"]), (25, 250))
        self.assertEqual((r2["observed"]["objects"], r2["observed"]["size"]), (10, 100))
        self.assertEqual((r3["observed"]["objects"], r3["observed"]["size"]), (0, 0))

    def test_unmeasured_snapshot_estimate_rejects_contract_violations(self):
        cases = {
            "missing_snapshot_view": (lambda s, a, i: s.pop("snapshot_view"), False, "UNSUPPORTED"),
            "disabled_snapshot_view": (lambda s, a, i: s.update(snapshot_view=False), False, "FAIL"),
            "uncertified_row_in_buckets_usage": (lambda s, a, i: s["buckets_usage"].update(
                bucket={"objects_count": 25, "size": 250, "usage_value_state": "observed", "usage_certification": None}), False, "FAIL"),
            "missing_account_observed_usage": (lambda s, a, i: a["buckets"][0].pop("observed_usage"), False, "FAIL"),
            "observed_usage_time_backwards": (lambda s, a, i: a["buckets"][0]["observed_usage"].update(completed_at=1800000001499), False, "FAIL"),
            "observed_usage_objects_mismatch_same_time": (lambda s, a, i: a["buckets"][0]["observed_usage"].update(objects=0), False, "FAIL"),
            "observed_usage_size_mismatch_same_time": (lambda s, a, i: a["buckets"][0]["observed_usage"].update(size=0), False, "FAIL"),
            "observed_usage_ahead_on_stable_snapshot": (lambda s, a, i: a["buckets"][0]["observed_usage"].update(
                objects=26, size=260, completed_at=1800000001600), False, "FAIL"),
            "initial_scan_without_progress": (lambda s, a, i: a["buckets"][0].update(initial_scan=True), False, "FAIL"),
            "invalid_progress_stage": (lambda s, a, i: a["buckets"][0].update(scan_progress={"stage": "bogus", "objects": 1, "size": 1, "updated_at": 1800000001500}), False, "FAIL"),
            "completed_progress_still_partial": (lambda s, a, i: a["buckets"][0].update(scan_progress={
                "stage": "completed", "updated_at": 1800000001500, "objects": 25, "size": 250,
                "sources_observed": 2, "sources_total": 2, "partial": True, "converged": True}), False, "FAIL"),
            "leaked_top_level_objects": (lambda s, a, i: a["buckets"][0].update(objects=25), False, "FAIL"),
            "leaked_top_level_size": (lambda s, a, i: a["buckets"][0].update(size=250), False, "FAIL"),
            "leaked_usage_value_state_observed": (lambda s, a, i: a["buckets"][0].update(usage_value_state="observed"), False, "FAIL"),
            "leaked_usage_updated_at": (lambda s, a, i: a["buckets"][0].update(usage_updated_at=1800000001500), False, "FAIL"),
            "info_mixed_objects_error_state": (lambda s, a, i: i["objects"].update(count=25, error=None), True, "FAIL"),
            "info_mixed_usage_error_state": (lambda s, a, i: i["usage"].update(size=250, error=None), True, "FAIL"),
            "info_regressed_zero_totals": (lambda s, a, i: (i["objects"].update(count=0, error=None), i["usage"].update(size=0, error=None)), True, "FAIL"),
        }
        for name, (mutate, check_info, verdict) in cases.items():
            with self.subTest(name=name):
                snapshot_value, account_value, info_value = self.unmeasured_snapshot_payloads()
                mutate(snapshot_value, account_value, info_value)
                probe = PublicProbe(self.snapshot_estimate_client(snapshot_value, account_value, [], info_value),
                                    Mock(), Mock(), options())
                with self.assertRaises(ProbeError) as error:
                    probe.unmeasured_snapshot_estimate("bucket", check_server_info=check_info)
                self.assertEqual(error.exception.verdict, verdict, name)

    def test_unmeasured_snapshot_estimate_returns_none_when_certified_or_absent(self):
        snapshot_value, account_value, info_value = self.unmeasured_snapshot_payloads()
        for certified_row in (True, False):
            with self.subTest(certified_row=certified_row):
                snap = copy.deepcopy(snapshot_value)
                if certified_row:
                    snap["buckets_usage"]["bucket"] = {
                        "objects_count": 25, "size": 250, "usage_value_state": "certified",
                        "usage_certification": certificate(4)}
                else:
                    snap["observed_buckets"] = {}
                paths = []
                probe = PublicProbe(self.snapshot_estimate_client(snap, account_value, paths, info_value),
                                    Mock(), Mock(), options())
                self.assertIsNone(probe.unmeasured_snapshot_estimate("bucket", check_server_info=True))
                self.assertEqual(paths, ["/rustfs/admin/v5/dataUsage?view=DETAIL"])

    def test_unmeasured_snapshot_estimate_brackets_cross_request_publication_race(self):
        s1, a1, i1 = self.unmeasured_snapshot_payloads(objects=25, size=250, completed_secs=1800000001)
        s2, a2, i2 = self.unmeasured_snapshot_payloads(objects=26, size=260, completed_secs=1800000002)
        s1["scanner_cycle"], s1["scanner_epoch"] = 1, 1
        s2["scanner_cycle"], s2["scanner_epoch"] = 2, 1
        snaps = iter([s1, s2])
        accts = iter([a2, a2])
        paths = []

        def admin(path="/rustfs/admin/v5/dataUsage?view=DETAIL", endpoint_index=0):
            paths.append(path)
            if path == "/rustfs/admin/v5/dataUsage?view=DETAIL":
                return copy.deepcopy(next(snaps))
            if path == "/rustfs/admin/v5/account/usage?view=DETAIL":
                return copy.deepcopy(next(accts))
            if path == "/rustfs/admin/v5/cluster?view=DETAIL":
                return copy.deepcopy(i2)
            raise AssertionError(path)

        probe = PublicProbe(SimpleNamespace(admin=admin), Mock(), Mock(), options())
        res = probe.unmeasured_snapshot_estimate("bucket", check_server_info=True)
        self.assertEqual((res["observed"]["objects"], res["observed"]["size"]), (26, 260))
        self.assertEqual((res["account_observed"]["objects"], res["account_observed"]["size"]), (26, 260))
        self.assertEqual(paths, [
            "/rustfs/admin/v5/dataUsage?view=DETAIL",
            "/rustfs/admin/v5/account/usage?view=DETAIL",
            "/rustfs/admin/v5/dataUsage?view=DETAIL",
            "/rustfs/admin/v5/account/usage?view=DETAIL",
            "/rustfs/admin/v5/cluster?view=DETAIL",
        ])

    def test_unmeasured_snapshot_estimate_brackets_certification_between_reads(self):
        inc = str(uuid5(NAMESPACE_DNS, "bucket"))
        s_unmeasured, _a_unmeasured, _i = self._unmeasured_frame(
            "bucket", cycle=1, objects=25, size=250, completed_secs=1800000001, incarnation=inc)
        s_certified, a_certified, i_certified = self._unmeasured_frame(
            "bucket", cycle=2, objects=26, size=260, completed_secs=1800000002,
            incarnation=inc, certified=True, namespace_complete=True, info_available=True)
        snaps = iter([s_unmeasured, s_certified])
        paths = []

        def admin(path="/rustfs/admin/v5/dataUsage?view=DETAIL", endpoint_index=0):
            paths.append(path)
            if path == "/rustfs/admin/v5/dataUsage?view=DETAIL":
                return copy.deepcopy(next(snaps))
            if path == "/rustfs/admin/v5/account/usage?view=DETAIL":
                return copy.deepcopy(a_certified)
            if path == "/rustfs/admin/v5/cluster?view=DETAIL":
                return copy.deepcopy(i_certified)
            raise AssertionError(path)

        probe = PublicProbe(SimpleNamespace(admin=admin), Mock(), Mock(), options())
        self.assertIsNone(probe.unmeasured_snapshot_estimate("bucket", check_server_info=True))
        self.assertEqual(paths, [
            "/rustfs/admin/v5/dataUsage?view=DETAIL",
            "/rustfs/admin/v5/account/usage?view=DETAIL",
            "/rustfs/admin/v5/dataUsage?view=DETAIL",
        ])

    def _unmeasured_frame(self, bucket, *, cycle, epoch=1, objects=25, size=250,
                          completed_secs=1800000001, completed_nanos=500000000,
                          updated_at=None, partial=False, namespace_complete=False,
                          info_available=False, info_objects=None, info_size=None,
                          incarnation=None, progress_stage=None, certified=False):
        completed_ms = completed_secs * 1000 + completed_nanos // 1_000_000
        if updated_at is None:
            updated_at = completed_ms
        snap = {
            "snapshot_view": True,
            "scanner_cycle": cycle,
            "scanner_epoch": epoch,
            "usage_snapshot_complete": namespace_complete,
            "usage_snapshot_converged": certified and namespace_complete,
            "usage_snapshot_partial": partial,
            "buckets_usage": {},
            "observed_buckets": {},
        }
        acct_row = {"name": bucket}
        if certified:
            snap["buckets_usage"][bucket] = {
                "objects_count": objects,
                "size": size,
                "bucket_incarnation": incarnation,
                "usage_value_state": "certified",
                "usage_certification": {
                    "epoch": epoch, "cycle": cycle,
                    "certified_at": {"secs_since_epoch": completed_secs, "nanos_since_epoch": completed_nanos},
                },
            }
            acct_row.update(objects=objects, size=size, usage_value_state="certified",
                            usage_updated_at=completed_ms, initial_scan=False)
        else:
            observed_entry = {
                "objects": objects,
                "size": size,
                "completed_at": {"secs_since_epoch": completed_secs, "nanos_since_epoch": completed_nanos},
            }
            if incarnation is not None:
                observed_entry["bucket_incarnation"] = incarnation
                acct_row["bucket_incarnation"] = incarnation
            snap["observed_buckets"][bucket] = observed_entry
            acct_row["observed_usage"] = {"objects": objects, "size": size, "completed_at": completed_ms}
            if partial or progress_stage is not None:
                stage = progress_stage or ("scanning" if partial else "completed")
                acct_row["initial_scan"] = stage != "completed"
                acct_row["scan_progress"] = {
                    "stage": stage,
                    "updated_at": updated_at,
                    "objects": max(0, objects // 5) if stage != "completed" else objects,
                    "size": max(0, size // 5) if stage != "completed" else size,
                    "sources_observed": 1 if stage != "completed" else 2,
                    "sources_total": 2,
                    "partial": stage != "completed",
                    "converged": stage == "completed",
                }
            else:
                acct_row["initial_scan"] = False
        acct = {"buckets": [acct_row]}
        if info_available:
            info = {
                "objects": {"count": objects if info_objects is None else info_objects, "error": None},
                "usage": {"size": size if info_size is None else info_size, "error": None},
            }
        else:
            info = {
                "objects": {"count": 0, "error": "data usage snapshot unavailable"},
                "usage": {"size": 0, "error": "data usage snapshot unavailable"},
            }
        return snap, acct, info

    def _dispatch_usage_26(self, frame_fn, *, convergence_timeout=0.5):
        case, = select_cases("USAGE-26")
        def configure(client):
            current = {}
            calls = {"snap": 0}
            def admin(path="/rustfs/admin/v5/dataUsage?view=DETAIL", endpoint_index=0):
                bucket = next(iter(client.buckets))
                if path == "/rustfs/admin/v5/dataUsage?view=DETAIL":
                    calls["snap"] += 1
                    snap, acct, info = frame_fn(bucket, calls["snap"], client)
                    current["snap"], current["acct"], current["info"] = snap, acct, info
                    client.last_evidence = client.evidence.save("fake-admin", snap)
                    return copy.deepcopy(snap)
                if path == "/rustfs/admin/v5/account/usage?view=DETAIL":
                    client.last_evidence = client.evidence.save("fake-account", current["acct"])
                    return copy.deepcopy(current["acct"])
                if path == "/rustfs/admin/v5/cluster?view=DETAIL":
                    client.last_evidence = client.evidence.save("fake-info", current["info"])
                    return copy.deepcopy(current["info"])
                raise AssertionError(path)
            client.admin = admin
        return self.run_case(case, configure=configure, convergence_timeout=convergence_timeout)

    def test_usage_26_dispatch_longitudinal_pass_with_decrease_and_transient_info_race(self):
        def frame_fn(bucket, n, _client):
            inc = str(uuid5(NAMESPACE_DNS, bucket))
            if n == 1:
                return self._unmeasured_frame(bucket, cycle=1, objects=25, size=250,
                                              completed_secs=1800000001, incarnation=inc,
                                              partial=False, namespace_complete=False, info_available=False)
            if n == 2:
                # Distinct partial cycle retaining initial estimate with matching incarnation.
                return self._unmeasured_frame(bucket, cycle=2, objects=25, size=250,
                                              completed_secs=1800000001, updated_at=1800000002000,
                                              incarnation=inc, partial=True,
                                              namespace_complete=False, info_available=False)
            if n == 3:
                # Independently observed new completion (valid decrease from delete/ILM);
                # namespace coverage is now complete, but /info briefly races and returns unavailable.
                snap, acct, info = self._unmeasured_frame(
                    bucket, cycle=3, objects=10, size=100,
                    completed_secs=1800000003, updated_at=1800000003500,
                    incarnation=inc, partial=False, progress_stage="completed",
                    namespace_complete=True, info_available=False)
                # Also verify cross-request race: accountinfo advanced slightly past snapshot read.
                acct["buckets"][0]["observed_usage"].update(objects=11, size=110, completed_at=1800000003600)
                return snap, acct, info
            if n == 4:
                # /info recovers to error-free totals while still uncertified.
                return self._unmeasured_frame(bucket, cycle=4, objects=10, size=100,
                                              completed_secs=1800000004, updated_at=1800000004500,
                                              incarnation=inc, partial=False, progress_stage="completed",
                                              namespace_complete=True, info_available=True)
            # Poll 5: quiet certified tail matches accountinfo, inventory, and error-free /info.
            rows = _client.buckets[bucket]
            return self._unmeasured_frame(bucket, cycle=5,
                                          objects=len({row["Key"] for row in rows}),
                                          size=sum(len(row["payload"]) for row in rows),
                                          completed_secs=1800000005, updated_at=1800000005500,
                                          incarnation=inc, partial=False, certified=True,
                                          namespace_complete=True, info_available=True)

        result = self._dispatch_usage_26(frame_fn)
        self.assertEqual(result["verdict"], "PASS", result)
        self.assertEqual(result["cleanup_status"], "PASS")
        assertion_path, = (self.directory / "evidence" / "scanner.usage-26-unmeasured-snapshot-estimate").glob("*-assertion.json")
        payload = json.loads(assertion_path.read_text())
        self.assertEqual(payload["initial_estimate"]["observed"]["objects"], 25)
        self.assertEqual(payload["retained_partial"]["scanner_cycle"], 2)
        self.assertEqual(payload["next_completed"]["observed"]["objects"], 10)
        self.assertEqual(payload["certified_tail"]["scanner_cycle"], 5)
        self.assertEqual(payload["complete_info_sample"]["kind"], "certified")

    def test_usage_26_dispatch_rejects_backwards_timestamp_after_newer_completion(self):
        def frame_fn(bucket, n, _client):
            inc = str(uuid5(NAMESPACE_DNS, bucket))
            if n == 1:
                return self._unmeasured_frame(bucket, cycle=1, objects=25, size=250,
                                              completed_secs=1800000001, incarnation=inc,
                                              partial=False, namespace_complete=False, info_available=False)
            if n == 2:
                return self._unmeasured_frame(bucket, cycle=2, objects=25, size=250,
                                              completed_secs=1800000001, updated_at=1800000002000,
                                              incarnation=inc, partial=True,
                                              namespace_complete=False, info_available=False)
            if n == 3:
                return self._unmeasured_frame(bucket, cycle=3, objects=26, size=260,
                                              completed_secs=1800000005, updated_at=1800000005500,
                                              incarnation=inc, partial=False, progress_stage="completed",
                                              namespace_complete=False, info_available=False)
            # Poll 4: partial sample at t2 (t1 < t2 < t3) must fail against last_unmeasured (t3).
            return self._unmeasured_frame(bucket, cycle=4, objects=26, size=260,
                                          completed_secs=1800000003, updated_at=1800000006000,
                                          incarnation=inc, partial=True,
                                          namespace_complete=False, info_available=False)

        result = self._dispatch_usage_26(frame_fn, convergence_timeout=0.5)
        self.assertEqual(result["verdict"], "FAIL", result)
        self.assertIn("completion time moved backwards", result["reason"])
        self.assertEqual(result["cleanup_status"], "PASS")

    def test_usage_26_dispatch_blocks_when_measured_row_never_appears(self):
        def frame_fn(bucket, n, _client):
            inc = str(uuid5(NAMESPACE_DNS, bucket))
            if n == 1:
                return self._unmeasured_frame(bucket, cycle=1, objects=25, size=250,
                                              completed_secs=1800000001, incarnation=inc,
                                              partial=False, namespace_complete=False, info_available=False)
            if n == 2:
                return self._unmeasured_frame(bucket, cycle=2, objects=25, size=250,
                                              completed_secs=1800000001, updated_at=1800000002000,
                                              incarnation=inc, partial=True,
                                              namespace_complete=False, info_available=False)
            snap, acct, info = self._unmeasured_frame(
                bucket, cycle=n, objects=26, size=260,
                completed_secs=1800000003 + n, updated_at=1800000003500 + n * 1000,
                incarnation=inc, partial=False, progress_stage="completed",
                namespace_complete=True, info_available=True)
            snap["unmeasured_buckets"] = []
            snap["usage_snapshot_pending_buckets"] = []
            return snap, acct, info

        result = self._dispatch_usage_26(frame_fn, convergence_timeout=0.5)
        self.assertEqual(result["verdict"], "BLOCKED", result)
        self.assertIn("No quiet certified measured row", result["reason"])
        self.assertEqual(result["cleanup_status"], "PASS")

    def test_usage_26_dispatch_fails_if_certified_tail_regresses_before_info_recovers(self):
        for regression, expected in (
            ("inventory_mismatch", "did not match independent S3 inventory"),
            ("account_skew", "never matched datausageinfo before deadline"),
        ):
            with self.subTest(regression=regression):
                def frame_fn(bucket, n, client, regression=regression):
                    inc = str(uuid5(NAMESPACE_DNS, bucket))
                    if n == 1:
                        return self._unmeasured_frame(bucket, cycle=1, objects=25, size=250,
                                                      completed_secs=1800000001, incarnation=inc,
                                                      namespace_complete=False, info_available=False)
                    if n == 2:
                        return self._unmeasured_frame(bucket, cycle=2, objects=25, size=250,
                                                      completed_secs=1800000001, updated_at=1800000002000,
                                                      incarnation=inc, partial=True,
                                                      namespace_complete=False, info_available=False)
                    rows = client.buckets[bucket]
                    count = len({row["Key"] for row in rows})
                    size = sum(len(row["payload"]) for row in rows)
                    if n == 3:
                        # Matched certified pair while /info is still unavailable.
                        return self._unmeasured_frame(
                            bucket, cycle=3, objects=count, size=size,
                            completed_secs=1800000030, updated_at=1800000030500,
                            incarnation=inc, partial=False, certified=True,
                            namespace_complete=False, info_available=False)
                    if regression == "inventory_mismatch":
                        return self._unmeasured_frame(
                            bucket, cycle=n, objects=count, size=size + 1,
                            completed_secs=1800000030 + n, updated_at=1800000030500 + n * 1000,
                            incarnation=inc, partial=False, certified=True,
                            namespace_complete=True, info_available=True)
                    snap, acct, info = self._unmeasured_frame(
                        bucket, cycle=n, objects=count, size=size,
                        completed_secs=1800000030 + n, updated_at=1800000030500 + n * 1000,
                        incarnation=inc, partial=False, certified=True,
                        namespace_complete=True, info_available=True)
                    acct["buckets"][0].update(
                        objects=count + 1, size=size + 100,
                        usage_updated_at=acct["buckets"][0]["usage_updated_at"] + 1000)
                    return snap, acct, info

                result = self._dispatch_usage_26(frame_fn, convergence_timeout=0.5)
                self.assertEqual(result["verdict"], "FAIL", result)
                self.assertIn(expected, result["reason"])
                self.assertEqual(result["cleanup_status"], "PASS")

    def test_usage_26_dispatch_returns_blocked_when_required_window_is_missing(self):
        # No uncertified observation ever appears.
        empty = self._dispatch_usage_26(
            lambda b, n, _c: ({
                "snapshot_view": True, "scanner_cycle": n, "scanner_epoch": 1,
                "usage_snapshot_complete": False, "usage_snapshot_converged": False,
                "buckets_usage": {}, "observed_buckets": {},
            }, {"buckets": []}, {}),
            convergence_timeout=0.02,
        )
        self.assertEqual(empty["verdict"], "BLOCKED", empty)
        self.assertIn("No uncertified full-source snapshot estimate", empty["reason"])

        # Bucket certifies before any uncertified estimate is observed.
        certified_first = self._dispatch_usage_26(
            lambda b, n, _c: self._unmeasured_frame(
                b, cycle=n, objects=4, size=4096, certified=True,
                namespace_complete=True, info_available=True),
            convergence_timeout=0.05,
        )
        self.assertEqual(certified_first["verdict"], "BLOCKED", certified_first)
        self.assertIn("No uncertified full-source snapshot estimate", certified_first["reason"])

        # Bucket exposes an initial uncertified estimate and then certifies directly
        # without an intervening partial cycle while /info is healthy -> BLOCKED (not false FAIL).
        def certified_without_partial(bucket, n, client):
            inc = str(uuid5(NAMESPACE_DNS, bucket))
            rows = client.buckets[bucket]
            count = len({row["Key"] for row in rows})
            size = sum(len(row["payload"]) for row in rows)
            if n == 1:
                return self._unmeasured_frame(
                    bucket, cycle=1, objects=count, size=size,
                    completed_secs=1800000001, incarnation=inc,
                    partial=False, certified=False,
                    namespace_complete=False, info_available=False)
            return self._unmeasured_frame(
                bucket, cycle=n, objects=count, size=size,
                completed_secs=1800000001 + n, updated_at=1800000001500 + n * 1000,
                incarnation=inc, partial=False, certified=True,
                namespace_complete=True, info_available=True)

        no_partial = self._dispatch_usage_26(certified_without_partial, convergence_timeout=0.2)
        self.assertEqual(no_partial["verdict"], "BLOCKED", no_partial)
        self.assertIn("No later distinct partial cycle", no_partial["reason"])

        # Control: if /info genuinely stays unavailable after direct certification without a partial
        # cycle, USAGE-26 must still report FAIL rather than masking the broken /info route as BLOCKED.
        def certified_without_partial_broken_info(bucket, n, client):
            inc = str(uuid5(NAMESPACE_DNS, bucket))
            rows = client.buckets[bucket]
            count = len({row["Key"] for row in rows})
            size = sum(len(row["payload"]) for row in rows)
            if n == 1:
                return self._unmeasured_frame(
                    bucket, cycle=1, objects=count, size=size,
                    completed_secs=1800000001, incarnation=inc,
                    partial=False, certified=False,
                    namespace_complete=False, info_available=False)
            return self._unmeasured_frame(
                bucket, cycle=n, objects=count, size=size,
                completed_secs=1800000001 + n, updated_at=1800000001500 + n * 1000,
                incarnation=inc, partial=False, certified=True,
                namespace_complete=True, info_available=False)

        no_partial_bad_info = self._dispatch_usage_26(certified_without_partial_broken_info, convergence_timeout=0.08)
        self.assertEqual(no_partial_bad_info["verdict"], "FAIL", no_partial_bad_info)
        self.assertIn("Server info remained unavailable", no_partial_bad_info["reason"])

        # Missing snapshot_view stays UNSUPPORTED.
        unsupported = self._dispatch_usage_26(
            lambda b, n, _c: ({"scanner_cycle": n, "buckets_usage": {}}, {"buckets": []}, {}),
            convergence_timeout=0.02,
        )
        self.assertEqual(unsupported["verdict"], "UNSUPPORTED", unsupported)

    def test_usage_26_dispatch_fails_when_account_observation_disappears_or_api_is_bad(self):
        def missing_account_obs(bucket, _n, _c):
            snap, acct, info = self._unmeasured_frame(bucket, cycle=1, objects=4, size=4096)
            acct["buckets"][0].pop("observed_usage")
            return snap, acct, info

        def bad_info(bucket, _n, _c):
            snap, acct, _info = self._unmeasured_frame(bucket, cycle=1, objects=4, size=4096)
            return snap, acct, {"objects": {"count": 4, "error": "boom"}, "usage": {"size": 4096, "error": "boom"}}

        def leaked_measured_row(bucket, _n, _c):
            snap, acct, info = self._unmeasured_frame(bucket, cycle=1, objects=4, size=4096)
            snap["buckets_usage"][bucket] = {
                "objects_count": 4, "size": 4096, "usage_value_state": "observed", "usage_certification": None}
            return snap, acct, info

        for name, frame_fn, snippet in (
            ("missing_account_observed_usage", missing_account_obs, "dropped observed_usage"),
            ("bad_server_info", bad_info, "unexpected error state"),
            ("leaked_measured_row", leaked_measured_row, "uncertified measured row"),
        ):
            with self.subTest(name=name):
                result = self._dispatch_usage_26(frame_fn, convergence_timeout=0.5)
                self.assertEqual(result["verdict"], "FAIL", result)
                self.assertIn(snippet, result["reason"])
                self.assertEqual(result["cleanup_status"], "PASS")

    def test_usage_26_dispatch_fails_on_dropped_or_regressed_estimate_after_partial_reset(self):
        mutations = (
            ("drop_observed_bucket", "dropped its retained snapshot estimate",
             lambda b, inc: ({"snapshot_view": True, "scanner_cycle": 2, "scanner_epoch": 1,
                              "usage_snapshot_complete": False, "usage_snapshot_converged": False,
                              "usage_snapshot_partial": True, "buckets_usage": {}, "observed_buckets": {}},
                             {"buckets": []}, {})),
            ("drop_account_observed_usage", "dropped observed_usage",
             lambda b, inc: (lambda s, a, i: (a["buckets"][0].pop("observed_usage"), (s, a, i))[1])(
                 *self._unmeasured_frame(b, cycle=2, objects=25, size=250, completed_secs=1800000001,
                                        updated_at=1800000002000, incarnation=inc, partial=True))),
            ("regress_account_same_timestamp", "diverged from stable dataUsage observation",
             lambda b, inc: (lambda s, a, i: (a["buckets"][0]["observed_usage"].update(objects=5, size=50), (s, a, i))[1])(
                 *self._unmeasured_frame(b, cycle=2, objects=25, size=250, completed_secs=1800000001,
                                        updated_at=1800000002000, incarnation=inc, partial=True))),
            ("regress_account_bumped_timestamp", "diverged from stable dataUsage observation",
             lambda b, inc: (lambda s, a, i: (a["buckets"][0]["observed_usage"].update(
                 objects=5, size=50, completed_at=1800000002000), (s, a, i))[1])(
                 *self._unmeasured_frame(b, cycle=2, objects=25, size=250, completed_secs=1800000001,
                                        updated_at=1800000002000, incarnation=inc, partial=True))),
            ("regress_observed_bucket", "Observed bucket estimate regressed during a partial cycle",
             lambda b, inc: self._unmeasured_frame(b, cycle=2, objects=5, size=50, completed_secs=1800000001,
                                                   updated_at=1800000002000, incarnation=inc, partial=True)),
            ("regress_observed_bucket_bumped_timestamp", "Observed bucket estimate regressed during a partial cycle",
             lambda b, inc: self._unmeasured_frame(b, cycle=2, objects=5, size=50, completed_secs=1800000002,
                                                   updated_at=1800000002000, incarnation=inc, partial=True)),
            ("completed_at_backwards", "completion time moved backwards",
             lambda b, inc: self._unmeasured_frame(b, cycle=2, objects=25, size=250, completed_secs=1800000000,
                                                   updated_at=1800000002000, incarnation=inc, partial=True)),
            ("incarnation_changed", "incarnation changed or disappeared",
             lambda b, inc: self._unmeasured_frame(b, cycle=2, objects=25, size=250, completed_secs=1800000001,
                                                   updated_at=1800000002000,
                                                   incarnation=str(uuid5(NAMESPACE_DNS, b + "-other")), partial=True)),
        )
        for name, expected, build_second in mutations:
            with self.subTest(name=name):
                def frame_fn(bucket, n, _c, build_second=build_second):
                    inc = str(uuid5(NAMESPACE_DNS, bucket))
                    if n == 1:
                        return self._unmeasured_frame(bucket, cycle=1, objects=25, size=250,
                                                      completed_secs=1800000001, incarnation=inc)
                    return build_second(bucket, inc)

                result = self._dispatch_usage_26(frame_fn, convergence_timeout=0.5)
                self.assertEqual(result["verdict"], "FAIL", result)
                self.assertIn(expected, result["reason"], name)

    def test_usage_26_dispatch_fails_when_server_info_stays_unavailable_after_complete_coverage(self):
        for certified_tail in (False, True):
            with self.subTest(certified_tail=certified_tail):
                def frame_fn(bucket, n, _c, certified_tail=certified_tail):
                    inc = str(uuid5(NAMESPACE_DNS, bucket))
                    if n == 1:
                        return self._unmeasured_frame(bucket, cycle=1, objects=25, size=250,
                                                      completed_secs=1800000001, incarnation=inc,
                                                      namespace_complete=False, info_available=False)
                    if n == 2:
                        return self._unmeasured_frame(bucket, cycle=2, objects=25, size=250,
                                                      completed_secs=1800000001, updated_at=1800000002000,
                                                      incarnation=inc, partial=True,
                                                      namespace_complete=False, info_available=False)
                    if certified_tail:
                        rows = _c.buckets[bucket]
                        objects, size = len({row["Key"] for row in rows}), sum(len(row["payload"]) for row in rows)
                    else:
                        objects, size = 26, 260
                    return self._unmeasured_frame(bucket, cycle=2 + n, objects=objects, size=size,
                                                  completed_secs=1800000003 + n, updated_at=1800000003500 + n * 1000,
                                                  incarnation=inc, partial=False,
                                                  progress_stage=None if certified_tail else "completed",
                                                  certified=certified_tail,
                                                  namespace_complete=True, info_available=False)

                result = self._dispatch_usage_26(frame_fn, convergence_timeout=0.5)
                self.assertEqual(result["verdict"], "FAIL", result)
                self.assertIn("remained unavailable after namespace coverage became complete", result["reason"])
                self.assertEqual(result["cleanup_status"], "PASS")

    def test_usage_26_dispatch_handles_same_cycle_progress_reset_and_unmeasured_pending_info_gate(self):
        def frame_fn(bucket, n, _c):
            inc = str(uuid5(NAMESPACE_DNS, bucket))
            if n == 1:
                snap, acct, info = self._unmeasured_frame(
                    bucket, cycle=0, objects=109, size=117505,
                    completed_secs=1800000001, updated_at=1800000001500,
                    incarnation=inc, partial=False, progress_stage="completed",
                    namespace_complete=True, info_available=False)
                snap["unmeasured_buckets"] = [bucket]
                snap["usage_snapshot_pending_buckets"] = [bucket]
                return snap, acct, info
            if n == 2:
                # Same persisted scanner_cycle (0) while live scan_progress resets to scanning
                # with a newer updated_at and retains observed_buckets/observed_usage.
                snap, acct, info = self._unmeasured_frame(
                    bucket, cycle=0, objects=109, size=117505,
                    completed_secs=1800000001, updated_at=1800000012000,
                    incarnation=inc, partial=False, progress_stage="scanning",
                    namespace_complete=True, info_available=False)
                snap["unmeasured_buckets"] = [bucket]
                snap["usage_snapshot_pending_buckets"] = [bucket]
                return snap, acct, info
            if n == 3:
                snap, acct, info = self._unmeasured_frame(
                    bucket, cycle=0, objects=120, size=130020,
                    completed_secs=1800000020, updated_at=1800000020500,
                    incarnation=inc, partial=False, progress_stage="completed",
                    namespace_complete=True, info_available=False)
                snap["unmeasured_buckets"] = [bucket]
                snap["usage_snapshot_pending_buckets"] = [bucket]
                return snap, acct, info
            # After writes pause, bucket certifies and leaves unmeasured/pending buckets; /info is error-free.
            rows = _c.buckets[bucket]
            snap, acct, info = self._unmeasured_frame(
                bucket, cycle=2,
                objects=len({row["Key"] for row in rows}),
                size=sum(len(row["payload"]) for row in rows),
                completed_secs=1800000030, updated_at=1800000030500,
                incarnation=inc, partial=False, certified=True,
                namespace_complete=True, info_available=True)
            snap["unmeasured_buckets"] = []
            snap["usage_snapshot_pending_buckets"] = []
            return snap, acct, info

        result = self._dispatch_usage_26(frame_fn, convergence_timeout=0.5)
        self.assertEqual(result["verdict"], "PASS", result)
        self.assertEqual(result["cleanup_status"], "PASS")
        assertion_path, = (self.directory / "evidence" / "scanner.usage-26-unmeasured-snapshot-estimate").glob("*-assertion.json")
        payload = json.loads(assertion_path.read_text())
        self.assertEqual(payload["writes"], 3)
        self.assertEqual(payload["retained_partial"]["account_progress"]["stage"], "scanning")
        self.assertEqual(payload["next_completed"]["kind"], "unmeasured")
        self.assertEqual(payload["certified_tail"]["account"]["initial_scan"], False)
        self.assertEqual(payload["certified_tail"]["expected_inventory"], {"count": 3, "size": 10342})
        self.assertEqual(payload["complete_info_sample"]["kind"], "certified")

    def test_usage_26_dispatch_fails_on_missing_or_invalid_certified_accountinfo(self):
        mutations = (
            ("missing_account_row", "did not return one bucket entry",
             lambda s, a, i, b, inc: a["buckets"].clear()),
            ("stale_initial_scan", "marked as an initial scan",
             lambda s, a, i, b, inc: a["buckets"][0].update(initial_scan=True)),
            ("wrong_provenance", "lost its provenance",
             lambda s, a, i, b, inc: a["buckets"][0].update(usage_value_state="observed")),
            ("wrong_objects", "changed certified bucket totals",
             lambda s, a, i, b, inc: a["buckets"][0].update(objects=99)),
            ("wrong_size", "changed certified bucket totals",
             lambda s, a, i, b, inc: a["buckets"][0].update(size=1)),
            ("missing_cert_time", "lost its certificate time",
             lambda s, a, i, b, inc: a["buckets"][0].update(usage_updated_at=0)),
            ("cert_time_backwards", "certificate timestamp moved backwards",
             lambda s, a, i, b, inc: a["buckets"][0].update(usage_updated_at=a["buckets"][0]["usage_updated_at"] - 1)),
            ("permanent_cert_time_skew", "never matched datausageinfo before deadline",
             lambda s, a, i, b, inc: a["buckets"][0].update(
                 usage_updated_at=a["buckets"][0]["usage_updated_at"] + 1000, objects=99, size=99999)),
            ("incarnation_mismatch", "Bucket incarnation mismatched",
             lambda s, a, i, b, inc: a["buckets"][0].update(
                 bucket_incarnation=str(uuid5(NAMESPACE_DNS, b + "-other")))),
        )
        for name, expected, mutate in mutations:
            with self.subTest(name=name):
                def frame_fn(bucket, n, client, mutate=mutate):
                    inc = str(uuid5(NAMESPACE_DNS, bucket))
                    if n == 1:
                        return self._unmeasured_frame(bucket, cycle=1, objects=25, size=250,
                                                      completed_secs=1800000001, incarnation=inc,
                                                      namespace_complete=False, info_available=False)
                    if n == 2:
                        return self._unmeasured_frame(bucket, cycle=2, objects=25, size=250,
                                                      completed_secs=1800000001, updated_at=1800000002000,
                                                      incarnation=inc, partial=True,
                                                      namespace_complete=False, info_available=False)
                    rows = client.buckets[bucket]
                    snap, acct, info = self._unmeasured_frame(
                        bucket, cycle=2 + n,
                        objects=len({row["Key"] for row in rows}),
                        size=sum(len(row["payload"]) for row in rows),
                        completed_secs=1800000030, updated_at=1800000030500,
                        incarnation=inc, partial=False, certified=True,
                        namespace_complete=True, info_available=True)
                    mutate(snap, acct, info, bucket, inc)
                    return snap, acct, info

                result = self._dispatch_usage_26(frame_fn, convergence_timeout=0.5)
                self.assertEqual(result["verdict"], "FAIL", result)
                self.assertIn(expected, result["reason"], name)
                self.assertEqual(result["cleanup_status"], "PASS")

    def test_usage_26_dispatch_fails_on_consistent_but_wrong_certified_totals(self):
        for delta_count, delta_size in ((1, 0), (0, -1)):
            with self.subTest(delta_count=delta_count, delta_size=delta_size):
                def frame_fn(bucket, n, client, delta_count=delta_count, delta_size=delta_size):
                    inc = str(uuid5(NAMESPACE_DNS, bucket))
                    if n == 1:
                        return self._unmeasured_frame(bucket, cycle=1, objects=25, size=250,
                                                      completed_secs=1800000001, incarnation=inc,
                                                      namespace_complete=False, info_available=False)
                    if n == 2:
                        return self._unmeasured_frame(bucket, cycle=2, objects=25, size=250,
                                                      completed_secs=1800000001, updated_at=1800000002000,
                                                      incarnation=inc, partial=True,
                                                      namespace_complete=False, info_available=False)
                    rows = client.buckets[bucket]
                    return self._unmeasured_frame(
                        bucket, cycle=2 + n,
                        objects=len({row["Key"] for row in rows}) + delta_count,
                        size=sum(len(row["payload"]) for row in rows) + delta_size,
                        completed_secs=1800000030, updated_at=1800000030500,
                        incarnation=inc, partial=False, certified=True,
                        namespace_complete=True, info_available=True)

                result = self._dispatch_usage_26(frame_fn, convergence_timeout=0.5)
                self.assertEqual(result["verdict"], "FAIL", result)
                self.assertIn("did not match independent S3 inventory", result["reason"])
                self.assertEqual(result["cleanup_status"], "PASS")

    def test_usage_26_dispatch_retries_certified_account_timestamp_skew_until_match(self):
        def frame_fn(bucket, n, client):
            inc = str(uuid5(NAMESPACE_DNS, bucket))
            if n == 1:
                return self._unmeasured_frame(bucket, cycle=1, objects=25, size=250,
                                              completed_secs=1800000001, incarnation=inc,
                                              namespace_complete=False, info_available=False)
            if n == 2:
                return self._unmeasured_frame(bucket, cycle=2, objects=25, size=250,
                                              completed_secs=1800000001, updated_at=1800000002000,
                                              incarnation=inc, partial=True,
                                              namespace_complete=False, info_available=False)
            rows = client.buckets[bucket]
            count = len({row["Key"] for row in rows})
            size = sum(len(row["payload"]) for row in rows)
            if n == 3:
                # Cross-request race: accountinfo already moved to a newer certificate timestamp/counters.
                snap, acct, info = self._unmeasured_frame(
                    bucket, cycle=3, objects=count, size=size,
                    completed_secs=1800000030, updated_at=1800000030500,
                    incarnation=inc, partial=False, certified=True,
                    namespace_complete=True, info_available=True)
                acct["buckets"][0].update(
                    objects=count + 1, size=size + 512,
                    usage_updated_at=acct["buckets"][0]["usage_updated_at"] + 1000)
                return snap, acct, info
            if n == 4:
                # Stale pre-pause certified totals consistent between datausageinfo and accountinfo.
                return self._unmeasured_frame(
                    bucket, cycle=4, objects=count, size=size + 1,
                    completed_secs=1800000031, updated_at=1800000031500,
                    incarnation=inc, partial=False, certified=True,
                    namespace_complete=True, info_available=True)
            # Poll 5: datausageinfo, accountinfo, /info, and independent inventory all match.
            return self._unmeasured_frame(
                bucket, cycle=5, objects=count, size=size,
                completed_secs=1800000032, updated_at=1800000032500,
                incarnation=inc, partial=False, certified=True,
                namespace_complete=True, info_available=True)

        result = self._dispatch_usage_26(frame_fn, convergence_timeout=0.5)
        self.assertEqual(result["verdict"], "PASS", result)
        self.assertEqual(result["cleanup_status"], "PASS")
        assertion_path, = (self.directory / "evidence" / "scanner.usage-26-unmeasured-snapshot-estimate").glob("*-assertion.json")
        payload = json.loads(assertion_path.read_text())
        self.assertEqual(payload["certified_tail"]["scanner_cycle"], 5)
        self.assertEqual(payload["certified_tail"]["account"]["usage_updated_at"],
                         payload["certified_tail"]["certificate_ms"])
        self.assertEqual((payload["certified_tail"]["account"]["objects"],
                          payload["certified_tail"]["account"]["size"]),
                         (payload["expected_inventory"]["count"],
                          payload["expected_inventory"]["size"]))

    @staticmethod
    def snapshot_estimate_payloads():
        snapshot_value = snapshot(
            {"objects_count": 10, "size": 100, "usage_value_state": "carried",
             "usage_certification": certificate(3)},
            snapshot_view=True,
            observed_buckets={"bucket": {
                "objects": 25, "size": 250,
                "completed_at": {"secs_since_epoch": 1800000001, "nanos_since_epoch": 500000000}}})
        account_value = {"buckets": [{
            "name": "bucket", "objects": 10, "size": 100, "usage_value_state": "carried",
            "usage_updated_at": 1800000000000, "initial_scan": False,
            "scan_progress": {"stage": "completed", "updated_at": 1800000001500,
                              "objects": 25, "size": 250, "sources_observed": 2, "sources_total": 2,
                              "partial": False, "converged": True}}]}
        return snapshot_value, account_value

    def test_snapshot_estimate_validates_separate_estimate_and_preserved_certification(self):
        snapshot_value, account_value = self.snapshot_estimate_payloads()
        paths = []
        probe = PublicProbe(self.snapshot_estimate_client(snapshot_value, account_value, paths),
                            Mock(), Mock(), options())
        result = probe.snapshot_estimate("bucket")
        self.assertEqual(result["observed"], {"objects": 25, "size": 250, "completed_at_ms": 1800000001500})
        self.assertEqual(result["row"]["state"], "carried")
        self.assertEqual(result["row"]["count"], 10)
        self.assertEqual(result["account_progress"]["stage"], "completed")
        self.assertEqual(paths, ["/rustfs/admin/v5/dataUsage?view=DETAIL",
                                 "/rustfs/admin/v5/account/usage?view=DETAIL"])

    def test_snapshot_estimate_requires_completed_consistent_account_progress(self):
        cases = {
            "missing_snapshot_view": (lambda s, a: s.pop("snapshot_view"), None, "UNSUPPORTED"),
            "disabled_snapshot_view": (lambda s, a: s.update(snapshot_view=False), None, "FAIL"),
            "malformed_observed_map": (lambda s, a: s.update(observed_buckets=[]), None, "FAIL"),
            "malformed_objects": (lambda s, a: s["observed_buckets"]["bucket"].update(objects=True), None, "FAIL"),
            "negative_size": (lambda s, a: s["observed_buckets"]["bucket"].update(size=-1), None, "FAIL"),
            "bad_time": (lambda s, a: s["observed_buckets"]["bucket"].update(
                completed_at={"secs_since_epoch": 1, "nanos_since_epoch": 10**9}), None, "FAIL"),
            "zero_time": (lambda s, a: s["observed_buckets"]["bucket"].update(
                completed_at={"secs_since_epoch": 0, "nanos_since_epoch": 0}), None, "FAIL"),
            "observed_row": (lambda s, a: s["buckets_usage"]["bucket"].update(
                usage_value_state="observed", usage_certification=None), None, "FAIL"),
            "wrong_stage": (lambda s, a: a["buckets"][0]["scan_progress"].update(stage="scanning"), None, "FAIL"),
            "partial_progress": (lambda s, a: a["buckets"][0]["scan_progress"].update(partial=True), None, "FAIL"),
            "unconverged_progress": (lambda s, a: a["buckets"][0]["scan_progress"].update(converged=False), None, "FAIL"),
            "incomplete_sources": (lambda s, a: a["buckets"][0]["scan_progress"].update(sources_observed=1), None, "FAIL"),
            "zero_sources": (lambda s, a: a["buckets"][0]["scan_progress"].update(
                sources_observed=0, sources_total=0), None, "FAIL"),
            "zero_progress_time": (lambda s, a: a["buckets"][0]["scan_progress"].update(updated_at=0), None, "FAIL"),
            "non_integer_progress_time": (lambda s, a: a["buckets"][0]["scan_progress"].update(updated_at="1"), None, "FAIL"),
            "non_integer_progress_counters": (lambda s, a: a["buckets"][0]["scan_progress"].update(objects=True), None, "FAIL"),
            "initial_scan_flag": (lambda s, a: a["buckets"][0].update(initial_scan=True), None, "FAIL"),
            "replaced_objects": (lambda s, a: a["buckets"][0].update(objects=25), None, "FAIL"),
            "replaced_size": (lambda s, a: a["buckets"][0].update(size=250), None, "FAIL"),
            "unknown_state": (lambda s, a: a["buckets"][0].update(usage_value_state="observed"), None, "FAIL"),
            "zero_requested_time": (lambda s, a: a["buckets"][0].update(usage_updated_at=0), None, "FAIL"),
            "missing_buckets": (lambda s, a: a.pop("buckets"), None, "FAIL"),
            "duplicate_bucket": (lambda s, a: a["buckets"].append(copy.deepcopy(a["buckets"][0])), None, "FAIL"),
        }
        for name, (mutate, _, verdict) in cases.items():
            with self.subTest(name=name):
                snapshot_value, account_value = self.snapshot_estimate_payloads()
                mutate(snapshot_value, account_value)
                paths = []
                probe = PublicProbe(self.snapshot_estimate_client(snapshot_value, account_value, paths),
                                    Mock(), Mock(), options())
                with self.assertRaises(ProbeError) as error:
                    probe.snapshot_estimate("bucket")
                self.assertEqual(error.exception.verdict, verdict, name)

    def test_snapshot_estimate_tolerates_a_publication_between_admin_reads(self):
        snapshot_value, account_value = self.snapshot_estimate_payloads()
        account_value["buckets"][0].update(
            objects=11, size=110, usage_updated_at=1800000002000,
            scan_progress={"stage": "completed", "updated_at": 1800000002500,
                           "objects": 26, "size": 260, "sources_observed": 2, "sources_total": 2,
                           "partial": False, "converged": True})
        paths = []
        probe = PublicProbe(self.snapshot_estimate_client(snapshot_value, account_value, paths),
                            Mock(), Mock(), options())
        result = probe.snapshot_estimate("bucket")
        self.assertEqual(result["observed"], {"objects": 25, "size": 250, "completed_at_ms": 1800000001500})
        self.assertEqual(result["account_progress"]["updated_at"], 1800000002500)

    def test_snapshot_estimate_allows_carried_to_certified_transition_and_requires_monotonic_times(self):
        snapshot_value, account_value = self.snapshot_estimate_payloads()
        account_value["buckets"][0].update(
            objects=12, size=120, usage_value_state="certified", usage_updated_at=1800000002000)
        account_value["buckets"][0].pop("scan_progress")
        paths = []
        probe = PublicProbe(self.snapshot_estimate_client(snapshot_value, account_value, paths),
                            Mock(), Mock(), options())
        self.assertIsNone(probe.snapshot_estimate("bucket"))
        self.assertEqual(paths, ["/rustfs/admin/v5/dataUsage?view=DETAIL",
                                 "/rustfs/admin/v5/account/usage?view=DETAIL"])

        cases = {
            "certified_transition_same_certificate": lambda s, a: a["buckets"][0].update(
                usage_value_state="certified", usage_updated_at=1800000000000, objects=12, size=120),
            "certificate_time_backwards": lambda s, a: a["buckets"][0].update(
                usage_updated_at=1799999999999),
            "progress_time_backwards": lambda s, a: a["buckets"][0]["scan_progress"].update(
                updated_at=1800000001499),
        }
        for name, mutate in cases.items():
            with self.subTest(name=name):
                snapshot_value, account_value = self.snapshot_estimate_payloads()
                if name == "certified_transition_same_certificate":
                    account_value["buckets"][0].pop("scan_progress")
                mutate(snapshot_value, account_value)
                probe = PublicProbe(self.snapshot_estimate_client(snapshot_value, account_value, []),
                                    Mock(), Mock(), options())
                with self.assertRaises(ProbeError) as error:
                    probe.snapshot_estimate("bucket")
                self.assertEqual(error.exception.verdict, "FAIL", name)

    def test_snapshot_estimate_accepts_transitions_and_frozen_minimum_completion_time(self):
        # certified -> carried with mark_carried preserving certificate time and totals.
        snapshot_value, account_value = self.snapshot_estimate_payloads()
        snapshot_value["buckets_usage"]["bucket"]["usage_value_state"] = "certified"
        account_value["buckets"][0]["usage_value_state"] = "carried"
        probe = PublicProbe(self.snapshot_estimate_client(snapshot_value, account_value, []),
                            Mock(), Mock(), options())
        result = probe.snapshot_estimate("bucket")
        self.assertEqual(result["row"]["state"], "certified")
        self.assertEqual(result["account_progress"]["stage"], "completed")

        # Same-certificate omission (baseline race, companion timeout, or
        # repopulation) is treated as no evidence rather than a false FAIL.
        account_value["buckets"][0].pop("scan_progress")
        paths = []
        probe = PublicProbe(self.snapshot_estimate_client(snapshot_value, account_value, paths),
                            Mock(), Mock(), options())
        self.assertIsNone(probe.snapshot_estimate("bucket"))
        self.assertEqual(paths, ["/rustfs/admin/v5/dataUsage?view=DETAIL",
                                 "/rustfs/admin/v5/account/usage?view=DETAIL"])
        snapshot_value, account_value = self.snapshot_estimate_payloads()
        account_value["buckets"][0].pop("scan_progress")
        probe = PublicProbe(self.snapshot_estimate_client(snapshot_value, account_value, []),
                            Mock(), Mock(), options())
        self.assertIsNone(probe.snapshot_estimate("bucket"))

        # A newer carried certificate drops the estimate without a newer observation.
        snapshot_value, account_value = self.snapshot_estimate_payloads()
        account_value["buckets"][0].update(usage_updated_at=1800000002000, objects=11, size=110)
        account_value["buckets"][0].pop("scan_progress")
        probe = PublicProbe(self.snapshot_estimate_client(snapshot_value, account_value, []),
                            Mock(), Mock(), options())
        self.assertIsNone(probe.snapshot_estimate("bucket"))

        # The minimum source completion time can stay frozen while newer counters publish.
        snapshot_value, account_value = self.snapshot_estimate_payloads()
        account_value["buckets"][0]["scan_progress"].update(objects=26, size=260)
        probe = PublicProbe(self.snapshot_estimate_client(snapshot_value, account_value, []),
                            Mock(), Mock(), options())
        result = probe.snapshot_estimate("bucket")
        self.assertEqual(result["observed"], {"objects": 25, "size": 250, "completed_at_ms": 1800000001500})
        self.assertEqual((result["account_progress"]["objects"], result["account_progress"]["size"]), (26, 260))

    def test_snapshot_estimate_requires_measured_row_and_present_estimate(self):
        snapshot_value, account_value = self.snapshot_estimate_payloads()
        for missing_row, missing_estimate in ((True, False), (False, True)):
            with self.subTest(missing_row=missing_row, missing_estimate=missing_estimate):
                value = copy.deepcopy(snapshot_value)
                if missing_row:
                    value["buckets_usage"] = {}
                if missing_estimate:
                    value["observed_buckets"] = {}
                paths = []
                probe = PublicProbe(self.snapshot_estimate_client(value, account_value, paths),
                                    Mock(), Mock(), options())
                self.assertIsNone(probe.snapshot_estimate("bucket"))
                self.assertEqual(paths, ["/rustfs/admin/v5/dataUsage?view=DETAIL"])

    def test_freshness_requires_a_separate_snapshot_estimate(self):
        fixture = Mock()
        fixture.create.return_value = "bucket"
        fixture.oracle.return_value = ({"count": 1, "size": 48}, "listed")
        probe = PublicProbe(Mock(), fixture, Mock(), options(poll_interval=0, freshness_samples=1))
        frames = iter([(8, "certified", certificate(8)), (9, "carried", certificate(8))])

        def sample(_bucket):
            cycle, state, cert = next(frames)
            probe.observed.append({"scanner_epoch": 1, "scanner_cycle": cycle})
            return {"state": state, "certificate": cert, "count": 1, "size": 48,
                    "metadata_available": True}

        with (patch.object(probe, "seed"), patch.object(probe, "wait_usage"),
              patch.object(probe, "sample", sample),
              patch.object(probe, "snapshot_estimate", return_value=None)):
            with self.assertRaisesRegex(ProbeError, "verified snapshot estimate") as error:
                probe.freshness()
        self.assertEqual(error.exception.verdict, "BLOCKED")
        self.assertFalse(probe.passed)

    def test_versioned_scenario_preserves_historical_payloads_and_marker_counts(self):
        result = self.run_case(CASES[19])
        self.assertEqual(result["verdict"], "PASS", result)
        oracles = list((self.directory / "evidence" / CASES[19].id).glob("*-independent-oracle.json"))
        expected = json.loads(oracles[0].read_text())["expected"]
        self.assertEqual((expected["count"], expected["versions"], expected["markers"]), (6, 8, 1))

    def test_blackbox_cases_wait_for_the_first_published_snapshot(self):
        def configure(client):
            original = client.admin
            initial = iter(range(2))

            def admin(*args, **kwargs):
                if next(initial, None) is None:
                    return original(*args, **kwargs)
                value = unpublished_snapshot()
                client.last_evidence = client.evidence.save("fake-admin", value)
                return value

            client.admin = admin

        for case in select_cases("blackbox"):
            with self.subTest(case=case.design_id):
                result = self.run_case(case, configure=configure, convergence_timeout=0.2)
                self.assertEqual(result["verdict"], "PASS", result)
                sample_path, = (self.directory / "evidence" / case.id).glob("*-usage-samples.json")
                samples = json.loads(sample_path.read_text())
                self.assertEqual([sample["scanner_cycle"] for sample in samples[:2]], [None, None])
                self.assertFalse(any(sample["view"]["converged"] for sample in samples[:2]))
                self.assertTrue(samples[-1]["view"]["converged"])

    def test_unpublished_usage_cannot_pass_without_convergence(self):
        def configure(client):
            client.admin = lambda **_: unpublished_snapshot()

        result = self.run_case(CASES[19], configure=configure)
        self.assertEqual(result["verdict"], "FAIL", result)
        self.assertIn("did not converge", result["reason"])
        self.assertEqual(result["cleanup_status"], "PASS")

    def test_product_error_and_cleanup_failure_cannot_pass(self):
        for attr, verdict in (("fail_put", "FAIL"), ("fail_cleanup", "INFRA_ERROR"), ("malformed", "INFRA_ERROR")):
            with self.subTest(attr=attr):
                result = self.run_case(configure=lambda client: setattr(client, attr, True))
                self.assertEqual(result["verdict"], verdict, result)
                if attr == "fail_cleanup":
                    self.assertEqual(result["cleanup_status"], "FAIL")
                    self.assertTrue(self.client.buckets)

    def test_public_probe_rejects_missing_or_stale_cycle_evidence(self):
        for mode in ("missing", "regressed"):
            def configure(client):
                original = client.admin
                calls = 0
                if mode == "regressed":
                    client.pending = True

                def admin(*args, **kwargs):
                    nonlocal calls
                    calls += 1
                    value = original(*args, **kwargs)
                    if mode == "missing":
                        value.pop("scanner_cycle", None)
                    elif calls > 1:
                        value["scanner_cycle"] = 0
                    return value

                client.admin = admin

            with self.subTest(mode=mode):
                result = self.run_case(configure=configure, convergence_timeout=0.02)
                self.assertEqual(result["verdict"], "FAIL", result)
                self.assertEqual(result["cleanup_status"], "PASS")

    def test_pending_and_observed_exact_values_are_not_converged(self):
        for attr in ("pending", "observed"):
            result = self.run_case(configure=lambda client: setattr(client, attr, True))
            self.assertEqual(result["verdict"], "FAIL")
            self.assertIn("did not converge", result["reason"])

    def test_mutation_probe_does_not_claim_internal_cycle_or_ack_evidence(self):
        result = self.run_case(CASES[2])
        self.assertEqual(result["verdict"], "BLOCKED", result)
        self.assertEqual([item["status"] for item in result["assertions"]], ["PASS", "BLOCKED", "BLOCKED"])

    def test_no_endpoint_is_blocked_without_creating_a_fixture(self):
        result = self.run_case(endpoints=[])
        self.assertEqual(result["verdict"], "BLOCKED")
        self.assertEqual(result["cleanup_status"], "PASS")

    def test_one_endpoint_cannot_prove_multiple_sources(self):
        result = self.run_case(CASES[6])
        self.assertEqual(result["verdict"], "BLOCKED")
        self.assertIn("Multiple explicit", result["reason"])

    def test_minimum_fixture_still_writes_through_every_endpoint(self):
        endpoints = [f"http://endpoint-{index}.invalid:9000" for index in range(3)]
        result = self.run_case(CASES[6], endpoints=endpoints, admin_endpoints=endpoints, objects=2)
        self.assertEqual(result["assertions"][0]["status"], "PASS", result)
        directory = self.directory / "evidence" / CASES[6].id
        acknowledged = [json.loads(line) for line in (directory / "acknowledged-requests.jsonl").read_text().splitlines()]
        puts = [row for row in acknowledged if row["operation"] == "put"]
        self.assertEqual({row["endpoint_index"] for row in puts}, {0, 1, 2})
        self.assertEqual(len(puts), 3)
        oracles = [json.loads(path.read_text()) for path in directory.glob("*-independent-oracle.json")]
        self.assertEqual({(row["endpoint_index"], row["endpoint"]) for row in oracles}, set(enumerate(endpoints)))
        requests = [json.loads(path.read_text()) for path in directory.glob("*-fake-s3.json")]
        for operation in ("list-objects-v2", "get-object"):
            self.assertEqual({row["endpoint_index"] for row in requests if row["operation"] == operation}, {0, 1, 2})

    def test_certified_and_carried_cold_values_with_exact_oracles_can_pass(self):
        for state in ("certified", "carried"):
            def configure(client):
                original = client.admin
                def admin(*args, **kwargs):
                    value = original(*args, **kwargs)
                    value["usage_snapshot_converged"] = False
                    for bucket, entry in value["buckets_usage"].items():
                        if "-cold-" in bucket:
                            entry["usage_value_state"] = state
                            entry["usage_certification"] = certificate(1)
                    return value
                client.admin = admin
            with self.subTest(state=state):
                result = self.run_case(CASES[4], configure=configure, convergence_timeout=0.1)
                self.assertEqual(result["assertions"][0]["status"], "PASS", result)
                self.assertTrue(all(row["status"] == "BLOCKED" for row in result["assertions"][1:]))

    def test_oracle_propagates_endpoint_and_markers_on_every_inventory_page(self):
        for versioned in (False, True):
            with self.subTest(versioned=versioned), tempfile.TemporaryDirectory() as directory:
                evidence = Evidence(directory)
                endpoints = [f"http://endpoint-{index}.invalid:9000" for index in range(3)]
                client = FakeClient(endpoints, endpoints, evidence)
                fixture = Fixture(client, directory, evidence)
                bucket = fixture.create("pages", versioned=versioned)
                fixture.put(bucket, "first", 11)
                fixture.put(bucket, "second", 17)
                original = client.s3
                requests = []
                def paginated(operation, *arguments, endpoint_index=0):
                    if operation not in ("list-objects-v2", "list-object-versions"):
                        return original(operation, *arguments, endpoint_index=endpoint_index)
                    requests.append((endpoint_index, list(arguments)))
                    page = original(operation, *arguments, endpoint_index=endpoint_index)
                    marker = "--key-marker" if versioned else "--continuation-token"
                    second = marker in arguments
                    field = "Versions" if versioned else "Contents"
                    page[field] = [page[field][1 if second else 0]]
                    page["IsTruncated"] = not second
                    if not second:
                        if versioned:
                            page.update(NextKeyMarker="first", NextVersionIdMarker="1")
                        else:
                            page["NextContinuationToken"] = "opaque-token"
                    return page
                with patch.object(client, "s3", side_effect=paginated):
                    for index in range(3):
                        values, _ = fixture.oracle(bucket, verify_payloads=True, endpoint_index=index)
                        self.assertEqual((values["count"], values["size"]), (2, 28))
                self.assertEqual([index for index, _ in requests], [0, 0, 1, 1, 2, 2])
                for _, arguments in requests[1::2]:
                    marker = "--key-marker" if versioned else "--continuation-token"
                    self.assertEqual(arguments[arguments.index(marker) + 1], "first" if versioned else "opaque-token")
                    if versioned:
                        self.assertEqual(arguments[arguments.index("--version-id-marker") + 1], "1")
                self.assertEqual(fixture.cleanup()[0], "PASS")

    def test_one_endpoint_with_a_different_inventory_cannot_pass(self):
        def configure(client):
            original = client.s3
            def divergent(operation, *arguments, endpoint_index=0):
                value = original(operation, *arguments, endpoint_index=endpoint_index)
                if operation == "list-objects-v2" and endpoint_index == 1:
                    value["Contents"] = value["Contents"][:-1]
                return value
            client.s3 = divergent
        endpoints = ["http://first.invalid:9000", "http://second.invalid:9000"]
        result = self.run_case(CASES[6], configure=configure, endpoints=endpoints, admin_endpoints=endpoints)
        self.assertEqual(result["assertions"][0]["status"], "FAIL", result)
        self.assertIn("Independent S3 inventory", result["reason"])
        self.assertEqual(result["cleanup_status"], "PASS")

    def test_invalid_cold_values_cannot_pass_even_with_exact_counts(self):
        for defect in ("certificate", "observed", "identity", "changed_identity", "count", "size", "pending",
                       "partial", "observational", "admin_projection", "complete", "missing_identity", "unknown"):
            def configure(client):
                original = client.admin
                calls = 0
                def admin(*args, **kwargs):
                    nonlocal calls
                    calls += 1
                    value = original(*args, **kwargs)
                    for bucket, entry in value["buckets_usage"].items():
                        if "-cold-" not in bucket:
                            continue
                        entry["usage_value_state"] = "carried"
                        if defect == "certificate":
                            entry["usage_certification"] = None
                        elif defect in ("observed", "unknown"):
                            entry["usage_value_state"] = "observed" if defect == "observed" else "future"
                            entry["usage_certification"] = None
                        elif defect == "identity":
                            entry["bucket_incarnation"] = "00000000-0000-0000-0000-000000000000"
                        elif defect == "changed_identity" and calls > 3:
                            entry["bucket_incarnation"] = str(uuid5(NAMESPACE_DNS, bucket + "-successor"))
                        elif defect == "missing_identity":
                            entry.pop("bucket_incarnation")
                        elif defect in ("count", "size"):
                            entry["objects_count" if defect == "count" else "size"] += 1
                        elif defect == "pending":
                            value.setdefault("usage_snapshot_pending_buckets", []).append(bucket)
                        elif defect == "complete":
                            value["usage_snapshot_complete"] = False
                        else:
                            value["usage_snapshot_" + defect] = True
                    return value
                client.admin = admin
            with self.subTest(defect=defect):
                result = self.run_case(CASES[4], configure=configure, convergence_timeout=0.03)
                self.assertEqual(result["assertions"][0]["status"], "UNSUPPORTED" if defect == "unknown" else "FAIL", result)
                self.assertEqual(result["cleanup_status"], "PASS", result)

    def test_malformed_usage_state_preserves_results_and_allows_the_next_case(self):
        class MalformedStateClient(FakeClient):
            def admin(self, *args, **kwargs):
                result = super().admin(*args, **kwargs)
                for entry in result["buckets_usage"].values():
                    entry["usage_value_state"] = []
                return result
        with tempfile.TemporaryDirectory() as directory:
            first = execute_case(CASES[0], directory, options(), PROVENANCE, client_factory=MalformedStateClient)
            second = execute_case(CASES[19], directory, options(), PROVENANCE, client_factory=FakeClient)
            self.assertEqual(first["verdict"], "FAIL")
            self.assertEqual([row["status"] for row in first["assertions"]], ["PASS", "FAIL", "BLOCKED"])
            self.assertEqual(first["cleanup_status"], "PASS")
            self.assertEqual(second["verdict"], "PASS")
            self.assertEqual(len(list((Path(directory) / "cases").glob("*.json"))), 2)

    def test_request_journal_appends_without_rewriting_ownership_or_prior_entries(self):
        with tempfile.TemporaryDirectory() as directory:
            evidence = Evidence(directory)
            client = FakeClient(["http://example.invalid"], [], evidence)
            fixture = Fixture(client, directory, evidence)
            bucket = fixture.create("append-only")
            ownership_path = Path(directory) / "owned-buckets.json"
            original_ownership = ownership_path.read_bytes()
            with patch.object(fixture, "persist_ownership", wraps=fixture.persist_ownership) as ownership:
                for _ in range(512):
                    fixture.put(bucket, "replaced", 1)
                    fixture.delete(bucket, "replaced")
                ownership.assert_not_called()
            self.assertEqual(ownership_path.read_bytes(), original_ownership)
            journal = fixture.journal_path.read_bytes()
            rows = [json.loads(line) for line in journal.splitlines()]
            self.assertEqual([row["sequence"] for row in rows], list(range(1, 1025)))
            self.assertEqual([row["operation"] for row in rows], ["put", "delete"] * 512)
            self.assertLess(len(journal), 1024 * 512, "journal bytes must be linear in acknowledgement count")
            fixture.put(bucket, "later", 1)
            self.assertTrue(fixture.journal_path.read_bytes().startswith(journal))
            self.assertEqual(fixture.cleanup()[0], "PASS")

    def test_cleanup_never_accepts_a_foreign_bucket(self):
        with tempfile.TemporaryDirectory() as directory:
            evidence = Evidence(directory)
            client = FakeClient(["http://example.invalid"], [], evidence)
            fixture = Fixture(client, directory, evidence)
            client.buckets["desktop"] = []
            with self.assertRaisesRegex(ProbeError, "unowned"):
                fixture.remove("desktop")
            self.assertEqual(fixture.cleanup()[0], "PASS")
            self.assertIn("desktop", client.buckets)

    def test_lost_create_response_cannot_report_cleanup_success(self):
        with tempfile.TemporaryDirectory() as directory:
            evidence = Evidence(directory)
            client = FakeClient(["http://example.invalid"], [], evidence)
            fixture = Fixture(client, directory, evidence)
            operation = client.s3
            def lose_response(*args, **kwargs):
                operation(*args, **kwargs)
                raise ProbeError("CreateBucket response was lost")
            with patch.object(client, "s3", side_effect=lose_response), self.assertRaises(ProbeError):
                fixture.create("lost-response")
            ownership = json.loads((Path(directory) / "owned-buckets.json").read_text())
            self.assertEqual(ownership["buckets"], [])
            self.assertEqual(ownership["unconfirmed_creates"], sorted(client.buckets))
            status, cleanup_path = fixture.cleanup()
            self.assertEqual(status, "FAIL")
            self.assertTrue(json.loads((Path(directory) / cleanup_path).read_text())["unconfirmed_creates"])
            self.assertTrue(client.buckets, "unconfirmed ownership cannot authorize deletion")

    def test_inventory_follows_pages_and_rejects_repeated_continuations(self):
        with tempfile.TemporaryDirectory() as directory:
            evidence = Evidence(directory)
            client = FakeClient(["http://example.invalid"], [], evidence)
            fixture = Fixture(client, directory, evidence)
            bucket = fixture.create("pages")
            pages = [{"Contents": [{"Key": "first", "Size": 1}], "IsTruncated": True,
                      "NextContinuationToken": "page-two"},
                     {"Contents": [{"Key": "second", "Size": 2}], "IsTruncated": False}]
            with patch.object(client, "s3", side_effect=pages) as request:
                self.assertEqual(fixture.inventory(bucket), [{"key": "first", "size": 1}, {"key": "second", "size": 2}])
            self.assertEqual(request.call_args_list[1].args[-2:], ("--continuation-token", "page-two"))
            with patch.object(client, "s3", return_value=pages[0]), self.assertRaisesRegex(ProbeError, "continuation"):
                fixture.inventory(bucket)

    def test_version_inventory_preserves_both_markers_across_pages(self):
        with tempfile.TemporaryDirectory() as directory:
            evidence = Evidence(directory)
            client = FakeClient(["http://example.invalid"], [], evidence)
            fixture = Fixture(client, directory, evidence)
            bucket = fixture.create("version-pages", versioned=True)
            pages = [{"Versions": [{"Key": "key", "VersionId": "v1", "Size": 3}], "IsTruncated": True,
                      "NextKeyMarker": "key", "NextVersionIdMarker": "v1"},
                     {"DeleteMarkers": [{"Key": "key", "VersionId": "v2"}], "IsTruncated": False}]
            with patch.object(client, "s3", side_effect=pages) as request:
                rows = fixture.inventory(bucket, versioned=True)
            self.assertEqual([(row["version_id"], row["marker"]) for row in rows], [("v1", False), ("v2", True)])
            self.assertEqual(request.call_args_list[1].args[-4:], ("--key-marker", "key", "--version-id-marker", "v1"))

    def test_command_timeout_is_recorded(self):
        result = run_command([sys.executable, "-c", "import time;time.sleep(10)"], 0.02)
        self.assertTrue(result["timed_out"])
        self.assertNotEqual(result["exit_code"], 0)

    def test_s3_subprocess_cannot_inherit_ambient_proxy_routes(self):
        with tempfile.TemporaryDirectory() as directory:
            environment = {"RUSTFS_ACCESS_KEY": "unit-access", "RUSTFS_SECRET_KEY": "unit-secret",
                           "HTTPS_PROXY": "http://proxy.invalid", "http_proxy": "http://proxy.invalid"}
            client = Client(["http://data.invalid:9000"], ["http://example.invalid"], Evidence(directory), environment=environment)
            self.assertNotIn("HTTPS_PROXY", client.environment)
            self.assertNotIn("http_proxy", client.environment)
            self.assertEqual(client.environment["NO_PROXY"], "*")

    def test_failed_request_retains_service_code_without_credentials(self):
        with tempfile.TemporaryDirectory() as directory:
            client = Client(["http://data.invalid:9000"], ["http://example.invalid"], Evidence(directory), environment={
                "RUSTFS_ACCESS_KEY": "unit-access-secret", "RUSTFS_SECRET_KEY": "unit-signing-secret"})
            response = {"command": ["aws"], "exit_code": 1, "timed_out": False, "duration_seconds": 1,
                        "stdout": "", "stderr": "An error occurred (ServiceUnavailable): unit-signing-secret unit-access-secret"}
            with patch("scripts.validation_scanner_usage.client.run_command", return_value=response), self.assertRaises(ProbeError) as error:
                client.s3("put-object", "--bucket", "unit-fixture")
            self.assertEqual(error.exception.verdict, "FAIL")
            text = (Path(directory) / client.last_evidence).read_text()
            self.assertNotIn("unit-signing-secret", text)
            self.assertNotIn("unit-access-secret", text)
            self.assertEqual(json.loads(text)["service_error_code"], "ServiceUnavailable")

    def test_admin_timeout_is_infra_error_and_retains_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            client = Client(["http://data.invalid:9000"], ["http://example.invalid"], Evidence(directory), environment={
                "RUSTFS_ACCESS_KEY": "unit-access", "RUSTFS_SECRET_KEY": "unit-secret"})
            with patch.object(client.http, "open", side_effect=TimeoutError("socket deadline")), self.assertRaises(ProbeError) as error:
                client.admin()
            self.assertEqual(error.exception.verdict, "INFRA_ERROR")
            self.assertTrue((Path(directory) / client.last_evidence).is_file())


    def test_usage_25_reset_recovery_public_probe_and_failures(self):
        case, = select_cases("USAGE-25")
        self.assertEqual(case.scenario, "reset-recovery")
        result = self.run_case(case, convergence_timeout=0.5)
        self.assertEqual(result["verdict"], "BLOCKED", result)
        self.assertEqual([item["status"] for item in result["assertions"]], ["PASS", "BLOCKED"], result)
        self.assertEqual(len(self.client.reset_requests), 1)
        evidence_path, = (self.directory / "evidence" / case.id).glob("*-assertion.json")
        evidence = json.loads(evidence_path.read_text())
        self.assertEqual(evidence["reset"]["usage_state"], "bootstrap-pending")
        self.assertEqual(evidence["reset"]["reset_paths"], ["buckets/.usage.v2.json"])
        self.assertGreater(evidence["after_reset"]["scanner_epoch"], evidence["before_reset"]["scanner_epoch"])
        self.assertGreaterEqual(evidence["after_reset"]["scanner_cycle"], evidence["reset"]["next_cycle"])
        for mutation, expected in (
            ("status", "did not report a bootstrap-pending reset"),
            ("leader", "leader epoch above the previous"),
            ("cycle", "cycle fence above the previous"),
            ("primary", "primary usage slot"),
            ("paths", "outside the scanner usage-state files"),
            ("adopt", "did not publish at or above the reset leader epoch"),
        ):
            def configure(client, mutation=mutation):
                original_post = client.admin_post
                def admin_post(path, body, endpoint_index=0):
                    receipt = original_post(path, body, endpoint_index)
                    value = receipt["response"]["reset"]
                    if mutation == "status":
                        value["status"] = "accepted"
                    elif mutation == "leader":
                        value["leader_epoch"] = client.leader_epoch - 1
                    elif mutation == "cycle":
                        value["next_cycle"] = client.reset_next_cycle - 1
                    elif mutation == "primary":
                        value["reset_paths"] = ["buckets/.usage.json"]
                    elif mutation == "paths":
                        value["reset_paths"] = ["buckets/.usage.v2.json", "buckets/.other.json"]
                    elif mutation == "adopt":
                        client.leader_epoch = 1
                        client.reset_next_cycle = 1
                    return receipt
                client.admin_post = admin_post
            with self.subTest(mutation=mutation):
                failed = self.run_case(case, configure=configure, convergence_timeout=0.2)
                self.assertEqual(failed["assertions"][0]["status"], "FAIL", failed)
                self.assertIn(expected, failed["reason"])

    def test_usage_25_reset_recovery_ignores_stale_cache_and_unpublished_polls(self):
        case, = select_cases("USAGE-25")
        def configure(client):
            original_post = client.admin_post
            original_admin = client.admin
            state = {"posts": 0, "polls": 0}
            def admin_post(path, body, endpoint_index=0):
                receipt = original_post(path, body, endpoint_index)
                state["posts"] += 1
                return receipt
            def admin(path="/rustfs/admin/v5/dataUsage?view=DETAIL", endpoint_index=0):
                if state["posts"] == 0:
                    return original_admin(path, endpoint_index=endpoint_index)
                state["polls"] += 1
                if state["polls"] == 1:
                    stale = original_admin(path, endpoint_index=endpoint_index)
                    stale["scanner_epoch"] = 1
                    stale["scanner_cycle"] = client.serial
                    return stale
                if state["polls"] == 2:
                    return unpublished_snapshot()
                return original_admin(path, endpoint_index=endpoint_index)
            client.admin_post = admin_post
            client.admin = admin
        result = self.run_case(case, configure=configure, convergence_timeout=0.5)
        self.assertEqual(result["assertions"][0]["status"], "PASS", result)
        samples_path, = (self.directory / "evidence" / case.id).glob("*-usage-samples.json")
        samples = json.loads(samples_path.read_text())
        ignored = [row for row in samples if row.get("ignored_pre_reset")]
        self.assertEqual([row["scanner_epoch"] for row in ignored[:2]], [1, None])
        self.assertTrue(samples[-1]["view"]["converged"])
        self.assertGreaterEqual(samples[-1]["scanner_epoch"], 2)


class NativeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.case = CASES[13]
        self.name = "scanner::tests::usage_exact_fixture"
        self.ids = [assertion_id(self.case, index) for index in range(len(self.case.assertions))]

    def manifest(self, *, missing=False, cleanup="PASS", zero=False, fail=False, evidence=None):
        binary = self.root / "native-test"
        output = ["running 1 test", f"test {self.name} ... ok"]
        output += ["usage_assertion: " + json.dumps({"case_id": self.case.design_id, "assertion_id": identifier,
                    "status": "PASS", "evidence": evidence or {"test_double": True}}) for identifier in self.ids if not missing]
        output += ["usage_cleanup: " + json.dumps({"case_id": self.case.design_id, "status": cleanup}),
                   "test result: ok. 1 passed; 0 failed; 0 ignored; 20 filtered out;"]
        if zero:
            output = ["running 0 tests", "test result: ok. 0 passed; 0 failed; 0 ignored;"]
        script = "#!" + sys.executable + "\nimport sys\n"
        script += f"print({(self.name + ': test')!r} if '--list' in sys.argv else {chr(10).join(output)!r})\n"
        if fail:
            script += "sys.exit(0 if '--list' in sys.argv else 1)\n"
        binary.write_text(script)
        binary.chmod(0o700)
        return {"schema_version": 1, "source_commit": PROVENANCE["source_commit"], "cases": {
            self.case.design_id: {"tests": [{"binary": str(binary), "binary_sha256": sha256(binary),
                                            "test": self.name, "assertions": self.ids}]}}}

    def run_native(self, manifest):
        return run_native(self.case, manifest, PROVENANCE["source_commit"], Evidence(self.root / "evidence"), 2, self.ids)

    def test_exact_test_and_each_marker_are_required(self):
        records = self.run_native(self.manifest())
        self.assertEqual(set(records), set(self.ids))
        for values in ({"missing": True}, {"zero": True}, {"cleanup": "FAIL"}, {"fail": True}):
            with self.subTest(values=values), self.assertRaises(ProbeError) as error:
                self.run_native(self.manifest(**values))
            self.assertEqual(error.exception.cleanup_status, "FAIL")

    def test_recreation_requires_separate_exact_quota_and_prefix_tests(self):
        self.case, = select_cases("USAGE-11")
        for identifier, name, evidence, bad in (
            ("USAGE-11-A03", "data_usage::tests::persisted_bucket_usage_rejects_stale_bucket_incarnation",
             {"matching_bytes": 4096, "stale_bytes": None, "disk_lookup_failed": True, "after_corruption_bytes": None},
             {"matching_bytes": True, "stale_bytes": 4096, "disk_lookup_failed": False, "after_corruption_bytes": 0}),
            ("USAGE-11-A04", "prefix_usage::tests::bucket_prefix_usage_reads_live_disk_incarnation_and_fails_closed",
             {"incarnation_changed": True, "previous_bytes": 42, "legacy_bytes": 99, "sets_reporting": 0, "objects": 0, "bytes": 0},
             {"incarnation_changed": False, "previous_bytes": 0, "legacy_bytes": 0, "sets_reporting": 1, "objects": False, "bytes": 42}),
        ):
            self.name = name
            self.ids = [identifier]
            manifest = self.manifest(evidence=evidence)
            self.assertEqual(self.run_native(manifest)[identifier]["native_evidence"], [evidence])
            manifest["cases"]["USAGE-11"]["tests"][0]["test"] = name.split("::")[-1]
            with self.assertRaisesRegex(ProbeError, "requires native test"):
                self.run_native(manifest)
            with self.assertRaisesRegex(ProbeError, "omitted required assertion evidence"):
                self.run_native(self.manifest(missing=True))
            for key, value in bad.items():
                incomplete = dict(evidence)
                del incomplete[key]
                for row in (incomplete, {**evidence, key: value}):
                    with self.subTest(identifier=identifier, row=row):
                        with self.assertRaises(ProbeError) as error:
                            evaluate_native_assertion(self.case, identifier, row)
                        self.assertEqual(error.exception.verdict, "FAIL")

    def test_recreation_preserves_certificates_and_accepts_only_full_source_observations(self):
        self.case, = select_cases("USAGE-11")
        self.name = "data_usage::tests::companion_projection::post_baseline_observation_only_companion_retains_certified_buckets_and_full_source_observations"
        self.ids = ["USAGE-11-A05"]
        retained = {"objects": 4, "bytes": 400, "timestamp_preserved": True, "converged": True,
                    "complete": True, "certified": True, "hot_visible": False, "partial_visible": False}
        evidence = {
            "sets": 2, "incomplete_sources": 1, "complete_sources": 2, "incarnation_changed": True,
            "missing_set": retained, "stale_identity": retained, "recreated": retained,
            "observed_bytes": 5000, "observed": True, "display_bytes": 5400, "quota_bytes": 400,
        }
        manifest = self.manifest(evidence=evidence)
        self.assertEqual(self.run_native(manifest)[self.ids[0]]["native_evidence"], [evidence])
        manifest["cases"]["USAGE-11"]["tests"][0]["test"] = self.name.split("::")[-1]
        with self.assertRaisesRegex(ProbeError, "requires native test"):
            self.run_native(manifest)
        with self.assertRaisesRegex(ProbeError, "omitted required assertion evidence"):
            self.run_native(self.manifest(missing=True))
        for field, value in evidence.items():
            mutations = [{}] if isinstance(value, dict) else [not value if type(value) is bool else value + 1]
            if isinstance(value, dict):
                for key, original in value.items():
                    mutations.append({k: v for k, v in value.items() if k != key})
                    mutations.append({**value, key: not original if type(original) is bool else original + 1})
            for replacement in mutations + [None]:
                with self.subTest(field=field, replacement=replacement), self.assertRaises(ProbeError) as error:
                    evaluate_native_assertion(self.case, self.ids[0], {**evidence, field: replacement})
                self.assertEqual(error.exception.verdict, "FAIL")

    def test_native_child_stack_uses_a_default_and_preserves_the_callers_setting(self):
        for inherited, expected in ((None, "4194304"), ("8388608", "8388608")):
            with self.subTest(inherited=inherited), patch.dict(os.environ):
                os.environ.pop("RUST_MIN_STACK", None)
                if inherited is not None:
                    os.environ["RUST_MIN_STACK"] = inherited
                with patch("scripts.validation_scanner_usage.native.run_command", wraps=run_command) as run:
                    self.run_native(self.manifest())
                command = run.call_args
                self.assertEqual(command.args[2]["RUST_MIN_STACK"], expected)
                self.assertEqual(os.environ.get("RUST_MIN_STACK"), inherited)

    def test_native_identity_and_capability_fail_closed(self):
        with self.assertRaises(ProbeError) as error:
            self.run_native(None)
        self.assertEqual(error.exception.verdict, "BLOCKED")
        manifest = self.manifest()
        manifest["source_commit"] = "0" * 40
        with self.assertRaisesRegex(ProbeError, "identity"):
            self.run_native(manifest)
        manifest = self.manifest()
        manifest["cases"][self.case.design_id]["tests"][0]["binary_sha256"] = "f" * 64
        with self.assertRaisesRegex(ProbeError, "SHA-256"):
            self.run_native(manifest)

    def test_two_tests_cannot_claim_the_same_atomic_assertion(self):
        manifest = self.manifest()
        specs = manifest["cases"][self.case.design_id]["tests"]
        specs.append(copy.deepcopy(specs[0]))
        with patch("scripts.validation_scanner_usage.native.run_command") as execute:
            with self.assertRaisesRegex(ProbeError, "duplicate coverage"):
                self.run_native(manifest)
            execute.assert_not_called()

    def test_another_cases_milestone_cannot_be_reused(self):
        manifest = self.manifest()
        spec = manifest["cases"][self.case.design_id]["tests"][0]
        binary = Path(spec["binary"])
        binary.write_text(binary.read_text().replace(self.case.design_id, "USAGE-01"))
        spec["binary_sha256"] = sha256(binary)
        with self.assertRaisesRegex(ProbeError, "different case") as error:
            self.run_native(manifest)
        self.assertEqual(error.exception.cleanup_status, "FAIL")

    def test_malformed_native_manifest_produces_a_terminal_adapter_error(self):
        for invalid in ([], {"schema_version": 1, "source_commit": PROVENANCE["source_commit"], "cases": []}):
            with self.subTest(manifest=invalid), self.assertRaises(ProbeError):
                self.run_native(invalid)
        for field, invalid in (("binary", None), ("assertions", [{}])):
            manifest = self.manifest()
            manifest["cases"][self.case.design_id]["tests"][0][field] = invalid
            with self.subTest(field=field), self.assertRaises(ProbeError):
                self.run_native(manifest)

    def test_missing_native_cleanup_cannot_be_hidden_by_public_cleanup(self):
        result = execute_case(self.case, self.root, options(execution="native"), PROVENANCE,
                              native_manifest=self.manifest(cleanup="FAIL"))
        self.assertEqual(result["verdict"], "INFRA_ERROR")
        self.assertEqual(result["cleanup_status"], "FAIL")

    def test_partial_native_coverage_retains_true_assertions_without_passing_case(self):
        all_ids = self.ids
        self.ids = all_ids[:1]
        manifest = self.manifest()
        self.ids = all_ids
        result = execute_case(self.case, self.root, options(execution="native"), PROVENANCE,
                              native_manifest=manifest)
        self.assertEqual(result["verdict"], "UNSUPPORTED")
        self.assertEqual(result["assertions"][0]["status"], "PASS")
        self.assertTrue(all(row["status"] == "UNSUPPORTED" for row in result["assertions"][1:]))
        self.assertEqual(result["migration_status"], "unverified")

    def test_unexecuted_tests_after_failure_are_blocked_not_product_failures(self):
        case = CASES[12]
        ids = [assertion_id(case, index) for index in range(len(case.assertions))]
        manifest = {"schema_version": 1, "source_commit": PROVENANCE["source_commit"],
                    "cases": {case.design_id: {"tests": [{"assertions": [identifier]} for identifier in ids]}}}
        with patch("scripts.validation_scanner_usage.native._run_native_test", side_effect=ProbeError("native regression failed", "FAIL")) as execute:
            result = execute_case(case, self.root, options(execution="native"), PROVENANCE, native_manifest=manifest)
        execute.assert_called_once()
        self.assertEqual(result["verdict"], "FAIL")
        self.assertEqual(result["assertions"][0]["status"], "FAIL")
        self.assertTrue(all(row["status"] == "BLOCKED" for row in result["assertions"][1:]), result)

    def test_nonexecutable_later_binary_keeps_prior_pass_and_later_blocked_records(self):
        self.case = CASES[12]
        all_ids = [assertion_id(self.case, index) for index in range(len(self.case.assertions))]
        self.ids = all_ids[:1]
        manifest = self.manifest()
        specs = manifest["cases"][self.case.design_id]["tests"]
        blocked_binary = self.root / "not-executable"
        blocked_binary.write_text(Path(specs[0]["binary"]).read_text())
        blocked_binary.chmod(0o600)
        specs.extend({**specs[0], "binary": str(blocked_binary), "binary_sha256": sha256(blocked_binary),
                      "assertions": [identifier]} for identifier in all_ids[1:])
        result = execute_case(self.case, self.root, options(execution="native"), PROVENANCE, native_manifest=manifest)
        self.assertEqual(result["verdict"], "INFRA_ERROR")
        self.assertEqual([row["status"] for row in result["assertions"]], ["PASS", "INFRA_ERROR"] + ["BLOCKED"] * 6)
        self.assertTrue(result["assertions"][0]["native_evidence"])
        self.assertIn("Permission denied", result["reason"])

    def test_diagnostic_write_failure_keeps_completed_native_records_and_unexecuted_states(self):
        self.case = CASES[12]
        all_ids = [assertion_id(self.case, index) for index in range(len(self.case.assertions))]
        self.ids = all_ids[:1]
        manifest = self.manifest()
        specs = manifest["cases"][self.case.design_id]["tests"]
        blocked_binary = self.root / "not-executable"
        blocked_binary.write_text(Path(specs[0]["binary"]).read_text())
        blocked_binary.chmod(0o600)
        specs.extend({**specs[0], "binary": str(blocked_binary), "binary_sha256": sha256(blocked_binary),
                      "assertions": [identifier]} for identifier in all_ids[1:])
        original_save = Evidence.save
        def fail_diagnostic(evidence, stem, value):
            if stem == "native-adapter-error":
                raise OSError("injected diagnostic write failure")
            return original_save(evidence, stem, value)
        with patch.object(Evidence, "save", fail_diagnostic):
            result = execute_case(self.case, self.root, options(execution="native"), PROVENANCE, native_manifest=manifest)
        self.assertEqual(result["verdict"], "INFRA_ERROR")
        self.assertEqual([row["status"] for row in result["assertions"]], ["PASS", "INFRA_ERROR"] + ["BLOCKED"] * 6)
        for path in result["assertions"][0]["evidence"]:
            self.assertTrue((self.root / path).is_file())
        self.assertEqual(result["assertions"][1]["evidence"], [])
        self.assertIn("diagnostic could not be saved", result["reason"])

    def test_real_signal_interrupts_native_process_and_leaves_cleanup_unverified(self):
        manifest = self.manifest()
        spec = manifest["cases"][self.case.design_id]["tests"][0]
        binary, ready = Path(spec["binary"]), self.root / "native-ready.json"
        binary.write_text("#!" + sys.executable + "\nimport json, os, pathlib, sys, time\n"
                          + f"if '--list' in sys.argv:\n    print({(self.name + ': test')!r})\n"
                          + "else:\n"
                          + f"    ready = pathlib.Path({str(ready)!r})\n"
                          + "    ready.with_suffix('.tmp').write_text(json.dumps({'pid': os.getpid()}))\n"
                          + "    ready.with_suffix('.tmp').replace(ready)\n"
                          + "    time.sleep(30)\n")
        spec["binary_sha256"] = sha256(binary)
        manifest_path, candidate_path = self.root / "native.json", self.root / "candidate.json"
        manifest_path.write_text(json.dumps(manifest))
        candidate_path.write_text(json.dumps({"source_sha": PROVENANCE["source_commit"],
            "package_sha256": "a" * 64, "binary_sha256": "b" * 64, "package_url": "https://example.invalid/package"}))
        artifacts = self.root / "interrupted-run"
        command = [sys.executable, "-B", "-m", "scripts.validation_scanner_usage.runner", "--execution", "native",
                   "--cases", self.case.design_id, "--native-manifest", str(manifest_path),
                   "--candidate-manifest", str(candidate_path), "--artifacts-dir", str(artifacts),
                   "--rc-bin", sys.executable, "--native-timeout", "20"]
        process = subprocess.Popen(command, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            deadline = time.monotonic() + 10
            while not ready.exists() and process.poll() is None and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertTrue(ready.exists(), "native command did not start")
            pid = json.loads(ready.read_text())["pid"]
            process.send_signal(signal.SIGTERM)
            stdout, stderr = process.communicate(timeout=10)
            self.assertEqual(process.returncode, 1, (stdout, stderr))
            result = json.loads((artifacts / "cases" / (self.case.id + ".json")).read_text())
            self.assertEqual((result["verdict"], result["cleanup_status"]), ("INFRA_ERROR", "FAIL"))
            self.assertIn("interrupted by signal", result["reason"])
            errors = list((artifacts / "evidence" / self.case.id).glob("*-native-adapter-error.json"))
            self.assertEqual(json.loads(errors[0].read_text())["cleanup_status"], "FAIL")
            with self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)
        finally:
            if process.poll() is None:
                process.send_signal(signal.SIGTERM)
                try:
                    process.communicate(timeout=2)
                except subprocess.TimeoutExpired:
                    process.kill()
            process.communicate()

    def test_interruption_before_native_milestone_validation_cannot_report_cleanup_pass(self):
        manifest = self.manifest()
        original_save = Evidence.save
        def interrupted_save(evidence, stem, value):
            if stem == "native-execution":
                raise ProbeError("Runner interrupted before native milestones were validated")
            return original_save(evidence, stem, value)
        with patch.object(Evidence, "save", interrupted_save):
            result = execute_case(self.case, self.root, options(execution="native"), PROVENANCE, native_manifest=manifest)
        self.assertEqual((result["verdict"], result["cleanup_status"]), ("INFRA_ERROR", "FAIL"))


class RegistrationTests(unittest.TestCase):
    def test_helm_checkpoint_seed_has_no_published_usage_snapshot(self):
        self.assertEqual(sha256(FIXTURE), FIXTURE_SHA256)
        with tarfile.open(FIXTURE) as archive:
            files = {member.name for member in archive if member.isfile()}
        self.assertIn("bucket/item/xl.meta", files)
        self.assertIn(".rustfs.sys/buckets/bucket/.usage-cache.bin/xl.meta", files)
        self.assertTrue(any(name.startswith(".rustfs.sys/buckets/bucket/.usage-cache.bin.pages/") for name in files))
        system = {".rustfs.sys/format.json", ".rustfs.sys/pool.bin/xl.meta", ".rustfs.sys/pool.bin.identity/xl.meta"}
        self.assertEqual({name for name in files if not name.startswith(("bucket/item/", ".rustfs.sys/buckets/bucket/"))}, system)

    def test_helm_checkpoint_requires_explicit_cluster_and_chart(self):
        case, = select_cases("USAGE-22")
        with tempfile.TemporaryDirectory() as directory, patch("scripts.validation_scanner_usage.helm_checkpoint.command") as command:
            result = execute_case(case, directory, options(), PROVENANCE)
        command.assert_not_called()
        self.assertEqual((result["verdict"], result["hit_count"]), ("BLOCKED", 0))

    def test_helm_checkpoint_requires_converged_bucket_and_cluster_totals(self):
        sample = {"last_update": {"secs_since_epoch": 1, "nanos_since_epoch": 0}, "scanner_cycle": 1,
                  "usage_snapshot_complete": True, "usage_snapshot_converged": True,
                  "buckets_usage": {"bucket": {"objects_count": 1, "size": 16}}, "objects_total_count": 1, "objects_total_size": 16}
        self.assertTrue(check_snapshot(sample))
        for change in ({"last_update": None}, {"scanner_cycle": None}, {"usage_snapshot_pending_buckets": ["bucket"]},
                       {"objects_total_size": 15}, {"buckets_usage": {"bucket": {"objects_count": 4096, "size": 8390656}}}):
            with self.subTest(change=change):
                self.assertFalse(check_snapshot({**sample, **change}))

    def test_cli_rejects_endpoint_secrets_before_artifacts_in_every_mode(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {}, clear=True):
            artifacts = Path(directory) / "must-not-exist"
            for execution in ("combined", "native"):
                for flag in ("--endpoint", "--admin-endpoint"):
                    for endpoint in ("http://user:private-password@host", "http://host?token=private-token",
                                     "http://host:private-port"):
                        with self.subTest(execution=execution, flag=flag, endpoint=endpoint):
                            stderr = io.StringIO()
                            with redirect_stderr(stderr):
                                result = main(["--execution", execution, flag, endpoint, "--cases", "USAGE-14",
                                               "--artifacts-dir", str(artifacts), "--candidate-manifest", "not-read.json"])
                            self.assertEqual(result, 2)
                            self.assertIn("endpoint must be", stderr.getvalue())
                            self.assertNotIn("private-", stderr.getvalue())
                            self.assertFalse(artifacts.exists())

    def test_native_cli_records_only_normalized_endpoints(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            candidate = root / "candidate.json"
            candidate.write_text(json.dumps({"source_sha": "c" * 40, "package_sha256": "a" * 64,
                                            "binary_sha256": "b" * 64, "package_url": "https://example.invalid/package"}))
            artifacts = root / "artifacts"
            result = main(["--execution", "native", "--cases", "USAGE-14", "--endpoint", "http://host:9000/",
                           "--admin-endpoint", "http://host:9001/", "--artifacts-dir", str(artifacts),
                           "--candidate-manifest", str(candidate), "--rc-bin", sys.executable])
            self.assertEqual(result, 1, "missing native capability stays blocked")
            config = json.loads((artifacts / "run-configuration.json").read_text())
            self.assertEqual(config["endpoints"], ["http://host:9000"])
            self.assertEqual(config["admin_endpoints"], ["http://host:9001"])

    def test_all_rows_without_capabilities_remain_blocked_in_native_mode(self):
        with tempfile.TemporaryDirectory() as directory:
            with patch("scripts.validation_scanner_usage.runner.Client", side_effect=AssertionError("no endpoint access")) as client:
                results = [execute_case(case, directory, options(execution="native", endpoints=[]), PROVENANCE, client_factory=client)
                           for case in select_cases("all")]
                client.assert_not_called()
            self.assertEqual(len(results), 26)
            self.assertTrue(all(result["verdict"] == "BLOCKED" for result in results))
            self.assertTrue(all(result["profile"] == "native-test" and result["hit_count"] == 0 for result in results))
            self.assertTrue(all(result["cleanup_status"] == "PASS" for result in results))
            self.assertTrue(all(assertion["status"] == "BLOCKED" for result in results for assertion in result["assertions"]))
            self.assertEqual(len(list((Path(directory) / "cases").glob("*.json"))), 26)

    def test_usage_rows_are_registered_without_rewriting_source_counts(self):
        catalog = json.loads((ROOT / "validation-cases.json").read_text())
        validate_snapshot(catalog)
        local_by_id = {module["id"]: module for module in catalog["local_modules"]}
        self.assertEqual(local_by_id["scanner-usage-regressions"], catalog_module())
        self.assertEqual(158, sum(len(module["cases"]) for module in catalog["modules"]))
        source_and_local_ids = [
            case["id"]
            for group in ("modules", "local_modules")
            for module in catalog[group]
            for case in module["cases"]
        ]
        self.assertCountEqual(
            [case["id"] for module in catalog_modules(catalog) for case in module["cases"]],
            source_and_local_ids,
        )
        self.assertEqual(len(select_cases("all")), 26)
        self.assertEqual([case.number for case in select_cases("blackbox")], [1, 20])
        self.assertNotIn(CASES[0].id, [case for case, _ in sweepable_cases(catalog)])
        self.assertEqual(select_validation_cases(catalog, case=CASES[0].id), [(CASES[0].id, "scanner-usage-regressions")])

    def test_missing_assertion_artifact_fails_the_shared_report(self):
        with tempfile.TemporaryDirectory() as directory:
            result = {"schema_version": 1, "case_id": CASES[0].id, "source_status": "procedure-ready",
                      "profile": "configured-endpoint", "verdict": "PASS", "migration_status": "verified",
                      "cleanup_status": "PASS", "provenance": PROVENANCE,
                      "assertions": [{"source_assertion": text, "status": "PASS", "evidence": ["missing.json"]}
                                     for _, text in CASES[0].assertions]}
            errors = check_result(catalog_module()["cases"][0], result, gate=True,
                                  artifacts_root=Path(directory), target_environments=["configured-endpoint"])
            self.assertTrue(any("missing or unsafe evidence" in error for error in errors))

    def test_dry_run_neither_reads_candidate_nor_creates_artifacts(self):
        with tempfile.TemporaryDirectory() as directory:
            destination = Path(directory) / "not-created"
            result = run_command(["bash", str(ROOT / "rustfs-scanner-usage-test.sh"), "--dry-run",
                                  "--cases", "all", "--artifacts-dir", str(destination),
                                  "--candidate-manifest", str(Path(directory) / "not-a-manifest")], 10)
            self.assertEqual(result["exit_code"], 0, result)
            self.assertEqual(len(json.loads(result["stdout"])["cases"]), 26)
            self.assertFalse(destination.exists())

    def test_observations_cannot_change_quota_authority_even_with_a_pass_marker(self):
        fixtures = [{"protocol": protocol, "primary_baseline": primary, "companion_size": size}
                    for protocol in range(3)
                    for primary, size in ((True, 0), (True, 1_000_000), (False, 1_000_000))]
        cases = [
            ("USAGE-08-A02", {"primary_buckets": 0, "legacy_bucket_sizes": 0, "quota_baseline_buckets": 0,
                              "companion_buckets": 1, "partial": True},
             [{"primary_buckets": 1}, {"legacy_bucket_sizes": 1}, {"quota_baseline_buckets": 1},
              {"quota_baseline_buckets": False}, {"companion_buckets": 0}, {"partial": False}]),
            ("USAGE-18-A03", {"admin_and_quota_byte_samples": [[250, 100], [250, 100]],
                              "rejected_projected_writes": 2, "quota_memory_entries": 0,
                              "persisted_canonical_unchanged": True},
             [{"admin_and_quota_byte_samples": [[250, 100], [250, 250]]}, {"quota_memory_entries": 1},
              {"rejected_projected_writes": 1}, {"persisted_canonical_unchanged": False}]),
            ("USAGE-19-A02", {"validated_companion_fixtures": list(reversed(fixtures)), "legacy_primary_bytes": 1000,
                              "durable_limit_bytes": 4096, "companion_only_legacy_admission": "UsageUnavailable"},
             [{"validated_companion_fixtures": fixtures[:-1] + [fixtures[0]]},
              {"validated_companion_fixtures": [dict(fixtures[0], protocol=False)] + fixtures[1:]},
              {"legacy_primary_bytes": 0}, {"durable_limit_bytes": 1_000_000},
              {"companion_only_legacy_admission": "Allowed"}]),
        ]
        for identifier, good, mutations in cases:
            case, = select_cases(identifier.rsplit("-", 1)[0])
            evaluate_native_assertion(case, identifier, good)
            for bad in [dict(good, **mutation) for mutation in mutations] + [{"result": "PASS"}]:
                with self.subTest(identifier=identifier, evidence=bad):
                    with self.assertRaisesRegex(ProbeError, "quota isolation") as failure:
                        evaluate_native_assertion(case, identifier, bad)
                    self.assertEqual(failure.exception.verdict, "FAIL")

    def test_usage_24_contract_oracle_and_native_command_binding(self):
        case, = select_cases("USAGE-24")
        self.assertEqual(case.id, "scanner.usage-24-local-checkpoint-retry-bucket")
        self.assertEqual(case.design_id, "USAGE-24")
        expected_test = "scanner_io::tests::checkpoint_owner::local_worker_checkpoint_retry_bucket_requeues_and_converges"
        self.assertEqual(expected_native_test(case), expected_test)
        self.assertEqual(NATIVE_TEST_BINDINGS["USAGE-24"]["crate"], "rustfs-scanner")

        binary = Path("/opt/rustfs-scanner")
        self.assertEqual(
            native_test_command(binary, expected_test, list_only=True),
            ["/opt/rustfs-scanner", expected_test, "--exact", "--list"],
        )
        self.assertEqual(
            native_test_command(binary, expected_test),
            ["/opt/rustfs-scanner", expected_test, "--exact", "--show-output", "--test-threads=1"],
        )

        validate_native_binding(case, expected_test)
        validate_native_binding(case, "local_worker_checkpoint_retry_bucket_requeues_and_converges")
        with self.assertRaises(ProbeError) as mismatch:
            validate_native_binding(case, "scanner_io::tests::checkpoint_owner::other_test")
        self.assertEqual(mismatch.exception.verdict, "UNSUPPORTED")

        evaluate_native_assertion(
            case,
            "USAGE-24-A01",
            {"snapshot_complete": True, "hard_failures": 0, "bucket_completed": True},
        )
        for bad_evidence in (
            {"snapshot_complete": False, "hard_failures": 0, "bucket_completed": True},
            {"snapshot_complete": True, "hard_failures": 1, "bucket_completed": True},
            {"snapshot_complete": True, "hard_failures": True, "bucket_completed": True},
            {"snapshot_complete": True, "hard_failures": 0, "bucket_completed": False},
        ):
            with self.subTest(bad_evidence=bad_evidence), self.assertRaises(ProbeError) as error:
                evaluate_native_assertion(case, "USAGE-24-A01", bad_evidence)
            self.assertEqual(error.exception.verdict, "FAIL")

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            fake_bin = root / "rustfs-scanner"
            payload = {
                "case_id": "USAGE-24",
                "assertion_id": "USAGE-24-A01",
                "status": "PASS",
                "evidence": {"snapshot_complete": True, "hard_failures": 0, "bucket_completed": True},
            }
            cleanup_payload = {"case_id": "USAGE-24", "status": "PASS"}
            fake_bin.write_text(
                f"#!{sys.executable}\nimport sys\n"
                f"if '--list' in sys.argv:\n"
                f"    print({(expected_test + ': test')!r})\n"
                f"else:\n"
                f"    print('running 1 test')\n"
                f"    print({('test ' + expected_test + ' ... ok')!r})\n"
                f"    print({('usage_assertion: ' + json.dumps(payload))!r})\n"
                f"    print({('usage_cleanup: ' + json.dumps(cleanup_payload))!r})\n"
                f"    print('test result: ok. 1 passed; 0 failed; 0 ignored; 0 filtered out;')\n"
            )
            fake_bin.chmod(0o700)
            manifest = {
                "schema_version": 1,
                "source_commit": PROVENANCE["source_commit"],
                "cases": {
                    "USAGE-24": {
                        "tests": [{
                            "binary": str(fake_bin),
                            "binary_sha256": sha256(fake_bin),
                            "test": expected_test,
                            "assertions": ["USAGE-24-A01"],
                        }]
                    }
                },
            }
            result = execute_case(case, root / "artifacts", options(execution="native", endpoints=[]), PROVENANCE,
                                  native_manifest=manifest)
            self.assertEqual(result["verdict"], "PASS", result)
            self.assertEqual(result["assertions"][0]["native_evidence"][0]["hard_failures"], 0)

    def test_usage_25_contract_oracle_and_native_command_binding(self):
        case, = select_cases("USAGE-25")
        self.assertEqual(case.id, "scanner.usage-25-usage-reset-recovery")
        self.assertEqual(case.design_id, "USAGE-25")
        expected_test = "scanner::tests::scanner_usage_state_reset_supersedes_bootstrap_marker_below_a_persisted_backup"
        self.assertEqual(expected_native_test(case), expected_test)
        self.assertEqual(NATIVE_TEST_BINDINGS["USAGE-25"]["crate"], "rustfs-scanner")
        validate_native_binding(case, expected_test)
        validate_native_binding(case, "scanner_usage_state_reset_supersedes_bootstrap_marker_below_a_persisted_backup")
        with self.assertRaises(ProbeError) as mismatch:
            validate_native_binding(case, "scanner::tests::other_reset_test")
        self.assertEqual(mismatch.exception.verdict, "UNSUPPORTED")
        good = {"cases": [{
            "backup_epoch": 7, "leader_epoch": 8, "next_cycle": 42, "reset_above_backup": True,
            "backup_removed": True, "usage_state": "bootstrap-pending", "startup_floor_epoch": 8,
            "reset_paths": ["buckets/.usage.v2.json", "buckets/.usage.v2.json.bkp"],
        }]}
        evaluate_native_assertion(case, "USAGE-25-A02", good)
        for evidence in (
            {"cases": []},
            {"cases": [dict(good["cases"][0], reset_above_backup=False)]},
            {"cases": [dict(good["cases"][0], backup_removed=False)]},
            {"cases": [dict(good["cases"][0], usage_state="certified")]},
            {"cases": [dict(good["cases"][0], leader_epoch=7)]},
            {"cases": [dict(good["cases"][0], startup_floor_epoch=7)]},
            {"cases": [dict(good["cases"][0], reset_paths=["buckets/.usage.v2.json"])]},
        ):
            with self.subTest(evidence=evidence), self.assertRaises(ProbeError) as error:
                evaluate_native_assertion(case, "USAGE-25-A02", evidence)
            self.assertEqual(error.exception.verdict, "FAIL")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            fake_bin = root / "rustfs-scanner"
            payload = {"case_id": "USAGE-25", "assertion_id": "USAGE-25-A02", "status": "PASS", "evidence": good}
            cleanup_payload = {"case_id": "USAGE-25", "status": "PASS"}
            fake_bin.write_text(
                f"#!{sys.executable}\nimport sys\n"
                f"if '--list' in sys.argv:\n"
                f"    print({(expected_test + ': test')!r})\n"
                f"else:\n"
                f"    print('running 1 test')\n"
                f"    print({('test ' + expected_test + ' ... ok')!r})\n"
                f"    print({('usage_assertion: ' + json.dumps(payload))!r})\n"
                f"    print({('usage_cleanup: ' + json.dumps(cleanup_payload))!r})\n"
                f"    print('test result: ok. 1 passed; 0 failed; 0 ignored; 0 filtered out;')\n"
            )
            fake_bin.chmod(0o700)
            manifest = {
                "schema_version": 1,
                "source_commit": PROVENANCE["source_commit"],
                "cases": {"USAGE-25": {"tests": [{
                    "binary": str(fake_bin), "binary_sha256": sha256(fake_bin),
                    "test": expected_test, "assertions": ["USAGE-25-A02"],
                }]}},
            }
            def factory(*args, **kwargs):
                self.client = FakeClient(*args, **kwargs)
                return self.client
            result = execute_case(case, root / "artifacts", options(convergence_timeout=0.2), PROVENANCE,
                                  native_manifest=manifest, client_factory=factory)
            self.assertEqual(result["verdict"], "PASS", result)
            self.assertTrue(result["assertions"][1]["native_evidence"][0]["cases"][0]["backup_removed"])


if __name__ == "__main__":
    unittest.main()
