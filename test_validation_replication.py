#!/usr/bin/env python3

import contextlib
import importlib
import io
import json
import sys
import tempfile
import types
import unittest
from contextlib import contextmanager
from pathlib import Path
from unittest import mock

from scripts.validation_replication.case_plan import (
    BUCKET_CASE_IDS, SITE_CASE_IDS, SITE_GROUP_ACTIVE_CASE_IDS,
)
from scripts.validation_replication.verify_result import verify
from scripts.validation_replication.verify_management_rotation import verify as verify_rotation
from scripts.validation_replication.oracles import require_version_ids, version_inventory


@contextmanager
def replication_behavior():
    directory = str(Path(__file__).resolve().parent / "scripts/validation_replication")
    with mock.patch.object(sys, "path", [directory, *sys.path]), mock.patch.dict(sys.modules):
        for name in ("case_plan", "oracles", "rc_binary", "replication_metrics",
                     "scripts.validation_replication.replication_behavior"):
            sys.modules.pop(name, None)
        yield importlib.import_module("scripts.validation_replication.replication_behavior")


class SplitOriginTests(unittest.TestCase):
    def parse(self, *options):
        argv = [
            "replication_behavior.py", "--module", "bucket", "--endpoint-a", "http://site-a:9100",
            "--endpoint-b", "http://site-b:9100", "--access-key", "access", "--secret-key", "secret",
            "--run-id", "parse-test", "--evidence-dir", "artifacts", *options,
        ]
        with replication_behavior() as rb, mock.patch.object(sys, "argv", argv):
            return rb.parse_args()

    def assert_parse_error(self, *options):
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            self.parse(*options)

    def test_split_management_origins_route_admin_only(self) -> None:
        with replication_behavior() as rb:
            options = ("--admin-endpoint-a", "https://admin-a:9417/", "--admin-endpoint-b", "http://admin-b:9162")
            args = self.parse(*options)
            self.assertEqual(args.admin_endpoint_a, "https://admin-a:9417")
            for invalid in (options[:2], options[:3] + (args.endpoint_a,), options[:3] + ("https://admin-a:9417",),
                            options[:3] + ("https://admin-b/path",), options[:3] + ("https://user@admin-b",)):
                self.assert_parse_error(*invalid)
            harness = rb.ReplicationHarness.__new__(rb.ReplicationHarness)
            harness.args = args
            site = rb.Site("a", args.endpoint_a, args.access_key, args.secret_key, args.admin_endpoint_a)
            single = rb.Site("b", args.endpoint_b, args.access_key, args.secret_key)
            with mock.patch.object(rb.urllib.request, "build_opener") as opener:
                response = opener.return_value.open.return_value.__enter__.return_value
                response.headers = {}
                harness.admin_request(site, "GET", "site-replication/info")
                harness.signed_request(site, "PUT", "/bucket", query="replication-reset")
                harness.admin_request(single, "GET", "site-replication/info")
                self.assertEqual([call.args[0].full_url for call in opener.return_value.open.call_args_list], [
                    args.admin_endpoint_a + "/rustfs/admin/v3/site-replication/info",
                    args.endpoint_a + "/bucket?replication-reset",
                    args.endpoint_b + "/rustfs/admin/v3/site-replication/info",
                ])

    def test_split_join_checks_each_binding_without_replacing_existing_origins(self) -> None:
        with replication_behavior() as rb:
            args = self.parse("--admin-endpoint-a", "https://admin-a", "--admin-endpoint-b", "https://admin-b")
            harness = rb.ReplicationHarness.__new__(rb.ReplicationHarness)
            harness.args = args
            harness.site_a = rb.Site("a", args.endpoint_a, args.access_key, args.secret_key, args.admin_endpoint_a)
            harness.site_b = rb.Site("b", args.endpoint_b, args.access_key, args.secret_key, args.admin_endpoint_b)
            sites = (harness.site_a, harness.site_b)
            ids = {site.id: str(rb.UUID(int=index)) for index, site in enumerate(sites, 1)}
            bindings = {}
            writes = []

            def request(owner, method, path, *, query="", payload=None):
                if path == "site-replication/metainfo":
                    result = {"deploymentID": ids[owner.id]}
                elif method == "GET":
                    result = bindings.get((owner.id, query.removeprefix("deploymentId=")))
                    if result is None:
                        return 404, {}, b""
                else:
                    deployment = payload["expectedDeploymentId"]
                    target = next(site for site in sites if ids[site.id] == deployment)
                    self.assertEqual(payload["dataEndpoint"], target.endpoint)
                    self.assertEqual(payload["adminEndpoint"], target.admin_endpoint)
                    self.assertEqual(payload["expectedRevision"], 0)
                    writes.append((owner.id, deployment))
                    result = {"deploymentId": deployment, "revision": 1}
                    bindings[owner.id, deployment] = {
                        **result, "dataEndpoint": target.endpoint, "adminEndpoint": target.admin_endpoint,
                    }
                return 200, {}, json.dumps(result).encode()

            harness.admin_request = request
            harness.register_site_endpoints()
            harness.register_site_endpoints()
            self.assertCountEqual(writes, [(site.id, deployment) for site in sites for deployment in ids.values()])
            bindings["a", ids["b"]]["adminEndpoint"] = "https://unexpected"
            with self.assertRaisesRegex(AssertionError, "different binding"):
                harness.register_site_endpoints()
            self.assertEqual(len(writes), 4)


class ReplicationContractTest(unittest.TestCase):
    def test_site_outage_default_uses_existing_whole_site_hook(self) -> None:
        with replication_behavior() as rb:
            harness = rb.ReplicationHarness.__new__(rb.ReplicationHarness)
            harness.args = types.SimpleNamespace(site_outage_mode="whole-site", site_b_stop_hook='["whole-site-stop"]')
            harness.bucket_name = mock.Mock(return_value="test-bucket")
            harness.hook = mock.Mock(side_effect=RuntimeError("whole-site hook invoked"))
            with self.assertRaisesRegex(RuntimeError, "whole-site hook invoked"):
                harness.case_site_outage_recovery("site-replication.outage-recovery")
            harness.hook.assert_called_once_with(
                "site-replication.outage-recovery", "site-b-stop", '["whole-site-stop"]',
            )

    def test_registration_loss_only_accepts_a_self_managed_local_pair(self) -> None:
        self.check_local_outage_arguments("missing-registration")

    def test_retry_order_requires_a_local_pair_and_a_replacement(self) -> None:
        self.check_local_outage_arguments("retry-order")

    def test_rotation_replay_requires_a_disposable_local_pair(self) -> None:
        self.check_local_outage_arguments("rotation-replay")

    def test_repair_history_requires_a_disposable_local_pair(self) -> None:
        self.check_local_outage_arguments("repair-history")

    def test_repair_history_requires_the_same_receipt_once_and_respects_filters(self) -> None:
        from urllib.parse import parse_qs
        from scripts.validation_replication.repair_history import check_history

        receipt = {"name": "operations/repair-site-replication-id", "metadata": {"target": "siteReplication/repairStatus"}}

        def request(resource, *, query=""):
            if resource == receipt["name"]:
                return receipt
            self.assertEqual(resource, "operations")
            params = parse_qs(query)
            if params.get("target") == ["tiers"] or params.get("filter") == ['state = "FAILED"']:
                return {"operations": []}
            return {"operations": scoped if params.get("target") == ["siteReplication"] else [receipt]}

        scoped = [receipt]
        check_history(request, receipt)
        for scoped in ([], [receipt, receipt], [dict(receipt, metadata={"target": "siteReplication"})]):
            with self.subTest(scoped=scoped), self.assertRaisesRegex(AssertionError, "listing mismatch"):
                check_history(request, receipt)

    def test_rotation_keeps_the_first_failure_on_the_management_origin(self) -> None:
        from scripts.validation_replication.rotation_replay import RotationReplay

        with replication_behavior() as rb:
            h = rb.ReplicationHarness.__new__(rb.ReplicationHarness)
            h.args = types.SimpleNamespace(region="us-east-1")
            h.site_a = rb.Site("a", "http://data-a", "access", "secret", "http://management-a")
            h.site_b = rb.Site("b", "http://data-b", "access", "secret", "http://management-b")
            with contextlib.closing(RotationReplay(h)) as case, mock.patch.object(rb.urllib.request, "build_opener") as opener:
                response = opener.return_value.open.return_value.__enter__.return_value
                response.status, response.headers = 403, {}
                with self.assertRaisesRegex(AssertionError, "HTTP 403"):
                    case.request("siteReplication:rotateServiceAccount", {"requestId": "same"})
                opener.return_value.open.assert_called_once()
                request = opener.return_value.open.call_args.args[0]
                self.assertEqual(request.full_url, "http://management-a/rustfs/admin/v5/siteReplication:rotateServiceAccount")
                self.assertEqual(request.get_method(), "POST")
                self.assertTrue(request.get_header("Authorization").startswith("AWS4-HMAC-SHA256 "))

    def test_rotation_requires_the_first_receipt_and_only_one_handoff(self) -> None:
        from scripts.validation_replication.rotation_replay import check_handoff, check_receipt

        expected = "operations/rotate-site-service-account-123"
        receipt = {
            "name": expected, "done": True, "metadata": {"state": "SUCCEEDED", "cancelable": False},
            "response": {"state": "ROTATED"},
        }
        check_receipt(receipt, expected)
        for invalid in (
            dict(receipt, name="other"), dict(receipt, done=False), dict(receipt, error={"code": 403}),
            dict(receipt, metadata={"state": "RUNNING", "cancelable": False}),
            dict(receipt, metadata={"state": "SUCCEEDED", "cancelable": True}),
            dict(receipt, response={"state": "PARTIAL"}),
        ):
            with self.subTest(invalid=invalid), self.assertRaises(AssertionError):
                check_receipt(invalid, expected)
        join = dict(method="PUT", operation="join", status=200, signed=True)
        check_handoff([dict(join, method="GET", operation="metainfo"), join])
        for events in (
            [], [join, join], [dict(join, signed=False)], [dict(join, status=403)],
            [dict(join, method="POST")], [join, {"error": "management relay failed"}],
        ):
            with self.subTest(events=events), self.assertRaises(AssertionError):
                check_handoff(events)

    def check_local_outage_arguments(self, mode) -> None:
        argv = [
            "replication_behavior.py", "--module", "site", "--case", "site-replication.outage-recovery",
            "--site-outage-mode", mode, "--rustfs-bin", sys.executable,
            "--run-id", "isolated", "--evidence-dir", "artifacts",
        ]
        with replication_behavior() as rb, mock.patch.dict(rb.os.environ, {}, clear=True):
            with mock.patch.object(sys, "argv", argv):
                args = rb.parse_args()
            endpoints = {args.endpoint_a, args.endpoint_b, args.admin_endpoint_a, args.admin_endpoint_b}
            if mode == "retry-order":
                endpoints.update((args.endpoint_c, args.admin_endpoint_c))
            self.assertEqual(len(endpoints), 6 if mode == "retry-order" else 4)
            for endpoint in endpoints:
                self.assertRegex(endpoint, r"^http://127\.0\.0\.1:[0-9]+$")
            self.assertTrue(args.access_key and args.secret_key)
            for options in (
                ["--endpoint-a", "http://127.0.0.1:9000"], ["--admin-endpoint-b", "https://remote.test"],
                ["--secret-key", "external"], ["--site-a-stop-hook", '["stop"]'],
                ["--management-restore-hook", '["restore"]'], ["--case", "site-replication.peer-edit"],
                ["--site-outage-mode", "whole-site"], ["--rustfs-bin", "not-a-rustfs-binary"],
            ):
                with self.subTest(options=options), mock.patch.object(sys, "argv", [*argv, *options]), \
                        mock.patch.object(sys, "stderr"), self.assertRaises(SystemExit):
                    rb.parse_args()
            with mock.patch.dict(rb.os.environ, {"RUSTFS_ACCESS_KEY": "external"}), \
                    mock.patch.object(sys, "argv", argv), mock.patch.object(sys, "stderr"), self.assertRaises(SystemExit):
                rb.parse_args()

    def test_retry_order_requires_exactly_one_ordered_configuration(self) -> None:
        from scripts.validation_replication.retry_order import check_requests

        def event(method, operation, status, phase="restored"):
            return dict(method=method, operation=operation, status=status, phase=phase, signed=True)

        probe = event("POST", "devnull", 204, "probe")
        blocked = event("GET", "metainfo", 403, "replacement")
        check = event("GET", "metainfo", 200)
        make = event("PUT", "make-with-versioning", 200)
        configure = event("PUT", "configure-replication", 200)
        metadata = event("PUT", "bucket-meta", 200)
        prefix = [probe, blocked]
        check_requests(prefix)
        check_requests([*prefix, check, make])
        check_requests([*prefix, dict(probe, phase="restored"), check, make, metadata, configure], complete=True)
        for events in (
            [probe, dict(make, phase="replacement")],
            [*prefix, dict(configure, phase="replacement"), check, make, configure],
            [*prefix, make, configure],
            [*prefix, dict(check, signed=False), make, configure],
            [*prefix, check, dict(configure, status=404), make, configure],
            [*prefix, check, configure, make],
            [*prefix, check, make, configure, check, configure],
            [*prefix, check, make, metadata, dict(configure, status=503)],
            [*prefix, check, make, configure, {"phase": "restored", "error": "relay failed"}],
        ):
            with self.subTest(events=events), self.assertRaises(AssertionError):
                check_requests(events)
        for incomplete in (prefix, [*prefix, check], [*prefix, check, make]):
            with self.subTest(incomplete=incomplete), self.assertRaises(AssertionError):
                check_requests(incomplete, complete=True)

    def test_retry_order_releases_listener_on_failure(self) -> None:
        import socket
        from scripts.validation_replication.retry_order import relay

        site = types.SimpleNamespace(admin_endpoint="http://127.0.0.1:9001")
        with self.assertRaisesRegex(RuntimeError, "interrupted"):
            with relay(site, site, "bucket") as server:
                port = server.server_port
                raise RuntimeError("interrupted")
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", port))

    def test_registration_loss_only_moves_a_stopped_private_registry(self) -> None:
        from scripts.validation_replication.registration_loss import RegistrationLoss

        harness = mock.Mock(site_a=types.SimpleNamespace(id="site-a"), site_b=types.SimpleNamespace(id="site-b"))
        pair = RegistrationLoss(harness)
        self.addCleanup(pair.close)
        directory = pair.config(harness.site_a)
        table = directory / "admin-endpoints.json"
        floor = directory / "admin-required-revisions.json/xl.meta"
        floor.parent.mkdir(parents=True)
        floor.write_bytes(b"floor")
        with tempfile.TemporaryDirectory() as external:
            marker = Path(external) / "xl.meta"
            marker.write_bytes(b"external")
            table.symlink_to(external, target_is_directory=True)
            with self.assertRaises(RuntimeError):
                pair.switch_table()
            self.assertEqual(marker.read_bytes(), b"external")
            self.assertTrue(table.is_symlink())
            table.unlink()
        table.mkdir()
        (table / "xl.meta").write_bytes(b"original")
        pair.instances.callback(lambda: self.assertTrue(table.is_dir(), "stop before moving the registry"))
        pair.start = mock.Mock()
        pair.switch_table()
        self.assertFalse(table.exists())
        table.mkdir()
        (table / "xl.meta").write_bytes(b"later")
        pair.switch_table(restore_old=True)
        self.assertEqual((table / "xl.meta").read_bytes(), b"original")
        self.assertEqual(floor.read_bytes(), b"floor")
        self.assertEqual(pair.start.call_count, 2)

    def test_registration_loss_rejects_false_success_and_write_before_error(self) -> None:
        from scripts.validation_replication.registration_loss import RegistrationLoss

        harness = mock.Mock(
            site_a=types.SimpleNamespace(id="site-a"),
            site_b=types.SimpleNamespace(id="site-b", endpoint="http://127.0.0.1:9200"),
        )
        harness.site_peer.return_value = {"deploymentID": "target", "name": "other"}
        pair = RegistrationLoss(harness)
        self.addCleanup(pair.close)
        pair.deployments = {"site-a": "source", "site-b": "target"}
        missing = (412, {}, b"missing or stale")
        plan = (200, {}, b'{"status":"planned","removedDeploymentIds":["target"],"operationId":"id","preflightToken":"proof"}')
        baseline = {"site-a": {"peers": [], "state": "initial"}}
        for scenario in ("normal", "wrote-first", "wrong-error", "remove-succeeded", "changed-preview"):
            with self.subTest(scenario=scenario):
                writes = [missing] * 5
                snapshots = [baseline] * 7
                if scenario == "wrote-first":
                    snapshots[2] = {"site-a": {"peers": [], "state": "changed"}}
                if scenario == "wrong-error":
                    writes[1] = (412, {}, b"incorrect preflight")
                if scenario == "remove-succeeded":
                    writes[-1] = (200, {}, b"success")
                if scenario == "changed-preview":
                    snapshots[1] = {}
                pair.snapshot = mock.Mock(side_effect=snapshots)
                harness.admin_request = mock.Mock(side_effect=[missing, missing, plan, *writes])
                if scenario != "normal":
                    with self.assertRaises(AssertionError):
                        pair.check_rejections("missing", "bucket")
                    continue
                result = pair.check_rejections("missing", "bucket")
                self.assertEqual(result, {action: 412 for action in ("rename", "sync", "ilm", "remove", "execute")})
                self.assertEqual(harness.admin_request.call_args.kwargs["payload"], {
                    "mode": "execute", "sites": ["other"], "operationId": "id", "preflightToken": "proof",
                })

    def test_site_management_outage_uses_exact_versions_and_restores_on_failure(self) -> None:
        import io
        import urllib.error

        case_id = "site-replication.outage-recovery"
        baseline = [{"Key": "outage-retry", "Value": "before-disconnect"}]
        updated = [{"Key": "outage-retry", "Value": "during-disconnect"}]
        with replication_behavior() as rb:
            errors = {
                "unchanged": None,
                "wrong-arn": "target ARNs changed",
                "rotated": None,
                "stale-route": "deferred replay",
                "skipped-revision": "deferred replay",
                "early-drain": "deferred replay",
                "late-rotation": "registration changed",
                "late-arn": "target ARNs changed during replay",
            }
            for scenario, error in errors.items():
                with self.subTest(scenario=scenario):
                    rotation = scenario not in ("unchanged", "wrong-arn")
                    harness = rb.ReplicationHarness.__new__(rb.ReplicationHarness)
                    harness.args = types.SimpleNamespace(
                        site_outage_mode="management-only",
                        management_disconnect_hook='["disconnect"]',
                        management_restore_hook='["restore"]',
                        management_rotation_check_hook='["check"]' if rotation else None,
                    )
                    harness.site_a = object()
                    harness.site_b = types.SimpleNamespace(endpoint="http://b:9000", admin_endpoint="http://b:9001")
                    harness.client_a, harness.client_b = mock.Mock(), mock.Mock()
                    harness.create_site_bucket = mock.Mock(return_value="case-bucket")
                    harness.enable_versioning = mock.Mock()
                    harness.wait_versioning = mock.Mock()
                    harness.save_json = mock.Mock(side_effect=lambda _case, name, _detail: name)
                    harness.hook = mock.Mock(side_effect=lambda _case, name, _cmd: name)

                    def wait_once(_case, label, probe, **_kwargs):
                        complete, detail = probe()
                        self.assertTrue(complete, f"{label}: {detail}")
                        return detail

                    harness.wait_until = wait_once
                    pending = {"retryStats": {"pending": 1}}
                    replayed = {"retryStats": {"pending": 0, "lastError": "snapshot replayed"}}
                    peer = {"sites": [{"deploymentID": "peer-b", "endpoint": harness.site_b.endpoint}]}
                    snapshots = [
                        {}, peer, urllib.error.URLError("offline"), pending,
                        urllib.error.URLError("offline"), {},
                    ]
                    if rotation:
                        original = {
                            "deploymentId": "peer-b", "dataEndpoint": harness.site_b.endpoint,
                            "adminEndpoint": harness.site_b.admin_endpoint, "revision": 2,
                        }
                        rotated = dict(original, adminEndpoint="http://b:9010", revision=3)
                        if scenario == "stale-route":
                            rotated["adminEndpoint"] = original["adminEndpoint"]
                        if scenario == "skipped-revision":
                            rotated["revision"] = 4
                        final = original if scenario == "late-rotation" else rotated
                        harness.admin_request = mock.Mock(side_effect=[
                            (200, {}, json.dumps(binding).encode()) for binding in (original, rotated, final)
                        ])
                        snapshots.append({**peer, **(replayed if scenario == "early-drain" else pending)})
                    harness.site_info = mock.Mock(side_effect=[*snapshots, replayed, peer])

                    def config(arn):
                        return {"ReplicationConfiguration": {"Rules": [{"Destination": {"Bucket": arn}}]}}

                    harness.client_a.get_bucket_replication.side_effect = [
                        config("arn:target-b"),
                        config("arn:changed" if scenario == "wrong-arn" else "arn:target-b"),
                        config("arn:changed" if scenario == "late-arn" else "arn:target-b"),
                    ]
                    harness.client_b.get_bucket_replication.return_value = config("arn:target-a")
                    harness.client_a.get_bucket_tagging.return_value = {"TagSet": updated}
                    harness.client_b.get_bucket_tagging.side_effect = [
                        {"TagSet": baseline}, {"TagSet": baseline}, {"TagSet": updated},
                    ]
                    harness.client_a.put_object.return_value = {"VersionId": "version-a"}
                    harness.client_b.put_object.return_value = {"VersionId": "version-b"}
                    harness.client_a.get_object.return_value = {
                        "VersionId": "version-b", "Body": io.BytesIO(b"management outage b-to-a"),
                    }
                    harness.client_b.get_object.return_value = {
                        "VersionId": "version-a", "Body": io.BytesIO(b"management outage a-to-b"),
                    }
                    if error:
                        with self.assertRaisesRegex(AssertionError, error):
                            harness.case_site_outage_recovery(case_id)
                    else:
                        evidence = harness.case_site_outage_recovery(case_id)
                        self.assertIn("management-recovery-replay.json", evidence)
                        if rotation:
                            self.assertIn("management-rotation.json", evidence)
                            self.assertIn("management-rotation-check", evidence)
                            self.assertEqual(harness.admin_request.call_args_list, [
                                mock.call(harness.site_a, "GET", "site-replication/admin-endpoint",
                                          query="deploymentId=peer-b")
                            ] * 3)
                        harness.client_a.get_object.assert_called_once_with(
                            Bucket="case-bucket", Key="outage/b-to-a.txt", VersionId="version-b",
                        )
                    harness.client_b.get_object.assert_called_once_with(
                        Bucket="case-bucket", Key="outage/a-to-b.txt", VersionId="version-a",
                    )
                    hooks = [
                        mock.call(case_id, "management-disconnect", '["disconnect"]'),
                        mock.call(case_id, "management-restore", '["restore"]'),
                    ]
                    if rotation and not error:
                        hooks.append(mock.call(case_id, "management-rotation-check", '["check"]'))
                    self.assertEqual(harness.hook.call_args_list, hooks)

    def test_management_rotation_counts_only_successful_metadata_puts_per_origin(self) -> None:
        request = '127.0.0.1 - - [11/Jul/2026:13:14:15 +0000] "PUT /rustfs/admin/v3/site-replication/peer/bucket-meta HTTP/1.1" 200 0\n'
        with tempfile.TemporaryDirectory() as folder:
            old, new = Path(folder) / "old", Path(folder) / "new"
            old.write_text(request + request.replace("PUT", "GET"))
            replay = request + request.replace("/rustfs/", "/minio/").replace(" HTTP/", "?x=1 HTTP/")
            new.write_text(replay)
            self.assertEqual(verify_rotation(old, new), (1, 2))
            with self.assertRaisesRegex(ValueError, "independent"):
                verify_rotation(old, old)
            for previous, replacement in (
                (request * 2, replay), ("", replay), (request, request),
                (request + request.replace(" 200 ", " 503 "), replay), (request, "malformed"),
            ):
                with self.subTest(previous=len(previous), replacement=len(replacement)):
                    old.write_text(previous)
                    new.write_text(replacement)
                    with self.assertRaises(ValueError):
                        verify_rotation(old, new)

    def test_management_rotation_guard_is_bounded_and_fails_on_stale_traffic(self) -> None:
        import subprocess

        with replication_behavior() as rb:
            harness = rb.ReplicationHarness.__new__(rb.ReplicationHarness)
            harness.args = types.SimpleNamespace(management_rotation_check_hook='["check"]')
            harness.save_text = mock.Mock()
            with mock.patch.object(rb.subprocess, "run") as run:
                run.side_effect = subprocess.TimeoutExpired(["restore"], 660)
                with self.assertRaisesRegex(RuntimeError, "management-restore hook timed out"):
                    harness.hook("case", "management-restore", '["restore"]')
                self.assertEqual(run.call_args.kwargs["timeout"], 660)
                run.side_effect = None
                run.return_value = subprocess.CompletedProcess(["check"], 1, "extra delivery to old route")
                with self.assertRaisesRegex(RuntimeError, "management-rotation-check hook exited 1"):
                    harness.hook("case", "management-rotation-check", '["check"]')
                self.assertEqual(run.call_args.kwargs["timeout"], 30)
                harness.save_text.assert_called_once_with(
                    "case", "management-rotation-check.log", "extra delivery to old route",
                )

    def test_catalog_and_fixture_selection(self) -> None:
        self.assertEqual(18, len(BUCKET_CASE_IDS))
        self.assertEqual(20, len(SITE_CASE_IDS))
        self.assertEqual(16, len(SITE_GROUP_ACTIVE_CASE_IDS))
        self.assertNotIn("site-replication.unconfigured-info", SITE_GROUP_ACTIVE_CASE_IDS)
        self.assertIn("site-replication.bucket-create", SITE_GROUP_ACTIVE_CASE_IDS)

    def test_pass_requires_case_fixture_and_isolation(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            case_id = "site-replication.bucket-create"
            (root / "proof.json").write_text("{}", encoding="utf-8")
            result = {"status": {"state": "pass", "cases": [{
                "id": case_id, "state": "pass", "evidence": ["proof.json"],
            }]}}
            manifest = {"executionPlan": {"scoredCases": [case_id]},
                        "isolationOutcome": {"state": "pass", "trackedBuckets": []},
                        "fixtureOutcomes": [{"state": "pass"}]}
            (root / "result.json").write_text(json.dumps(result), encoding="utf-8")
            (root / "run-manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
            verify(case_id, root)
            manifest["fixtureOutcomes"][0]["state"] = "infra_error"
            (root / "run-manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "fixture"):
                verify(case_id, root)

    def test_version_inventory_filters_one_key_and_preserves_marker_state(self) -> None:
        response = {
            "Versions": [
                {"Key": "object.txt", "VersionId": "v2", "IsLatest": True, "Size": 2},
                {"Key": "other.txt", "VersionId": "other"},
                {"Key": "object.txt", "VersionId": "v1", "IsLatest": False, "Size": 1},
            ],
            "DeleteMarkers": [
                {"Key": "object.txt", "VersionId": "m1", "IsLatest": False},
                {"Key": "other.txt", "VersionId": "m-other"},
            ],
        }
        self.assertEqual(
            ["v1", "v2"],
            [item["versionId"] for item in version_inventory(response, key="object.txt")["versions"]],
        )
        self.assertEqual(
            ["m1"],
            [item["versionId"] for item in version_inventory(response, key="object.txt")["deleteMarkers"]],
        )

    def test_version_inventory_rejects_extra_versions_and_markers(self) -> None:
        response = {
            "Versions": [{"Key": "object.txt", "VersionId": "v1"}],
            "DeleteMarkers": [{"Key": "object.txt", "VersionId": "m1"}],
        }
        require_version_ids(
            response,
            key="object.txt",
            versions=["v1"],
            delete_markers=["m1"],
        )
        with self.assertRaisesRegex(AssertionError, "version inventory mismatch"):
            require_version_ids(response, key="object.txt", versions=["v1", "v2"])
        with self.assertRaisesRegex(AssertionError, "version inventory mismatch"):
            require_version_ids(response, key="object.txt", versions=["v1"])

    def test_version_inventory_rejects_truncated_listing(self) -> None:
        with self.assertRaisesRegex(AssertionError, "truncated"):
            version_inventory({"IsTruncated": True}, key="object.txt")

    def test_cleanup_observes_empty_inventory_after_last_version_delete(self) -> None:
        with replication_behavior() as rb:
            harness = rb.ReplicationHarness.__new__(rb.ReplicationHarness)
            client = mock.Mock()
            client.list_multipart_uploads.return_value = {"Uploads": [], "IsTruncated": False}
            versions = mock.Mock()
            versions.paginate.side_effect = [
                [{"Versions": [{"Key": "object", "VersionId": "v1"}]}], [{}],
            ]
            objects = mock.Mock()
            objects.paginate.return_value = [{}]
            client.get_paginator.side_effect = {
                "list_object_versions": versions, "list_objects_v2": objects,
            }.__getitem__
            client.delete_objects.return_value = {}
            with mock.patch.object(rb.time, "monotonic", side_effect=[0, 0, 31, 31]):
                self.assertTrue(harness.cleanup_bucket_contents(client, "source"))
            client.delete_objects.assert_called_once_with(
                Bucket="source", Delete={"Objects": [{"Key": "object", "VersionId": "v1"}], "Quiet": True},
            )
            self.assertEqual(versions.paginate.call_count, 2)
            self.assertEqual(objects.paginate.call_count, 2)

    def test_cleanup_does_not_treat_truncated_upload_listing_as_empty(self) -> None:
        with replication_behavior() as rb:
            harness = rb.ReplicationHarness.__new__(rb.ReplicationHarness)
            client = mock.Mock()
            client.list_multipart_uploads.return_value = {"Uploads": [], "IsTruncated": True}
            client.get_paginator.return_value.paginate.return_value = [{}]
            with mock.patch.object(rb.time, "monotonic", side_effect=[0, 0, 31, 31]), \
                 self.assertRaises(rb.BucketCleanupResidual) as failure:
                harness.cleanup_bucket_contents(client, "source")
            self.assertTrue(failure.exception.inventory["multipartUploadsTruncated"])

    def test_cleanup_rejects_residual_or_incomplete_final_inventory(self) -> None:
        empty = {"multipartUploads": [], "multipartUploadsTruncated": False,
                 "versions": 0, "deleteMarkers": 0, "objects": 0}
        with replication_behavior() as rb:
            harness = rb.ReplicationHarness.__new__(rb.ReplicationHarness)
            for key, value in (("multipartUploads", [{"key": "unfinished"}]), ("multipartUploadsTruncated", True),
                               ("versions", 1), ("deleteMarkers", 1), ("objects", 1),
                               ("multipartUploads", None), ("versions", None), ("objects", None)):
                with self.subTest(key=key, value=value):
                    inventory = dict(empty)
                    if value is None:
                        del inventory[key]
                    else:
                        inventory[key] = value
                    harness.inspect_bucket_cleanup_inventory = mock.Mock(return_value=inventory)
                    with mock.patch.object(rb.time, "monotonic", side_effect=[0, 31]), \
                         self.assertRaises(rb.BucketCleanupResidual) as failure:
                        harness.cleanup_bucket_contents(mock.Mock(), "source")
                    self.assertEqual(failure.exception.inventory, inventory)

    def test_site_resync_fails_when_state_is_failed(self) -> None:
        with replication_behavior() as rb:

            for states in (["failed"], ["running", "failed"]):
                with self.subTest(states=states):
                    behavior = rb.ReplicationHarness.__new__(rb.ReplicationHarness)
                    behavior.site_a = types.SimpleNamespace(endpoint="http://site-a:9000")
                    behavior.site_b = types.SimpleNamespace(endpoint="http://site-b:9000")
                    behavior.site_info = lambda _site: {"sites": []}
                    behavior.site_peer = lambda _info, _ep: {"name": "site-b"}
                    behavior.save_json = lambda _cid, name, _data: name
                    idx = {"n": 0}

                    def fake_admin(_site, _method, _path, query="", payload=None):
                        if query == "operation=start":
                            return 200, {}, json.dumps({"id": "op-1"}).encode()
                        if query == "operation=cancel":
                            return 200, {}, json.dumps({"id": "op-1", "state": "cancelling"}).encode()
                        state = states[min(idx["n"], len(states) - 1)]
                        idx["n"] += 1
                        return 200, {}, json.dumps({"id": "op-1", "state": state}).encode()

                    behavior.admin_request = fake_admin
                    behavior.wait_until = lambda _cid, _label, probe, **_kw: probe()[1]
                    with self.assertRaisesRegex(AssertionError, "failed"):
                        behavior.case_site_resync("site-replication.resync")

    def test_delete_cancel_retry_convergence_verifies_unwedged_in_flight(self) -> None:
        import io
        with replication_behavior() as rb:
            for stuck in (None, "version", "marker"):
                with self.subTest(stuck=stuck):
                    src_store: dict[str, list[tuple[str, bytes, bool]]] = {}
                    dst_store: dict[str, list[tuple[str, bytes, bool]]] = {}
                    counter = {"n": 0}

                    class FakeReplicationS3:
                        def __init__(self, store, mirror=None):
                            self.store = store
                            self.mirror = mirror

                        def put_object(self, *, Bucket, Key, Body):
                            counter["n"] += 1
                            vid = f"v{counter['n']}"
                            self.store.setdefault(Key, []).append((vid, Body, False))
                            if self.mirror is not None:
                                self.mirror.setdefault(Key, []).append((vid, Body, False))
                            return {"VersionId": vid}

                        def get_object(self, *, Bucket, Key, VersionId=None):
                            rows = [r for r in self.store.get(Key, []) if VersionId is None or r[0] == VersionId]
                            return {"Body": io.BytesIO(rows[-1][1])}

                        def delete_objects(self, *, Bucket, Delete):
                            deleted = []
                            for obj in Delete["Objects"]:
                                key, vid = obj["Key"], obj["VersionId"]
                                self.store[key] = [r for r in self.store.get(key, []) if r[0] != vid]
                                if self.mirror is not None:
                                    self.mirror[key] = [r for r in self.mirror.get(key, []) if r[0] != vid]
                                deleted.append(dict(obj))
                            return {"Deleted": deleted, "Errors": []}

                        def delete_object(self, *, Bucket, Key, VersionId=None):
                            if VersionId is None:
                                counter["n"] += 1
                                mid = f"m{counter['n']}"
                                self.store.setdefault(Key, []).append((mid, b"", True))
                                if self.mirror is not None:
                                    self.mirror.setdefault(Key, []).append((mid, b"", True))
                                return {"DeleteMarker": True, "VersionId": mid}
                            self.store[Key] = [r for r in self.store.get(Key, []) if r[0] != VersionId]
                            kind = "marker" if VersionId.startswith("m") else "version"
                            if self.mirror is not None and stuck != kind:
                                self.mirror[Key] = [r for r in self.mirror.get(Key, []) if r[0] != VersionId]
                            return {"VersionId": VersionId}

                        def list_object_versions(self, *, Bucket, Prefix=""):
                            versions, markers = [], []
                            for key, rows in self.store.items():
                                if key.startswith(Prefix):
                                    for vid, _, is_marker in rows:
                                        (markers if is_marker else versions).append({"Key": key, "VersionId": vid})
                            return {"Versions": versions, "DeleteMarkers": markers, "IsTruncated": False}

                    harness = rb.ReplicationHarness.__new__(rb.ReplicationHarness)
                    harness.args = types.SimpleNamespace(site_b_stop_hook=None, site_b_start_hook=None)
                    harness.client_a = FakeReplicationS3(src_store, mirror=dst_store)
                    harness.client_b = FakeReplicationS3(dst_store)
                    harness.setup_bucket_replication = mock.Mock(return_value=("src-b", "dst-b", "arn"))
                    harness.wait_object = mock.Mock()
                    harness.save_json = mock.Mock(return_value="delete-cancel-retry-final.json")

                    def wait_once(_cid, desc, probe, **_kw):
                        ok, detail = probe()
                        if not ok:
                            raise AssertionError(f"timed out waiting for {desc}; last={detail}")
                        return detail

                    harness.wait_until = wait_once
                    self.assertIn("bucket-replication.delete-cancel-retry-convergence", harness.case_functions())
                    if stuck:
                        expected = "not wedged in_flight" if stuck == "version" else "delete cancel-retry convergence"
                        with self.assertRaisesRegex(AssertionError, expected):
                            harness.case_bucket_delete_cancel_retry_convergence(
                                "bucket-replication.delete-cancel-retry-convergence"
                            )
                    else:
                        evidence = harness.case_bucket_delete_cancel_retry_convergence(
                            "bucket-replication.delete-cancel-retry-convergence"
                        )
                        self.assertEqual(evidence, ["delete-cancel-retry-final.json"])
                        payload = harness.save_json.call_args.args[2]
                        self.assertEqual(len(payload["converged"]), 4)
                        self.assertTrue(payload["v3DeletedVersionId"].startswith("v"))


if __name__ == "__main__":
    unittest.main()
