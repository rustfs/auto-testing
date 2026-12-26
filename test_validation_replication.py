#!/usr/bin/env python3

import importlib
import json
import sys
import tempfile
import types
import unittest
from contextlib import contextmanager
from pathlib import Path
from unittest import mock

from scripts.validation_replication.case_plan import (
    BUCKET_CASE_IDS, LOCAL_BUCKET_CASE_IDS, SITE_CASE_IDS, SITE_GROUP_ACTIVE_CASE_IDS,
)
from scripts.validation_replication.verify_result import verify
from scripts.validation_replication.oracles import require_version_ids, version_inventory


@contextmanager
def replication_behavior():
    directory = str(Path(__file__).resolve().parent / "scripts/validation_replication")
    with mock.patch.object(sys, "path", [directory, *sys.path]), mock.patch.dict(sys.modules):
        for name in ("case_plan", "oracles", "rc_binary", "replication_metrics",
                     "scripts.validation_replication.replication_behavior"):
            sys.modules.pop(name, None)
        yield importlib.import_module("scripts.validation_replication.replication_behavior")


class ReplicationContractTest(unittest.TestCase):
    def test_catalog_and_fixture_selection(self) -> None:
        self.assertEqual(18, len(BUCKET_CASE_IDS))
        self.assertEqual(20, len(SITE_CASE_IDS))
        self.assertEqual(16, len(SITE_GROUP_ACTIVE_CASE_IDS))
        self.assertNotIn("site-replication.unconfigured-info", SITE_GROUP_ACTIVE_CASE_IDS)
        self.assertIn("site-replication.bucket-create", SITE_GROUP_ACTIVE_CASE_IDS)
        # The slow-link case runs only when selected by ID.
        self.assertEqual(("bucket-replication.slow-link-backlog",), LOCAL_BUCKET_CASE_IDS)
        self.assertNotIn("bucket-replication.slow-link-backlog", BUCKET_CASE_IDS)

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


TC_CLASS_SNAPSHOT = """dev=lo
qdisc htb 5150: root refcnt 2 r2q 10 default 0x99 direct_packets_stat 12 direct_qlen 1000
 Sent 1000 bytes 10 pkt (dropped 0, overlimits 0 requeues 0)
qdisc bfifo 5160: parent 5150:10 limit 192Kb
 Sent {qdisc} bytes 10 pkt (dropped 0, overlimits 0 requeues 0)
class htb 5150:10 root leaf 5160: prio 0 rate 12800Kbit ceil 12800Kbit burst 128Kb cburst 128Kb
 Sent {sent} bytes 9600 pkt (dropped 0, overlimits 0 requeues 0)
 backlog 0b 0p requeues 0
"""


class SlowLinkBacklogTest(unittest.TestCase):
    CASE = "bucket-replication.slow-link-backlog"

    def test_node_output_and_counters_parse(self) -> None:
        with replication_behavior() as rb:
            harness = rb.ReplicationHarness
            nodes = harness.split_node_output("noise\n@@node=vm000\ndev=lo\nx\n@@node=vm001\ndev=eth0\n")
            self.assertEqual({"vm000": "dev=lo\nx", "vm001": "dev=eth0"}, nodes)
            snapshot = {"vm000": TC_CLASS_SNAPSHOT.format(sent=700, qdisc=1),
                        "vm001": TC_CLASS_SNAPSHOT.format(sent=11, qdisc=2)}
            self.assertEqual(711, harness.shaped_bytes(snapshot))
            self.assertEqual(0, harness.shaped_bytes({"vm000": "dev=lo\nqdisc noqueue 0: root"}))
            stats = {"Stats": {"arn:a": {"failed": {"totals": {"count": 2}}},
                               "arn:b": {"failed": {"totals": {"count": 3.0}}}}}
            self.assertEqual(5, harness.replication_failed_count(stats))
            self.assertIsNone(harness.replication_failed_count({"Stats": {}}))
            self.assertIsNone(harness.replication_failed_count([]))

    def run_case(self, rb, **faults):
        """Drive the case against fakes; return (harness, calls, outcome)."""
        objects = rb.SLOW_LINK_OBJECTS
        calls: list[str] = []
        shaped = faults.get("shaped", objects * rb.SLOW_LINK_OBJECT_SIZE)
        snapshots = iter((0, shaped, shaped))

        def link_hook(_case, name, action, *arguments):
            calls.append(action)
            if action == "probe" and faults.get("probe_fails"):
                raise RuntimeError("link-probe link hook exited 1")
            if action == "snapshot":
                return f"{name}.log", {"vm000": TC_CLASS_SNAPSHOT.format(sent=next(snapshots), qdisc=0)}
            if action == "events":
                return f"{name}.log", {"vm000": json.dumps({"offline": faults.get("journal_offline", 0), "failed": 0}),
                                       "vm001": json.dumps({"offline": 0, "failed": 0})}
            return f"{name}.log", {"vm000": "ok"}

        def put_versions(bucket, keys, body_for):
            if keys[0].startswith("backlog/"):
                self.assertEqual(rb.SLOW_LINK_OBJECT_SIZE, len(body_for(keys[0])))
                self.assertNotEqual(body_for(keys[0]), body_for(keys[1]))
            return {key: {"versionId": f"v-{key}", "etag": f"e-{key}"} for key in keys}

        side_done = faults.get("side_count", rb.SLOW_LINK_SIDE_OBJECTS)
        pending_at_side = faults.get("pending_at_side", 3)

        side_counts = iter((side_done, faults.get("side_final", rb.SLOW_LINK_SIDE_OBJECTS)))

        def count_keys(_client, _bucket, prefix):
            return next(side_counts) if prefix == "side/" else pending_at_side

        samples = iter([
            {"failed": 0, "online": [True], "replicated": 40},
            {"failed": faults.get("failed", 0), "online": [faults.get("online", True)], "replicated": objects},
        ])

        class Client:
            def head_object(self, *, Bucket, Key, VersionId):
                return {"ETag": f"e-{Key}", "ReplicationStatus": faults.get("status", "COMPLETED")}

        harness = rb.ReplicationHarness.__new__(rb.ReplicationHarness)
        harness.args = types.SimpleNamespace(timeout=1, poll_interval=0)
        harness.client_a = harness.client_b = Client()
        harness.events = mock.Mock()
        harness.link_hook = link_hook
        harness.put_versions = put_versions
        harness.count_keys = count_keys
        harness.link_sample = lambda *_args: next(samples)
        harness.setup_bucket_replication = mock.Mock(side_effect=[("src", "dst", {}), ("side-src", "side-dst", {})])
        harness.save_json = lambda _case, name, _value: name

        with mock.patch.object(rb, "SLOW_LINK_SAMPLE_INTERVAL", 0), \
                mock.patch.object(rb, "SLOW_LINK_SIDE_DEADLINE", 0), \
                mock.patch.object(rb, "SLOW_LINK_OBJECT_SIZE", 64):
            try:
                outcome = harness.case_bucket_slow_link_backlog(self.CASE)
            except Exception as exc:  # noqa: BLE001 - the outcome is asserted by callers
                outcome = exc
        return harness, calls, outcome

    def test_healthy_backlog_passes_and_removes_the_shaper(self) -> None:
        with replication_behavior() as rb:
            harness, calls, outcome = self.run_case(rb)
            self.assertIsInstance(outcome, list, outcome)
            # A few small versions may share a worker with a running slow upload.
            self.assertIsInstance(self.run_case(rb, side_count=rb.SLOW_LINK_SIDE_MINIMUM)[2], list)
            self.assertIn("slow-link-summary.json", outcome)
            self.assertEqual(["probe", "shape", "snapshot", "snapshot", "unshape", "events"], calls)
            self.assertIn(self.CASE, harness.case_functions())
            loopback = harness.setup_bucket_replication.call_args_list[1].kwargs
            self.assertEqual({"roles": ("side-src", "side-dst"), "loopback": True}, loopback)

    def test_failures_offline_marks_and_journal_skips_fail_the_case(self) -> None:
        with replication_behavior() as rb:
            for faults, message in (
                ({"failed": 3}, "counted 3 failures"),
                ({"online": False}, "reported offline"),
                ({"journal_offline": 2}, "2 target_offline skips"),
                ({"status": "FAILED"}, "reports FAILED"),
                ({"side_count": rb.SLOW_LINK_SIDE_MINIMUM - 1}, "unshaped target received 39 of 50"),
                ({"side_count": 49, "side_final": 49}, "still has 49 of 50"),
            ):
                with self.subTest(faults=faults):
                    _, calls, outcome = self.run_case(rb, **faults)
                    self.assertIsInstance(outcome, AssertionError)
                    self.assertIn(message, str(outcome))
                    # Both snapshots are kept and the shaper goes either way.
                    self.assertEqual(2, calls.count("snapshot"))
                    self.assertLess(max(i for i, c in enumerate(calls) if c == "snapshot"), calls.index("unshape"))

    def test_unusable_environment_is_a_precondition_error(self) -> None:
        with replication_behavior() as rb:
            _, calls, outcome = self.run_case(rb, probe_fails=True)
            self.assertIsInstance(outcome, rb.PreconditionError)
            self.assertEqual(["probe"], calls)
            for faults, message in (
                ({"pending_at_side": rb.SLOW_LINK_OBJECTS}, "was not slow"),
                ({"shaped": 10}, "did not use the shaped path"),
            ):
                with self.subTest(faults=faults):
                    _, calls, outcome = self.run_case(rb, **faults)
                    self.assertIsInstance(outcome, rb.PreconditionError)
                    self.assertIn(message, str(outcome))
                    self.assertIn("unshape", calls)


if __name__ == "__main__":
    unittest.main()
