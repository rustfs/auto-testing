"""Check signed Heal window identity, sequence and scope boundaries."""

import hashlib
import json
import unittest
from uuid import uuid4

from scripts.validation_heal import heal_probe as probe


class V5WindowTest(unittest.TestCase):
    def setUp(self):
        self.task = str(uuid4())
        self.handle = probe.HealJobId(str(uuid4()), '"' + 'a' * 64 + '"', hashlib.sha256(self.task.encode()).hexdigest())
        self.handle.bucket, self.handle.prefix = "rv-heal-window", "items/"
        self.target = "heal/" + self.handle.bucket + "/" + self.handle.prefix
        self.binding = {"bucketPrefix": self.handle.bucket}
        self.item = {"bucket": self.handle.bucket, "object": "items/one", "versionId": "", "objectSize": "9"}

    def test_durable_identity_survives_log_rotation(self):
        from unittest.mock import Mock
        fleet = Mock(nodes=["node1"])
        admission = {"response": {"jobId": self.handle}}
        fleet.remote.side_effect = [{"journal": "rotated"}, {"readOnly": True, "taskId": self.task}]
        job = probe.admitted_journal_task(fleet, admission, scoped=True)
        self.assertEqual(job, self.task)
        self.assertIs(job.job, self.handle)
        fleet.remote.assert_called_with("node1", "task-records", taskIdDigest=self.handle.digest)
        fleet.remote.side_effect = [{"journal": "rotated"}, {"readOnly": True, "taskId": str(uuid4())}]
        with self.assertRaises(ValueError):
            probe.admitted_journal_task(fleet, admission, scoped=True)

    def test_read_and_cancel_use_resource_and_original_revision(self):
        query = [("jobId", self.handle)]
        (method, path, params, payload), _ = probe.heal_job_request(
            self.binding, self.target, query + [("afterSequence", "7")], b"")
        self.assertEqual((method, path, params, payload), ("GET", "/rustfs/admin/v5/healJobs/" + self.handle,
                         [("view", "EXECUTION"), ("afterSequence", "7")], b""))
        (method, cancel, params, payload), _ = probe.heal_job_request(
            self.binding, self.target, query + [("cancel", "true")], b"")
        self.assertEqual((method, cancel, params), ("POST", path + ":cancel", []))
        self.assertEqual(json.loads(payload)["etag"], self.handle.etag)
        for value in ("", "01", "-1", "1.0", str(2**64), True):
            with self.subTest(value=value), self.assertRaises(ValueError):
                probe.heal_job_request(self.binding, self.target, query + [("afterSequence", value)], b"")
        with self.assertRaises(ValueError):
            probe.heal_job_request(self.binding, self.target + "other", query, b"")
        self.assertEqual(probe.JournalTask(self.task, self.handle).job, self.handle)
        with self.assertRaises(ValueError):
            probe.JournalTask(str(uuid4()), self.handle)

    def test_retention_gap_and_exact_object_scope(self):
        def read(**overrides):
            row = dict(minSeq="3", nextSeq="4", truncated=True, items=[self.item])
            return probe.result_window({"resultWindow": {**row, **overrides}}, self.handle, 0)
        self.assertEqual(read()["items"], [{**self.item, "objectSize": 9}])
        self.assertEqual(read(minSeq="0", nextSeq="0", items=[], truncated=False)["returnedCount"], 0)
        for change in (dict(truncated=False), dict(nextSeq="2"), dict(returnedCount=1),
                       dict(items=[{**self.item, "bucket": "other"}]), dict(items=[{**self.item, "object": "elsewhere"}]),
                       dict(items=[{**self.item, "objectSize": "-1"}]), dict(items=[{**self.item, "drives": []}])):
            with self.subTest(change=change), self.assertRaises(ValueError):
                read(**change)

    def test_oversize_and_malformed_requests_have_distinct_refusals(self):
        for code, status, reason in ((400, "INVALID_ARGUMENT", "INVALID_REQUEST"),
                                     (413, "RESOURCE_EXHAUSTED", "PAYLOAD_TOO_LARGE")):
            details = [{"domain": "admin.rustfs.com", "reason": reason}]
            observed = {"httpStatus": code, "response": {"error": dict(code=code, status=status, details=details)}}
            probe.require_invalid_job(observed, oversize=code == 413)
            with self.assertRaises(ValueError):
                probe.require_invalid_job(observed, oversize=code != 413)

    def test_root_accepts_counts_only(self):
        self.handle.bucket, self.handle.prefix = "", ""
        row = dict(minSeq="1", nextSeq="2", truncated=False, returnedCount=1)
        self.assertEqual(probe.result_window({"resultWindow": row}, self.handle, 0)["returnedCount"], 1)
        for change in (dict(items=[self.item]), dict(returnedCount=True), dict(returnedCount=0)):
            with self.subTest(change=change), self.assertRaises(ValueError):
                probe.result_window({"resultWindow": {**row, **change}}, self.handle, 0)
