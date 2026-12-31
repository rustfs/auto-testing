"""Bind every status and cancellation to the exact V5 Heal admission."""

import copy
import json
import unittest
from types import SimpleNamespace
from uuid import uuid4

from scripts.validation_heal import heal_probe as probe


class HealJobTests(unittest.TestCase):
    def setUp(self):
        self.binding = {"bucketPrefix": "rv-heal-test"}
        self.target = "heal/rv-heal-test/a%2Fb%20%2B%252F"
        fields, expected = probe.heal_job_request(self.binding, self.target, [], b'{"scanMode": 2}')
        method, path, query, body = fields
        self.assertEqual((method, path, query[0][0]), ("POST", "/rustfs/admin/v5/healJobs", "requestId"))
        self.assertEqual(json.loads(body), {"bucket": "rv-heal-test", "prefix": "a/b +%2F",
                                            "options": {"scanMode": 2}, "requireNew": True})
        self.resource = {"name": "healJobs/" + str(uuid4()), "etag": '"' + "d" * 64 + '"',
                         "taskIdDigest": "c" * 64, "bucket": "rv-heal-test", "prefix": "a/b +%2F"}
        evidence = {"httpStatus": 200, "path": path, "response": self.resource}
        self.handle = probe.heal_job_response(evidence, expected)["response"]["jobId"]

    def test_only_explicit_duplicate_admission_can_merge_and_null_selectors_are_omitted(self):
        for allow_merge in (False, True):
            fields, _ = probe.heal_job_request(self.binding, self.target, [],
                                              b'{"pool":null,"set":null,"scanMode":2}', allow_merge=allow_merge)
            body = json.loads(fields[3])
            self.assertEqual(body["options"], {"scanMode": 2})
            self.assertIs(body["requireNew"], not allow_merge)
        with self.assertRaises(ValueError):
            probe.heal_job_request(self.binding, "heal/", [], b"{}", allow_merge=True)

    def test_status_and_cancel(self):
        query = [("jobId", copy.deepcopy(self.handle))]
        fields, expected = probe.heal_job_request(self.binding, self.target, query, b"")
        path = "/rustfs/admin/v5/" + self.resource["name"]
        self.assertEqual(fields, ("GET", path, [("view", "EXECUTION")], b""))
        current = dict(self.resource, resultsTruncated=False, progress={"state": "SUCCEEDED",
                       "executionComplete": True, "coverageComplete": True},
                       outcome={"execution": {"state": "completed"}, "coverage": "complete"})
        evidence = {"httpStatus": 200, "path": path, "response": current}
        result = probe.heal_job_response(evidence, expected)
        self.assertEqual(result["response"]["summary"], "finished")
        self.assertIs(result["wireResponse"], current)
        for key, value in (("etag", '"' + "e" * 64 + '"'), ("taskIdDigest", "a" * 64), ("bucket", "other"),
                           ("prefix", "wrong"), ("name", "healJobs/" + str(uuid4())),
                           ("progress", dict(current["progress"], coverageComplete=False))):
            with self.subTest(key=key), self.assertRaises(ValueError):
                probe.heal_job_response(dict(evidence, response=dict(current, **{key: value})), expected)
        fields, _ = probe.heal_job_request(self.binding, self.target, query + [("cancel", "true")], b"")
        self.assertEqual(fields[:3], ("POST", path + ":cancel", []))
        self.assertEqual(json.loads(fields[-1])["etag"], self.resource["etag"])

    def test_selector_and_port_cannot_drift(self):
        query = [("jobId", self.handle)]
        for path, control in ((self.target + "x", query), ("heal/foreign", query),
                              (self.target, [("jobId", str(self.handle))]), (self.target, query + [("force", "true")])):
            with self.subTest(path=path), self.assertRaises(ValueError):
                probe.heal_job_request(self.binding, path, control, b"")
        target = SimpleNamespace(binding=self.binding, endpoint="http://localhost:19000", endpoint_name="node")
        for ports in ({}, {"node": 19000}):
            self.binding["managementPorts"] = ports
            with self.assertRaises(ValueError):
                probe.management_origin(target)
        self.binding["managementPorts"] = {"node": 19001}
        self.assertEqual(probe.management_origin(target), "http://localhost:19001")
