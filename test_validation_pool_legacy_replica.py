"""Regression checks for the split-listener historical replica gate."""

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import MagicMock, Mock
from urllib.parse import parse_qs, unquote, urlsplit
from uuid import UUID

from botocore.credentials import Credentials
from scripts.validation_pool import legacy_replica_batch as gate


class LegacyReplicaGateTests(unittest.TestCase):
    def test_fixture_signs_both_admin_protocols_and_keeps_health_probes_unsigned(self):
        fixture = gate.pool.Fixture.__new__(gate.pool.Fixture)
        fixture.credentials = Credentials("fixture-key", "fixture-secret")
        fixture.http = Mock()
        response = MagicMock(code=200)
        response.read.return_value = b"{}"
        fixture.http.open.return_value = response
        for path, signed in (("/rustfs/admin/v5/cluster", True), ("/rustfs/admin/v3/storageinfo", True),
                             ("/health/ready", False)):
            with self.subTest(path=path):
                self.assertEqual(fixture.request("http://127.0.0.1:9001", "GET", path), (200, "{}"))
                call = fixture.http.open.call_args
                self.assertEqual(call.args[0].has_header("Authorization"), signed)
                self.assertEqual(call.kwargs["timeout"], 90 if signed else 2)

    def test_only_the_existing_site_is_bound_and_the_original_arn_survives(self):
        cluster = Mock(secret="fixture-secret", credentials=Credentials("fixture-key", "fixture-secret"))
        cluster.endpoint.return_value = "http://127.0.0.1:19001"
        arn = "arn:minio:replication::historical:batch-audit-target"
        target = {"arn": arn, "name": f"buckets/{gate.SOURCE}/replicationTargets/{arn}", "etag": '"old"',
                  "source": {"endpoint": "http://node2:9000", "bucket": gate.TARGET}}
        cluster.request.side_effect = [
            (200, json.dumps({"replicationTargets": [target]})),
            (200, json.dumps({"arn": arn, "options": {"adminEndpoint": "http://node2:9001"}})),
        ]
        self.assertEqual(gate.bind_repair_admin(cluster, arn), cluster.endpoint.return_value)
        cluster.endpoint.assert_called_once_with(1, 9001)
        listing, update = cluster.request.call_args_list
        self.assertEqual(listing.args, (cluster.endpoint.return_value, "GET",
                                        f"/rustfs/admin/v5/buckets/{gate.SOURCE}/replicationTargets"))
        self.assertEqual(update.args[:2], (cluster.endpoint.return_value, "PATCH"))
        url = urlsplit(update.args[2])
        self.assertEqual(unquote(url.path), "/rustfs/admin/v5/" + target["name"])
        self.assertEqual(parse_qs(url.query)["updateMask"], ["credentials,options"])
        self.assertEqual(UUID(parse_qs(url.query)["requestId"][0]).version, 4)
        self.assertEqual(update.args[3], {
            "name": target["name"], "etag": target["etag"],
            "credentials": {"accessKey": "fixture-key", "secretKey": "fixture-secret"},
            "options": {"adminEndpoint": "http://node2:9001"},
        })
        cluster.request.reset_mock()
        cluster.request.side_effect = [(200, json.dumps({"replicationTargets": [dict(target, arn="different")]}))]
        with self.assertRaisesRegex(AssertionError, "destination"):
            gate.bind_repair_admin(cluster, arn)
        self.assertEqual(cluster.request.call_count, 1)

    def test_lost_reply_needs_one_write_and_readback_of_the_same_version(self):
        row = {"key": "01-paired", "sourceVersion": "source", "targetVersion": "target"}
        request = {"key": row["key"], "version": "source", "phase": "interrupted",
                   "method": "POST", "kind": "tags", "event": "request"}
        receipt = dict(request, event="reply", repair="repaired", target="target")
        read = dict(request, phase="resumed", method="GET", kind=None, event="reply", tags="equal", target="target")
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory) / "progress.sqlite"
            trace = state.with_suffix(".requests.jsonl")
            events = [request, receipt, read]
            trace.write_text("".join(json.dumps(event) + "\n" for event in events))
            self.assertEqual(gate.check_lost_reply(state, row), events)
            for invalid in (events + [dict(request, phase="replayed")], events[:2],
                            [request, receipt, dict(read, target="other")],
                            [request, dict(receipt, repair="target_unconfirmed"), read]):
                trace.write_text("".join(json.dumps(event) + "\n" for event in invalid))
                with self.assertRaises(AssertionError):
                    gate.check_lost_reply(state, row)


if __name__ == "__main__":
    unittest.main()
