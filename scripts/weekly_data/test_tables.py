# SPDX-License-Identifier: Apache-2.0
"""Offline checks for the weekly Iceberg adapters."""

import json
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

if __package__:
    from . import tables
else:
    import tables


class TableChecks(unittest.TestCase):
    def test_failure_report_omits_credentials(self):
        with tempfile.TemporaryDirectory() as tmp:
            env = {
                "RUSTFS_ENDPOINT": "http://127.0.0.1:19121",
                "AWS_ACCESS_KEY_ID": "example",
                "AWS_SECRET_ACCESS_KEY": "sentinel",
                "AWS_REGION": "us-east-1",
                "REPORT_DIR": tmp,
            }
            sdk = Mock()
            sdk.client.return_value.create_table_bucket.side_effect = RuntimeError("sentinel")
            with patch.dict(os.environ, env, clear=True), patch.dict("sys.modules", {"boto3": sdk}):
                with self.assertRaises(RuntimeError):
                    tables.main()
            report = json.loads((Path(tmp) / "tables.json").read_text())
            self.assertEqual(report, {"passed": False, "stage": "s3tables"})

    def test_loopback_only(self):
        url = "http://127.0.0.1:19121"
        env = {"RUSTFS_ENDPOINT": url, "AWS_ENDPOINT_URL_S3": url,
               "AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test"}
        self.assertEqual(tables.local_endpoint(env), url)
        with self.assertRaises(ValueError):
            tables.local_endpoint({"RUSTFS_ENDPOINT": url})
        for key in ("RUSTFS_ENDPOINT", "AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL_S3TABLES"):
            with self.subTest(key=key), self.assertRaises(ValueError):
                tables.local_endpoint({**env, key: "https://example.org:443"})
        for bad in ("http://127.0.0.1", url + "@elsewhere:9000", url + "/iceberg"):
            with self.subTest(url=bad), self.assertRaises(ValueError):
                tables.local_endpoint({**env, "RUSTFS_ENDPOINT": bad})

    def test_bucket_listing_after_delete(self):
        def bucket(name):
            return {"name": name, "arn": f"arn:aws:s3tables:us-east-1:123456789012:bucket/{name}"}

        active, empty = bucket("weekly"), bucket("weekly-empty")
        for after in ([active], [empty], [active, empty], [active, active]):
            client = Mock()
            client.create_table_bucket.side_effect = [active, empty]
            client.get_table_bucket.side_effect = [active, empty]
            client.list_table_buckets.side_effect = [
                {"tableBuckets": [empty, active]}, {"tableBuckets": after},
            ]
            with self.subTest(after=after):
                if after == [active]:
                    self.assertEqual(len(tables.check_buckets(client, "weekly")), 4)
                else:
                    with self.assertRaises(AssertionError):
                        tables.check_buckets(client, "weekly")
                client.delete_table_bucket.assert_called_once_with(tableBucketARN=empty["arn"])

    def test_scan_requires_complete_rows(self):
        first = {"id": 1, "data": None}
        second = {"id": 2, "data": "text"}
        expected = [first, second]
        tables.check_rows("example", [second, first], expected)
        for bad in ([first], [first, first], [first, {"id": 2, "data": None}]):
            with self.subTest(rows=bad), self.assertRaises(AssertionError):
                tables.check_rows("example", bad, expected)

    def test_stale_and_detached_snapshots(self):
        first = SimpleNamespace(sequence_number=1, snapshot_id=30, parent_snapshot_id=None)
        last = SimpleNamespace(sequence_number=2, snapshot_id=10, parent_snapshot_id=30)
        catalog = Mock()
        table = catalog.load_table.return_value
        table.format_version = 2
        table.schema.return_value = "schema"
        table.snapshots.return_value = [last, first]
        table.current_snapshot.return_value = last
        self.assertEqual(tables.reload_v2(catalog, "example", "schema", 2)[1], [first, last])
        with self.assertRaises(AssertionError):
            tables.reload_v2(catalog, "example", "other", 2)
        table.current_snapshot.return_value = first
        with self.assertRaises(AssertionError):
            tables.reload_v2(catalog, "example", "schema", 2)
        table.current_snapshot.return_value = last
        last.parent_snapshot_id = None
        with self.assertRaises(AssertionError):
            tables.reload_v2(catalog, "example", "schema", 2)


if __name__ == "__main__":
    unittest.main()
