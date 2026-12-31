"""Tests for the prefix usage cache invalidation probe (backlog#3289, rustfs#9566)."""

import json
import os
from pathlib import Path
import unittest

from scripts.scanner_prefix_usage_invalidation import (
    BUCKET,
    PREFIX,
    assert_converged_and_monotonic,
    exercise,
    verify_prefix_usage_response,
)


def sample_payload(size: int, objects: int, *, bucket: str = BUCKET, prefix: str = "alpha") -> dict:
    return {
        "bucket": bucket,
        "prefix": prefix,
        "usage": {"size": size, "objects": objects, "versions": 0, "deleteMarkers": 0},
        "setsReporting": 1,
        "setsTotal": 1,
    }


class ScannerPrefixUsageInvalidationTests(unittest.TestCase):
    def test_response_verifier_validates_scope_and_counters(self):
        def response(detail):
            return json.dumps({"name": f"buckets/{BUCKET}/usage", "detail": detail}).encode("utf-8")
        good = response(sample_payload(1024, 1))
        parsed = verify_prefix_usage_response(200, good, expected_bucket=BUCKET, expected_prefix=PREFIX)
        self.assertEqual(parsed["usage"]["size"], 1024)

        with self.assertRaisesRegex(ValueError, "HTTP 500"):
            verify_prefix_usage_response(500, b"error", expected_bucket=BUCKET, expected_prefix=PREFIX)

        wrong_bucket = response(sample_payload(1024, 1, bucket="other"))
        with self.assertRaisesRegex(ValueError, "wrong scope"):
            verify_prefix_usage_response(200, wrong_bucket, expected_bucket=BUCKET, expected_prefix=PREFIX)

        bad_counter = sample_payload(1024, 1)
        bad_counter["usage"]["size"] = -1
        with self.assertRaisesRegex(ValueError, "non-negative int"):
            verify_prefix_usage_response(200, response(bad_counter), expected_bucket=BUCKET, expected_prefix=PREFIX)

        bad_sets = sample_payload(1024, 1)
        bad_sets["setsTotal"] = 0
        with self.assertRaisesRegex(ValueError, "invalid set counts"):
            verify_prefix_usage_response(200, response(bad_sets), expected_bucket=BUCKET, expected_prefix=PREFIX)

        bad_sets["setsTotal"] = 2
        with self.assertRaisesRegex(ValueError, "invalid set counts"):
            verify_prefix_usage_response(200, response(bad_sets), expected_bucket=BUCKET, expected_prefix=PREFIX)

    def test_monotonic_verifier_rejects_stale_cache_overwrite(self):
        fresh = [sample_payload(3072, 2), sample_payload(3072, 2)]
        assert_converged_and_monotonic(fresh, expected_size=3072, expected_objects=2, stale_size=1024, phase="post-put")

        regressed = [sample_payload(3072, 2), sample_payload(1024, 1)]
        with self.assertRaisesRegex(ValueError, "regressed to stale cached size"):
            assert_converged_and_monotonic(regressed, expected_size=3072, expected_objects=2, stale_size=1024, phase="post-put")

        with self.assertRaisesRegex(ValueError, "no post-convergence"):
            assert_converged_and_monotonic([], expected_size=3072, expected_objects=2, stale_size=1024, phase="post-put")

    @unittest.skipUnless(os.environ.get("RUSTFS_BIN"), "set RUSTFS_BIN to test a local RustFS binary")
    def test_prefix_usage_invalidation_on_local_binary(self):
        exercise(Path(os.environ["RUSTFS_BIN"]))


if __name__ == "__main__":
    unittest.main()
