# SPDX-License-Identifier: Apache-2.0
"""Offline checks for the weekly S3 Vectors regression."""

import unittest
from unittest.mock import Mock

import numpy as np

if __package__:
    from . import vectors
else:
    import vectors


class VectorChecks(unittest.TestCase):
    def test_loopback_only(self):
        url = "http://127.0.0.1:19120"
        env = {"RUSTFS_ENDPOINT": url, "AWS_ENDPOINT_URL_S3VECTORS": url,
               "AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test"}
        self.assertEqual(vectors.local_endpoint(env), url)
        for key in env:
            with self.subTest(missing=key), self.assertRaises((KeyError, ValueError)):
                vectors.local_endpoint({k: v for k, v in env.items() if k != key})
        for key in ("AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3VECTORS"):
            with self.subTest(key=key), self.assertRaises(ValueError):
                vectors.local_endpoint({**env, key: "https://example.org"})
        for bad in ("http://127.0.0.1", url + "@example.org:9000", url + "/vectors", "http://127.0.0.1:0"):
            with self.subTest(url=bad), self.assertRaises(ValueError):
                vectors.local_endpoint({**env, "RUSTFS_ENDPOINT": bad, "AWS_ENDPOINT_URL_S3VECTORS": bad})

    def test_partial_load_fails(self):
        db = Mock()
        db.insert_embeddings.return_value = (1, None)
        with self.assertRaisesRegex(RuntimeError, "1 of 2"):
            vectors.RustFS(db).fit(np.ones((2, 4)))

    def test_exact_recall_also_requires_filtered_distinct_ordered_ids(self):
        rows = np.arange(vectors.K + 2, dtype=np.float32).reshape(-1, 1)
        queries = np.zeros((1, 1), dtype=np.float32)
        ids, distances = vectors.faiss_truth(rows, queries, "l2", 1)
        correct = list(range(1, vectors.K + 1))
        np.testing.assert_array_equal(ids, [correct])
        np.testing.assert_allclose(distances, [correct])  # Euclidean distance, not squared L2.

        def recall(actual):
            return vectors.check_queries(rows, queries, "l2", 1, [actual], ids, distances)

        self.assertEqual(recall(correct), 1.0)
        for bad in (correct[:-1], correct[::-1], [0] + correct[1:], [2] + correct[1:],
                    correct[:-1] + [vectors.K + 1]):
            with self.subTest(actual=bad), self.assertRaises(AssertionError):
                recall(bad)


if __name__ == "__main__":
    unittest.main()
