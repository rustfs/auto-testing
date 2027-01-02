#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Run a bounded ANN-Benchmarks correctness check through VectorDBBench's S3 Vectors client."""

from contextlib import closing
import json
import os
from pathlib import Path
import secrets
import tempfile
from time import perf_counter

import boto3
import faiss
import lance
import numpy as np
import pyarrow as pa
from ann_benchmarks.algorithms.base.module import BaseANN
from ann_benchmarks.plotting.metrics import get_recall_values, knn_threshold


# Stay under RustFS's 1,024-row ANN threshold and cross the 500-row PutVectors limit.
SEED, ROWS, DIMENSION, QUERIES, K = 61243, 768, 32, 16, 10


if __package__:
    from . import local_server
else:
    import local_server


def local_endpoint(env):
    return local_server.local_endpoint(env, vectors=True)


class RustFS(BaseANN):
    """Use integer row IDs as keys so ANN-Benchmarks and both references share an ID space."""

    def __init__(self, db):
        self.db = db

    def fit(self, X):
        count, error = self.db.insert_embeddings(X.tolist(), list(range(len(X))))
        if error or count != len(X):
            raise RuntimeError(f"VectorDBBench inserted {count} of {len(X)} vectors") from error

    def query(self, q, n):
        return self.db.search_embedding(q.tolist(), k=n)


def faiss_truth(rows, queries, metric, start):
    # Apply the same filter before searching. FAISS IDs are relative to this slice.
    data = rows[start:].copy()
    if metric == "cosine":
        index = faiss.IndexFlatIP(data.shape[1])
        queries = queries.copy()
        faiss.normalize_L2(data)
        faiss.normalize_L2(queries)
    else:
        index = faiss.IndexFlatL2(data.shape[1])
    index.add(data)
    distances, ids = index.search(queries, K)
    return ids + start, 1 - distances if metric == "cosine" else np.sqrt(distances)


def lance_truth(dataset, queries, metric, start):
    ids, distances = [], []
    for q in queries:
        result = dataset.to_table(
            columns=["id", "_distance"], filter=f"id >= {start}", prefilter=True,
            nearest={"column": "vector", "q": q, "k": K, "metric": metric, "use_index": False},
        )
        ids.append(result["id"].to_pylist())
        distances.append(result["_distance"].to_pylist())
    return np.array(ids), np.sqrt(distances) if metric == "l2" else np.array(distances)


def check_queries(rows, queries, metric, start, actual, expected, distances):
    ids = np.asarray(actual)
    if ids.shape != expected.shape or np.any(ids < start) or np.any(ids >= len(rows)):
        raise AssertionError("Incomplete top-k or out-of-scope vector IDs")
    if any(len(set(row)) != K for row in actual):
        raise AssertionError("Duplicate vector IDs")
    # Recompute distances from returned keys, as in the ANN-Benchmarks runner.
    hits, q = rows[ids], queries[:, None, :]
    if metric == "cosine":
        observed = 1 - (hits * q).sum(axis=2) / (np.linalg.norm(hits, axis=2) * np.linalg.norm(q, axis=2))
    else:
        observed = np.linalg.norm(hits - q, axis=2)
    recall, _, _ = get_recall_values(distances, observed, K, knn_threshold, epsilon=1e-5)
    # This fixed corpus has distinct top-k distances. Also check ranking and key identity.
    if recall != 1.0 or not np.array_equal(ids, expected):
        raise AssertionError(f"{metric}, id >= {start}: incorrect ordered top-{K}, recall={recall}")
    return float(recall)


def run_metric(client, endpoint, bucket, metric, rows, queries, dataset, report):
    from vectordb_bench.backend.clients.api import MetricType
    from vectordb_bench.backend.clients.s3_vectors.config import S3VectorsIndexConfig
    from vectordb_bench.backend.clients.s3_vectors.s3_vectors import S3Vectors
    from vectordb_bench.backend.filter import IntFilter, NonFilter

    config = S3VectorsIndexConfig(metric_type=MetricType.COSINE if metric == "cosine" else MetricType.L2)
    target = {"vectorBucketName": bucket, "indexName": f"weekly-{metric}"}
    client.create_index(**target, dataType="float32", dimension=DIMENSION, distanceMetric=config.parse_metric())
    # Own the index lifecycle explicitly. drop_old=True can delete an existing index.
    db = S3Vectors(DIMENSION, {
        "region_name": os.environ["AWS_REGION"], "access_key_id": os.environ["AWS_ACCESS_KEY_ID"],
        "secret_access_key": os.environ["AWS_SECRET_ACCESS_KEY"], "bucket_name": bucket,
        "index_name": target["indexName"],
    }, config, drop_old=False)
    with db.init():
        if db.client.meta.endpoint_url != endpoint:
            raise ValueError("VectorDBBench did not select the loopback endpoint")
        algorithm = RustFS(db)
        algorithm.fit(rows)
        for start in (0, ROWS // 2):
            db.prepare_filter(IntFilter(int_value=start) if start else NonFilter())
            ids, distances = faiss_truth(rows, queries, metric, start)
            lance_ids, lance_distances = lance_truth(dataset, queries, metric, start)
            np.testing.assert_array_equal(lance_ids, ids)
            np.testing.assert_allclose(lance_distances, distances, atol=1e-5)
            began = perf_counter()
            actual = [algorithm.query(q, K) for q in queries]
            elapsed = perf_counter() - began
            recall = check_queries(rows, queries, metric, start, actual, ids, distances)
            report["cases"].append({
                "metric": metric, "filter": f"id >= {start}" if start else None,
                "recall_at_k": recall, "query_seconds": round(elapsed, 4),
            })
    client.delete_index(**target)


def main():
    endpoint = local_endpoint(os.environ)
    os.environ["LOG_FILE"] = os.devnull  # Keep the adapter's local log out of the workspace.
    rng = np.random.default_rng(SEED)
    rows = rng.standard_normal((ROWS, DIMENSION), dtype=np.float32)
    queries = rng.standard_normal((QUERIES, DIMENSION), dtype=np.float32)
    report = {
        "passed": False, "seed": SEED, "rows": ROWS, "dimension": DIMENSION, "queries_per_case": QUERIES,
        "k": K, "references": ["FAISS Flat", "Lance exact"], "cases": [],
    }
    bucket = "weekly-vectors-" + secrets.token_hex(8)
    try:
        client = boto3.client(
            "s3vectors", endpoint_url=endpoint, region_name=os.environ["AWS_REGION"],
            aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"], aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
        )
        with tempfile.TemporaryDirectory() as tmp, closing(client):
            vectors = pa.FixedSizeListArray.from_arrays(rows.ravel(), DIMENSION)
            dataset = lance.write_dataset(pa.table({"id": range(ROWS), "vector": vectors}), tmp + "/reference.lance")
            client.create_vector_bucket(vectorBucketName=bucket)
            for metric in ("l2", "cosine"):
                run_metric(client, endpoint, bucket, metric, rows, queries, dataset, report)
            # Check the public index lifecycle. The runner discards the bucket with its
            # temporary data directory, even if RustFS is still retiring index storage.
            if client.list_indexes(vectorBucketName=bucket)["indexes"]:
                raise AssertionError("Deleted indexes still appear in ListIndexes")
            report["passed"] = True
    finally:
        (Path(os.environ["REPORT_DIR"]) / "vectors.json").write_text(json.dumps(report, indent=2) + "\n")
    print(f"Passed {len(report['cases'])} S3 Vectors cases with exact top-{K} recall")


if __name__ == "__main__":
    main()
