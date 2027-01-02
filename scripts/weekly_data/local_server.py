# SPDX-License-Identifier: Apache-2.0
"""Reject unintended endpoints before creating buckets or issuing catalog requests."""

from urllib.parse import urlsplit


def local_endpoint(env, *, vectors=False):
    endpoint = env["RUSTFS_ENDPOINT"]
    port = urlsplit(endpoint).port
    if not port or endpoint != f"http://127.0.0.1:{port}":
        raise ValueError("Expected a loopback RustFS endpoint with an explicit port")
    for key in ("AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL_S3TABLES"):
        if env.get(key, endpoint) != endpoint:
            raise ValueError(f"{key} must point at the disposable RustFS server")
    if not env.get("AWS_ACCESS_KEY_ID") or not env.get("AWS_SECRET_ACCESS_KEY"):
        raise ValueError("Missing disposable RustFS credentials")
    if vectors and env.get("AWS_ENDPOINT_URL_S3VECTORS") != endpoint:
        raise ValueError("VectorDBBench requires the disposable S3 Vectors endpoint")
    return endpoint
