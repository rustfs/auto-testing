#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Run one regression command against a disposable loopback-only RustFS server."""

import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import time
from http.client import HTTPConnection, HTTPException


def wait_ready(process, port):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"RustFS exited during startup ({process.returncode})")
        connection = HTTPConnection("127.0.0.1", port, timeout=2)
        try:
            connection.request("GET", "/health/ready")
            if connection.getresponse().status == 200:
                return
        except (OSError, HTTPException):
            pass
        finally:
            connection.close()
        time.sleep(0.25)
    raise RuntimeError("Timed out waiting for RustFS readiness")


def run(binary, port, command):
    address = f"127.0.0.1:{port}"
    endpoint = f"http://{address}"
    with socket.socket() as probe:
        probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        probe.bind(("127.0.0.1", port))
    access, secret = secrets.token_hex(10), secrets.token_hex(24)
    if os.getenv("GITHUB_ACTIONS") == "true":
        for value in (access, secret):
            print(f"::add-mask::{value}", flush=True)
    reports = Path(os.environ["REPORT_DIR"]).resolve()
    reports.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="weekly-rustfs-") as tmp:
        data = Path(tmp) / "data"
        data.mkdir()
        server_env = {
            "PATH": os.environ["PATH"], "HOME": tmp, "TMPDIR": tmp,
            "RUSTFS_ACCESS_KEY": access, "RUSTFS_SECRET_KEY": secret,
            "RUSTFS_REGION": "us-east-1", "RUSTFS_CONSOLE_ENABLE": "false",
            "RUSTFS_CONSOLE_ADDRESS": f"127.0.0.1:{port + 100}",
            "RUSTFS_TABLE_CATALOG_BACKING": "object", "RUSTFS_S3VECTORS_ENABLE": "true",
            "RUSTFS_OBS_LOG_DIRECTORY": str(Path(tmp) / "logs"),
        }
        env = {k: v for k, v in os.environ.items() if not k.startswith(("AWS_", "RUSTFS_", "CATALOG_"))}
        env.update(RUSTFS_ENDPOINT=endpoint, AWS_ACCESS_KEY_ID=access, AWS_SECRET_ACCESS_KEY=secret,
                   AWS_REGION="us-east-1", AWS_DEFAULT_REGION="us-east-1", AWS_EC2_METADATA_DISABLED="true",
                   AWS_ENDPOINT_URL=endpoint, AWS_ENDPOINT_URL_S3=endpoint,
                   AWS_ENDPOINT_URL_S3VECTORS=endpoint, AWS_ENDPOINT_URL_S3TABLES=endpoint,
                   NO_PROXY="127.0.0.1,localhost", no_proxy="127.0.0.1,localhost", REPORT_DIR=str(reports))
        # Keep raw startup logs private. Never upload the data directory or credentials.
        with (Path(tmp) / "server.log").open("wb") as log:
            process = subprocess.Popen(
                [str(Path(binary).resolve()), "server", "--address", address, str(data)],
                cwd=tmp, env=server_env, stdout=log, stderr=subprocess.STDOUT,
            )
            try:
                wait_ready(process, port)
                subprocess.run(command, env=env, check=True)
                if process.poll() is not None:
                    raise RuntimeError("RustFS exited during the test")
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()


if __name__ == "__main__":
    run(os.environ["RUSTFS_BINARY"], 19119, sys.argv[1:])
