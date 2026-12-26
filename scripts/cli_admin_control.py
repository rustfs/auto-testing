#!/usr/bin/env python3
"""Exercise rc against disposable RustFS processes and a loopback-only relay."""

import argparse
from contextlib import ExitStack, closing, contextmanager
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, HTTPServer
import hashlib
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import threading
import time
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit
import uuid

if __package__:
    from .lib.s3_sigv4 import SigV4Client
    from .local_rustfs import HOST, local_rustfs
else:
    from lib.s3_sigv4 import SigV4Client
    from local_rustfs import HOST, local_rustfs


CASE_ID = "cli.bound-node-control"
REALTIME = "/rustfs/admin/v3/realtime"


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def node(client):
    response = client.request("GET", "/rustfs/admin/v5/cluster")
    require(response.status == 200, f"GetCluster returned HTTP {response.status}")
    refs = [ref for ref in json.loads(response.body)["nodes"] if ref.get("etag")]
    require(len(refs) == 1, "expected exactly one local node generation")
    return refs[0]["name"], refs[0]["etag"]


class Relay(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def parse_request(self):
        if not super().parse_request():
            return False
        self.server.requests.append((self.command, urlsplit(self.path).path))
        return True

    def forward(self):
        method = self.command
        relay = self.server
        route = urlsplit(self.path)
        size = int(self.headers.get("Content-Length", 0))
        # Never forward a legacy action, an unexpected retry or a data request.
        if (relay.requests != [relay.expected] or not 0 <= size <= 16384
                or not self.headers.get("Authorization", "").startswith("AWS4-HMAC-SHA256 ")):
            self.send_error(403)
            return
        body = self.rfile.read(size)
        if method == "POST" and self.headers.get("x-amz-content-sha256") != hashlib.sha256(body).hexdigest():
            self.send_error(400)
            return
        if method == "GET" and parse_qs(route.query).get("n") != ["2"]:
            self.send_error(400)
            return
        with closing(HTTPConnection(HOST, relay.backend, timeout=10)) as upstream:
            upstream.request(method, self.path, body=body, headers=dict(self.headers))
            response = upstream.getresponse()
            payload = response.read()
            relay.status = response.status
        if relay.mode == "disconnect":
            self.close_connection = True
            return
        if relay.mode == "short":
            rows = payload.splitlines(keepends=True)
            if len(rows) != 2 or json.loads(rows[0])["final"] is not False:
                self.send_error(502)
                return
            # A valid HTTP response can still omit the last NDJSON record.
            payload = rows[0]
        self.send_response(response.status)
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Content-Type", response.getheader("Content-Type", "application/json"))
        self.end_headers()
        self.wfile.write(payload)

    do_GET = do_POST = forward


@contextmanager
def relay():
    with HTTPServer((HOST, 0), Relay) as server:
        server.requests = []
        server.expected = None
        worker = threading.Thread(target=server.serve_forever, args=(0.05,), daemon=True)
        worker.start()
        try:
            yield server
        finally:
            server.shutdown()
            worker.join()


def run(binary, rc):
    credentials = SimpleNamespace(access_key=secrets.token_hex(10), secret_key=secrets.token_hex(24))
    with ExitStack() as stack:
        root = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="rustfs-cli-control-")))
        data = stack.enter_context(relay())
        admin = stack.enter_context(relay())
        servers = []
        for name in ("selected", "other"):
            directory = root / name
            directory.mkdir()
            with socket.socket() as storage, socket.socket() as management:
                storage.bind((HOST, 0))
                management.bind((HOST, 0))
                data_port = storage.getsockname()[1]
                port = management.getsockname()[1]
            env = {
                "RUSTFS_CONSOLE_ADDRESS": f"{HOST}:{port}", "RUSTFS_ADMIN_LEGACY_ON_S3": "false",
                "HOME": str(directory), "TMPDIR": str(directory),
                "RUSTFS_REGION": "us-east-1", "TOKIO_WORKER_THREADS": "2", "NO_PROXY": "*", "no_proxy": "*",
            }
            stack.enter_context(local_rustfs(binary, credentials, directory, env, port=data_port))
            servers.append(SigV4Client(f"http://{HOST}:{port}", credentials.access_key, credentials.secret_key, timeout=5))
        selected, other = servers
        first, second = node(selected), node(other)
        require(first[0] != second[0] and first[1] != second[1], "expected distinct nodes and generations")
        env = {
            "PATH": os.environ.get("PATH", os.defpath), "HOME": str(root), "RC_CONFIG_DIR": str(root),
            "NO_PROXY": "*", "no_proxy": "*",
            "RC_HOST_probe": f"http://{credentials.access_key}:{credentials.secret_key}@{HOST}:{data.server_port}",
            "RC_ADMIN_ENDPOINT_probe": f"http://{HOST}:{admin.server_port}",
        }

        def command(args, backend, expected, mode, http_status, exit_code):
            admin.backend, admin.expected, admin.mode = backend.port, expected, mode
            admin.requests.clear()
            admin.status = None
            result = subprocess.run(
                [str(rc), "--json", "admin", *args], stdin=subprocess.DEVNULL, capture_output=True,
                cwd=root, env=env, timeout=20,
            )
            require(not data.requests, "management request reached the data endpoint")
            require(admin.requests == [expected], f"{mode}: expected a single signed management request")
            require(admin.status == http_status, f"{mode}: unexpected upstream status {admin.status}")
            require(result.returncode == exit_code, f"{mode}: rc exited {result.returncode}, expected {exit_code}")
            return result.stdout

        metrics = ["metrics", "probe", "--samples", "2", "--scope", "cpu", "--interval", "1s"]
        output = command(metrics, selected, ("GET", REALTIME), "complete", 200, 0)
        require([json.loads(row)["data"]["final"] for row in output.splitlines()] == [False, True],
                "rc did not emit both samples and a final marker")
        command(metrics, selected, ("GET", REALTIME), "short", 200, 3)
        print("PASS complete and shortened two-sample responses")

        for action in ("stop", "restart"):
            route = ("POST", f"/rustfs/admin/v5/{first[0]}:{action}")
            for mode, backend, etag, status, code in (
                ("wrong-node", other, first[1], 412, 6),
                ("disconnect", other, first[1], 412, 3),
                ("wrong-generation", selected, second[1], 409, 6),
            ):
                args = [
                    "service", action, "probe", "--node", first[0], "--etag", etag,
                    "--reason", "isolated routing check", "--request-id", str(uuid.uuid4()),
                ]
                command(args, backend, route, mode, status, code)
        # Both actions schedule a delayed shutdown. Check the original processes
        # after the delay, not only the HTTP precondition response.
        time.sleep(1)
        require((node(selected), node(other)) == (first, second), "a node generation changed")
        print("PASS wrong node, lost response and wrong generation left both processes unchanged")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rustfs-bin", type=Path, required=True)
    parser.add_argument("--rc-bin", type=Path, required=True)
    args = parser.parse_args()
    run(args.rustfs_bin.resolve(strict=True), args.rc_bin.resolve(strict=True))
    print(f"PASS {CASE_ID}")
