"""KMS-204: interrupt the first Vault KV2 rotation on disposable local services."""

import base64
import contextlib
import hashlib
import http.client
import http.server
import importlib.util
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid

if __package__:
    from . import encrypted_version_reads as reads
else:
    import encrypted_version_reads as reads


HOST = "127.0.0.1"
KEY = "kms204"
PREFIX = "test-204"
KEY_PATH = f"/v1/secret/data/{PREFIX}/{KEY}"


def require(condition, reason):
    if not condition:
        raise reads.sse.CaseFailed(reason)


def ports():
    with contextlib.ExitStack() as stack:
        selected = []
        # Keep the listeners separate from Vault's adjacent cluster port.
        while len(selected) < 3:
            sock = stack.enter_context(socket.socket())
            sock.bind((HOST, 0))
            port = sock.getsockname()[1]
            if all(abs(port - prior) > 1 for prior in selected):
                selected.append(port)
        return selected


@contextlib.contextmanager
def service(root, command, port, health, **extra):
    env = dict(PATH=os.environ["PATH"], HOME=root, TMPDIR=root, NO_PROXY="*", no_proxy="*", **extra)
    with subprocess.Popen(command, cwd=root, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as proc:
        try:
            deadline = time.monotonic() + 60
            while True:
                require(proc.poll() is None and time.monotonic() < deadline, f"temporary {Path(command[0]).name} did not start")
                conn = http.client.HTTPConnection(HOST, port, timeout=2)
                try:
                    conn.request("GET", health)
                    if conn.getresponse().status == 200 and proc.poll() is None:
                        break
                except (OSError, http.client.HTTPException):
                    pass
                finally:
                    conn.close()
                time.sleep(0.15)
            yield
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()


class VaultRelay(http.server.BaseHTTPRequestHandler):
    """Forward only to this run's dev Vault and drop its first baseline acknowledgement."""

    def log_message(self, *_):
        pass

    def forward(self):
        data = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        headers = {k: v for k, v in self.headers.items() if k.lower() not in ("host", "connection", "content-length")}
        with contextlib.closing(http.client.HTTPConnection(HOST, self.server.vault_port, timeout=10)) as upstream:
            upstream.request(self.command, self.path, data, headers)
            response = upstream.getresponse()
            payload = response.read()
            if self.server.armed and self.command in ("PUT", "POST") and self.path.startswith(KEY_PATH):
                self.server.writes += 1
                if self.path == KEY_PATH + "/versions/1" and response.status in (200, 204) and not self.server.dropped:
                    self.server.dropped = True
                    self.close_connection = True
                    return
            self.send_response_only(response.status)
            for name, value in response.getheaders():
                if name.lower() not in ("connection", "content-length", "transfer-encoding"):
                    self.send_header(name, value)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    do_GET = do_LIST = do_POST = do_PUT = forward


def admin(client, path, data=None, expected=200):
    # The action separator must stay literal on both the wire and the
    # canonical request. Use the same v5 signer as the other admin fixtures.
    from botocore.auth import S3SigV4Auth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials

    body = json.dumps(data).encode() if data is not None else None
    method = "POST" if body is not None else "GET"
    host = client.admin_origin[1]
    uri = "/rustfs/admin/" + path
    request = AWSRequest(method=method, url="http://" + host + uri, data=body or b"",
                         headers={"Content-Type": "application/json"})
    S3SigV4Auth(Credentials(client.access_key, client.secret_key), "s3", "us-east-1").add_auth(request)
    with contextlib.closing(http.client.HTTPConnection(host, timeout=30)) as connection:
        connection.request(method, uri, body=body, headers=dict(request.headers))
        response = connection.getresponse()
        require(response.status == expected, f"{method} {path} expected HTTP {expected}, got {response.status}")
        raw = response.read()
    return json.loads(raw) if raw else {}


def check_operation(operation, request_id, refused):
    require(operation["name"] == "operations/rotate-kms-key-" + request_id, "wrong rotation operation")
    require(operation["metadata"]["target"] == "kmsKeys/" + KEY, "wrong key in rotation receipt")
    require("response" not in operation, "unconfirmed rotation reported success")
    if refused:
        require(operation["done"] is True and operation["metadata"]["state"] == "FAILED"
                and operation["error"]["code"] == 9, "pre-write refusal did not terminate with FAILED_PRECONDITION")
    else:
        require(operation["done"] is False and operation["metadata"]["state"] == "UNKNOWN"
                and "error" not in operation, "lost Vault acknowledgement was reported as final")


def exercise(client, start, relay, token):
    bucket = "kms204-" + secrets.token_hex(8)
    key_path = "v5/kmsKeys/" + KEY
    rotate = key_path + ":rotate"
    first = str(uuid.uuid4())
    second = str(uuid.uuid4())
    with start():
        settings = {"backend_type": "VaultKV2", "address": f"http://{HOST}:{relay.server_port}",
                    "auth_method": {"Token": {"token": token}}, "kv_mount": "secret", "key_path_prefix": PREFIX,
                    "allow_insecure_dev_defaults": True, "retry_attempts": 1}
        require(admin(client, "v3/kms/configure", settings)["success"], "temporary KV2 configuration failed")
        if admin(client, "v3/kms/service-status")["status"] != "Running":
            require(admin(client, "v3/kms/start", {})["success"], "temporary KMS start failed")
        methods = admin(client, "v5/apiCapabilities")["methods"]
        require({"RotateKmsKey", "GetOperation", "GetKmsKey"}.issubset(methods), "missing conditional rotation methods")
        created = admin(client, "v3/kms/keys", {"tags": {"name": KEY}})
        require(created["key_id"] == KEY, "temporary key not created")
        require(client.request("PUT", "/" + bucket)[0] == 200, "temporary bucket creation failed")
        xml = b'<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>'
        digest = base64.b64encode(hashlib.md5(xml).digest()).decode()
        headers = {"content-type": "application/xml", "content-md5": digest}
        require(client.request("PUT", "/" + bucket, "versioning=", xml, headers)[0] == 200, "versioning failed")
        versions = {sample: reads.write(client, bucket, KEY, sample) for sample in ("v1", "v2")}
        require(len(set(versions.values())) == 2, "expected two distinct encrypted versions")
        attempt = {"etag": admin(client, key_path)["etag"], "requestId": first}
        relay.armed = True
        lost = admin(client, rotate, attempt)
        require(relay.dropped and relay.writes == 1, "first immutable KV2 write was not isolated")
        check_operation(lost, first, False)

    with start():
        require(admin(client, "v5/" + lost["name"]) == lost, "original status changed on restart")
        require(admin(client, rotate, attempt) == lost, "original request was not replayed exactly")
        current = admin(client, key_path)
        require(current["etag"] == attempt["etag"], "unconfirmed first write advanced the current generation")
        retry = {"etag": current["etag"], "requestId": second}
        admin(client, rotate, retry, 412)
        refused = admin(client, "v5/operations/rotate-kms-key-" + second)
        check_operation(refused, second, True)
        admin(client, rotate, retry, 412)
        require(admin(client, "v5/" + refused["name"]) == refused, "refused request was not replayed exactly")
        require(admin(client, "v5/" + lost["name"]) == lost, "refusal replaced the earlier uncertain outcome")
        require(relay.writes == 1, "an interrupted or refused attempt issued an additional KV2 write")
        for sample, version in versions.items():
            reads.verify(client, bucket, KEY, sample, version, "STANDARD")


def run(rustfs, vault):
    require(importlib.util.find_spec("botocore") is not None, "install botocore for v5 request signing")
    rustfs, vault = (str(Path(exe).resolve(strict=True)) for exe in (rustfs, vault))
    with tempfile.TemporaryDirectory(prefix="kms204-") as root:
        root = str(Path(root).resolve())
        vault_port, data, management = ports()
        token = secrets.token_hex(32)
        with service(root, [vault, "server", "-dev", f"-dev-listen-address={HOST}:{vault_port}"],
                     vault_port, "/v1/sys/health", VAULT_DEV_ROOT_TOKEN_ID=token, GOMAXPROCS="2"), \
                http.server.HTTPServer((HOST, 0), VaultRelay) as relay:
            relay.vault_port = vault_port
            relay.armed = relay.dropped = False
            relay.writes = 0
            thread = threading.Thread(target=relay.serve_forever, daemon=True)
            thread.start()
            try:
                access, secret = secrets.token_hex(9), secrets.token_hex(20)
                client = reads.sse.Client(f"http://{HOST}:{data}", access, secret, f"http://{HOST}:{management}")
                disks = [Path(root) / f"disk{i}" for i in range(4)]
                for disk in disks:
                    disk.mkdir()

                def start():
                    return service(root, [rustfs, "--address", f"{HOST}:{data}", *disks], management, "/health/ready",
                                   RUSTFS_ACCESS_KEY=access, RUSTFS_SECRET_KEY=secret,
                                   RUSTFS_ADMIN_LEGACY_ON_S3="false", RUSTFS_CONSOLE_ENABLE="false",
                                   RUSTFS_CONSOLE_ADDRESS=f"{HOST}:{management}", RUSTFS_UNSAFE_BYPASS_DISK_CHECK="true",
                                   AWS_EC2_METADATA_DISABLED="true", TOKIO_WORKER_THREADS="2", RAYON_NUM_THREADS="2")

                exercise(client, start, relay, token)
            finally:
                relay.shutdown()
                thread.join()


if __name__ == "__main__":
    try:
        run(*sys.argv[1:])
    except (OSError, ValueError, KeyError, TypeError, http.client.HTTPException, reads.sse.CaseFailed) as exc:
        detail = str(exc) if isinstance(exc, reads.sse.CaseFailed) else type(exc).__name__
        sys.exit("[FAIL] KMS-204 isolated Vault: " + detail)
    print("[PASS] KMS-204 isolated Vault: preserved UNKNOWN, recorded refusal, verified both encrypted versions")
