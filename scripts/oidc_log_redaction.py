"""Run OIDC-103 locally and retain counts, never raw login diagnostics."""

from contextlib import ExitStack, contextmanager
import gzip
from http.cookiejar import DefaultCookiePolicy
from http.server import BaseHTTPRequestHandler, HTTPServer
import io
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import tempfile
import threading
import time
from urllib.parse import quote
import uuid

if __package__:
    from . import oidc_jwks_rotation as rotation, validation_oidc as oidc
else:
    import oidc_jwks_rotation as rotation
    import validation_oidc as oidc


LIMIT = 32 * 1024 * 1024


def login_values(query, callback, fragment):
    if query.get("code_challenge_method") != ["S256"]:
        raise RuntimeError("missing PKCE")
    values = {}
    for fields, names in ((query, ("nonce", "state", "code_challenge")), (callback, ("code",)),
                          (fragment, ("accessKey", "secretKey", "sessionToken", "logoutToken"))):
        for name in names:
            field = fields.get(name, [])
            if len(field) != 1 or not field[0]:
                raise RuntimeError(f"missing or ambiguous {name}")
            values[name] = field[0]
    return values


def summarize(channels, logins):
    result = {}
    for channel, raw in channels.items():
        matches = {}
        for login in logins:
            for name, value in login.items():
                if any(marker.encode() in raw for marker in {value, quote(value, safe="")}):
                    matches[name] = matches.get(name, 0) + 1
        # Startup traffic alone must not count as a successful sample.
        result[channel] = {"bytes": len(raw), "matches": matches}
        if channel in ("stdout", "traces"):
            result[channel]["authorize"] = raw.count(b"/oidc/authorize")
            result[channel]["callback"] = raw.count(b"/oidc/callback")
    return result


def verified(logins, nodes):
    return (len(logins) == len(nodes) == 2
            and all(set(node) == {"stdout", "metrics", "traces"} for node in nodes)
            and all(node[name]["authorize"] and node[name]["callback"] for node in nodes for name in ("stdout", "traces"))
            and all(0 < channel["bytes"] <= LIMIT and not channel["matches"]
                    for node in nodes for channel in node.values()))


def append(raw, chunk):
    # Keep draining after overflow so neither a full pipe nor an empty sample can pass.
    raw.extend(chunk[:max(0, LIMIT + 1 - len(raw))])


@contextmanager
def collector(channels):
    class Server(HTTPServer):
        def handle_error(self, request, client_address):
            channels["invalid"] = bytearray()

    class Handler(BaseHTTPRequestHandler):
        timeout = 10

        def log_message(self, *args):
            pass

        def do_POST(self):
            if self.path not in ("/v1/traces", "/v1/metrics"):
                self.send_error(404)
                return
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= LIMIT:
                channels["invalid"] = bytearray()
                self.send_error(400)
                return
            raw = self.rfile.read(length)
            if self.headers.get("Content-Encoding") == "gzip":
                with gzip.GzipFile(fileobj=io.BytesIO(raw)) as source:
                    raw = source.read(LIMIT + 1)
            append(channels[self.path.split("/")[-1]], raw)
            self.send_response(200)
            self.send_header("Content-Type", "application/x-protobuf")
            self.send_header("Content-Length", "0")
            self.end_headers()

    with Server(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()


@contextmanager
def node(binary, folder, env, address, volumes, output):
    folder.mkdir()
    child = subprocess.Popen([str(binary), "--address", address, *volumes], cwd=folder, env=env,
                             stdout=subprocess.PIPE, stderr=subprocess.STDOUT, start_new_session=True)

    def drain():
        with child.stdout:
            while chunk := child.stdout.read1(65536):
                append(output, chunk)

    thread = threading.Thread(target=drain, daemon=True)
    thread.start()
    try:
        yield child
    finally:
        rotation.stop_process(child)
        thread.join()


def check(binary, home, root, report):
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
        ports = rotation.four_ports()
    provider = f"http://127.0.0.1:{port}"
    issuer = provider + "/realms/rustfs-validation"
    data = [f"http://127.0.0.1:{p}" for p in ports[:2]]
    admin = [f"http://127.0.0.1:{p}" for p in ports[2:]]
    state = {"issuer": issuer, "config_url": issuer + "/.well-known/openid-configuration",
             "subject": str(uuid.uuid4()), "client_secret": secrets.token_hex(24),
             "wrong_client_secret": secrets.token_hex(24), "password": secrets.token_hex(20),
             "callbacks": [url + oidc.CALLBACK for url in admin]}
    volumes = []
    for index, endpoint in enumerate(data):
        for disk in range(2):
            path = root / f"drive-{index}-{disk}"
            path.mkdir()
            volumes.append(endpoint + str(path))
    env = {key: os.environ[key] for key in ("PATH", "LANG", "USER", "LC_ALL") if key in os.environ}
    levels = "info,rustfs::admin::handlers::oidc=debug"
    env.update(NO_PROXY="*", no_proxy="*", RUSTFS_ACCESS_KEY=secrets.token_hex(10),
               RUSTFS_SECRET_KEY=secrets.token_hex(24), RUSTFS_IAM_MASTER_KEY="local-test-" + secrets.token_hex(32),
               RUSTFS_CONSOLE_ENABLE="false", RUSTFS_ADMIN_LEGACY_ON_S3="false", RUSTFS_REGION="us-east-1",
               RUSTFS_UNSAFE_BYPASS_DISK_CHECK="true", RUSTFS_CHECK_UPDATE="false", TOKIO_WORKER_THREADS="2",
               RAYON_NUM_THREADS="2", RUSTFS_IDENTITY_OPENID_ENABLE="on", RUSTFS_IDENTITY_OPENID_ISSUER=issuer,
               RUSTFS_IDENTITY_OPENID_CONFIG_URL=state["config_url"], RUSTFS_IDENTITY_OPENID_CLIENT_ID="rustfs-validation",
               RUSTFS_IDENTITY_OPENID_CLIENT_SECRET=state["client_secret"], RUSTFS_IDENTITY_OPENID_ROLE_POLICY="readonly",
               RUSTFS_IDENTITY_OPENID_ALLOW_INSECURE_TRANSPORT="true", RUSTFS_IDENTITY_OPENID_REDIRECT_URI_DYNAMIC="off",
               RUSTFS_OBS_USE_STDOUT="true", RUSTFS_OBS_METRICS_EXPORT_ENABLED="true",
               RUSTFS_OBS_TRACES_EXPORT_ENABLED="true", RUSTFS_OBS_LOGS_EXPORT_ENABLED="false",
               RUSTFS_OBS_METER_INTERVAL="1", RUSTFS_OBS_SAMPLE_RATIO="1", OTEL_BSP_SCHEDULE_DELAY="100",
               RUST_LOG=levels, RUSTFS_OBS_LOGGER_LEVEL=levels)
    logins = []
    samples = [{"stdout": bytearray(), "metrics": bytearray(), "traces": bytearray()} for _ in data]
    report["phase"] = "provider"
    with rotation.provider(home, root, port, state, "login"), ExitStack() as stack:
        report["phase"] = "cluster"
        children = []
        for i, streams in enumerate(samples):
            telemetry = stack.enter_context(collector(streams))
            folder = root / f"node-{i}"
            local = dict(env, HOME=str(folder), TMPDIR=str(folder), RUSTFS_CONSOLE_ADDRESS=f"127.0.0.1:{ports[2 + i]}",
                         RUSTFS_BROWSER_REDIRECT_URL=admin[i], RUSTFS_IDENTITY_OPENID_REDIRECT_URI=state["callbacks"][i],
                         RUSTFS_OUTBOUND_ALLOW_ORIGINS=f"{provider},{telemetry}",
                         RUSTFS_OBS_METRIC_ENDPOINT=telemetry + "/v1/metrics", RUSTFS_OBS_TRACE_ENDPOINT=telemetry + "/v1/traces")
            children.append(stack.enter_context(node(binary, folder, local, f"127.0.0.1:{ports[i]}", volumes, streams["stdout"])))
        for i, child in enumerate(children):
            for endpoint in (data[i], admin[i]):
                rotation.wait_http(endpoint + "/health/ready", child, "RustFS", 75)
        report["phase"] = "login"
        for endpoint in admin:
            # Keycloak sets Secure on loopback just as it does for HTTPS. Scope browser behavior to this local fixture.
            policy = DefaultCookiePolicy(allowed_domains=("127.0.0.1",), secure_protocols=("http", "https"))
            oidc.browser_login(state, endpoint, cookie_policy=policy,
                               capture=lambda *parts: logins.append(login_values(*parts)))
            report["logins"] = len(logins)
        # Allow a full export interval after the second callback before stopping the nodes.
        time.sleep(6)
    report["phase"] = "diagnostics"
    markers = logins + [{"client_secret": state["client_secret"], "password": state["password"],
                         "root_secret": env["RUSTFS_SECRET_KEY"], "iam_master_key": env["RUSTFS_IAM_MASTER_KEY"]}]
    report["nodes"] = [summarize(streams, markers) for streams in samples]
    return verified(logins, report["nodes"])


def run(binary, distribution, directory):
    directory.mkdir(parents=True, exist_ok=True)
    report = {"case": "OIDC-103", "phase": "setup", "status": "FAIL", "logins": 0}
    try:
        with tempfile.TemporaryDirectory(prefix="rustfs-oidc-logs-") as temp:
            root = Path(temp).resolve()
            home = root / "keycloak"
            distribution = distribution.resolve()
            shutil.copytree(distribution, home, ignore=lambda src, _: {"data"} if Path(src) == distribution else set())
            if check(binary.resolve(), home, root, report):
                report["status"] = "PASS"
    except Exception:
        # Even provider errors can contain a callback URL. Never include the original exception.
        raise RuntimeError(f"OIDC-103 failed during {report['phase']}") from None
    finally:
        oidc.save(directory / "oidc-103.json", report)
    if report["status"] != "PASS":
        raise RuntimeError("OIDC-103 leaked a login field or received incomplete diagnostics")
    print("OIDC-103 passed on both nodes")
