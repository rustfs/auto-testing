"""Recover an actual bucket-create retry against its original deployment."""

from contextlib import closing, contextmanager
from dataclasses import replace
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, HTTPServer
import secrets
import threading
import time
from urllib.parse import parse_qs, urlsplit

if __package__:
    from .registration_loss import HOST, LocalSites
else:
    from registration_loss import HOST, LocalSites


class LocalRelay(HTTPServer):
    def handle_error(self, request, client_address):
        self.events.append({"phase": self.phase, "error": "management relay failed"})


class ManagementRelay(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass  # Never include signed URLs or headers in the test evidence.

    def relay(self):
        server = self.server
        phase = server.phase
        self.connection.settimeout(10)
        size = int(self.headers.get("Content-Length", "0"))
        if not 0 <= size <= 8 * 1024 * 1024 or "Transfer-Encoding" in self.headers:
            raise ValueError("unexpected management request framing")
        body = self.rfile.read(size)
        port = server.replacement if phase == "replacement" else server.original
        with closing(HTTPConnection(HOST, port, timeout=10)) as connection:
            connection.request(self.command, self.path, body=body or None, headers=dict(self.headers))
            response = connection.getresponse()
            payload = response.read()
        url = urlsplit(self.path)
        operation = url.path.rsplit("/", 1)[-1]
        if operation == "join" and (
            url.path != "/minio/admin/v3/site-replication/peer/join"
            or self.headers.get_content_type() != "application/octet-stream" or not body
            or not self.headers.get("Authorization", "").startswith("AWS4-HMAC-SHA256 ")
        ):
            raise ValueError("unexpected site handoff")
        if operation == "bucket-ops":
            query = parse_qs(url.query)
            if query.get("bucket") != [server.bucket]:
                raise ValueError("unexpected retry bucket")
            operation, = query["operation"]
        if operation == "metainfo" and url.query != "peer-state=true":
            raise ValueError("expected a peer identity check")
        server.events.append({
            "phase": phase, "method": self.command, "operation": operation, "status": response.status,
            "signed": "Authorization" in self.headers,
        })
        # Switch before acknowledging the real reachability probe. A successful
        # probe alone must not authorize writes to the replacement deployment.
        if phase == "probe" and operation == "devnull" and response.status == 204:
            server.phase = "replacement"
        self.send_response_only(response.status)
        for key, value in response.getheaders():
            if key.lower() not in {"connection", "transfer-encoding", "content-length"}:
                self.send_header(key, value)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    do_GET = do_PUT = do_POST = do_DELETE = do_PATCH = relay


@contextmanager
def relay(target, spare, bucket, port=0):
    with LocalRelay((HOST, port), ManagementRelay) as server:
        server.original = urlsplit(target.admin_endpoint).port
        server.replacement = urlsplit(spare.admin_endpoint).port if spare else None
        server.phase, server.bucket, server.events = "probe" if port else "setup", bucket, []
        worker = threading.Thread(target=server.serve_forever, args=(0.1,), daemon=True)
        worker.start()
        try:
            yield server
        finally:
            server.shutdown()
            worker.join()


def check_requests(events, *, complete=False):
    requests = events.copy()
    if any("error" in event for event in requests):
        raise AssertionError("management relay failed")
    if any(not event["signed"] for event in requests):
        raise AssertionError("unsigned management request")
    observed = [(e["method"], e["operation"], e["status"]) for e in requests]
    if [e["phase"] for e in requests[:2]] != ["probe", "replacement"] or observed[:2] != [
        ("POST", "devnull", 204), ("GET", "metainfo", 403),
    ]:
        raise AssertionError("expected a reachability probe then a rejected identity check")
    if any(e["phase"] != "restored" for e in requests[2:]):
        raise AssertionError("unexpected request to the replacement deployment")
    replay = [entry for entry in observed[2:] if entry != ("POST", "devnull", 204)]
    if not complete and not replay:
        return
    if not replay or replay[0] != ("GET", "metainfo", 200):
        raise AssertionError("retry ran without verifying the original deployment")
    writes = [entry for entry in replay if entry not in {("GET", "metainfo", 200), ("PUT", "bucket-meta", 200)}]
    expected = [("PUT", "make-with-versioning", 200), ("PUT", "configure-replication", 200)]
    if writes != (expected if complete else expected[:len(writes)]):
        raise AssertionError(f"expected one make followed by one successful configuration, got {writes}")


class RetryOrder(LocalSites):
    def run(self, case_id):
        h = self.harness
        source, target = self.sites
        spare = replace(target, id="replacement", endpoint=h.args.endpoint_c, admin_endpoint=h.args.admin_endpoint_c)
        self.start((spare,))
        replacement_id = self.deployment_id(spare)
        if replacement_id in self.deployments.values():
            raise AssertionError("replacement must have a distinct deployment ID")
        spare_client = h.s3_client(spare)
        bucket = h.bucket_name(case_id, "retry")
        report = {"bucket": bucket, "original": self.deployments[target.id], "replacement": replacement_id}
        revision = h.management_registration(h.site_info(source))["revision"]
        with relay(target, spare, bucket) as setup:
            port = setup.server_port
            self.register(source, replace(target, admin_endpoint=f"http://{HOST}:{port}"), revision)

        def stats():
            return h.normalized_retry_stats(h.site_info(source).get("retryStats"))

        def require_pending(phase):
            observed = stats()
            if not observed or observed[:2] != (2, 0) or not observed[2]:
                raise AssertionError("expected both bucket operations pending with an operator warning")
            report[phase] = {"pending": observed[0], "operatorWarning": bool(observed[2])}

        # Connection refusal marks the peer unreachable and triggers lightweight
        # retries. Closing just one request exercises a different retry path.
        h.create_bucket(h.client_a, bucket)
        require_pending("offline")
        h.wait_bucket(case_id, h.client_b, bucket, present=False)
        server = self.instances.enter_context(relay(target, spare, bucket, port))
        report["requests"] = server.events

        def settled():
            observed = stats()
            check_requests(server.events)
            return observed == (0, 0, ""), server.events

        try:
            h.wait_until(case_id, "replacement identity check", lambda: (
                any(e["phase"] == "replacement" for e in server.events), server.events,
            ), timeout=75)
            check_requests(server.events)
            require_pending("blocked")
            h.wait_bucket(case_id, spare_client, bucket, present=False)
            server.phase = "restored"
            h.wait_until(case_id, "automatic bucket replay", settled, timeout=660)
            check_requests(server.events, complete=True)
            h.created_buckets.append((h.client_b, bucket))
            if any(client.get_bucket_versioning(Bucket=bucket).get("Status") != "Enabled"
                   for client in (h.client_a, h.client_b)):
                raise AssertionError("recovered bucket must have versioning on both sites")
            payload = secrets.token_bytes(36)
            key = "after-recovery"
            version = h.client_a.put_object(Bucket=bucket, Key=key, Body=payload).get("VersionId")
            if not version or version == "null":
                raise AssertionError("source object has no version ID")
            report["object"] = h.wait_object(case_id, h.client_b, bucket, key, payload, expected_version=version)
            time.sleep(32)  # Observe one more lightweight retry tick for duplicate configuration.
            check_requests(server.events, complete=True)
            if stats() != (0, 0, ""):
                raise AssertionError("bucket replay did not settle")
            report["pendingAfterGuard"] = 0
            h.wait_bucket(case_id, spare_client, bucket, present=False)
        finally:
            server.phase = "cleanup"
            evidence = h.save_json(case_id, "retry-order.json", report)
        return [evidence]
