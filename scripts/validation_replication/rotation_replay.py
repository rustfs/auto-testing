"""Verify the first v5 site rotation receipt and count real peer handoffs."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import json
from uuid import uuid4

if __package__:
    from .registration_loss import HOST, LocalSites
    from .retry_order import relay
else:
    from registration_loss import HOST, LocalSites
    from retry_order import relay


def check_receipt(receipt, name):
    metadata = receipt.get("metadata", {})
    if (receipt.get("name") != name or receipt.get("done") is not True or "error" in receipt
            or metadata.get("state") != "SUCCEEDED" or metadata.get("cancelable") is not False
            or receipt.get("response", {}).get("state") != "ROTATED"):
        raise AssertionError("expected a completed site rotation receipt")


def check_handoff(events):
    joins = [event for event in events if event.get("operation") == "join"]
    if any("error" in event for event in events) or len(joins) != 1 or not (
        joins[0]["signed"] and joins[0]["method"] == "PUT" and joins[0]["status"] == 200
    ):
        raise AssertionError("expected one successful signed peer handoff")


class RotationReplay(LocalSites):
    def request(self, resource, payload=None):
        source, _ = self.sites
        status, _, raw = self.harness.signed_request(
            source, "GET" if payload is None else "POST", "/rustfs/admin/v5/" + resource,
            body=None if payload is None else json.dumps(payload).encode(),
            content_type=None if payload is None else "application/json", endpoint=source.admin_endpoint,
        )
        if status != 200:
            raise AssertionError(f"{resource} returned HTTP {status}")
        return self.harness.required_json_object(raw, resource)

    def run(self, case_id):
        h = self.harness
        source, target = self.sites
        if "RotateSiteServiceAccount" not in self.request("apiCapabilities")["methods"]:
            raise AssertionError("RotateSiteServiceAccount was not advertised")
        bucket = h.create_site_bucket(case_id, "rotation")
        revision = h.management_registration(h.site_info(source))["revision"]
        server = self.instances.enter_context(relay(target, None, bucket))
        self.register(source, replace(target, admin_endpoint=f"http://{HOST}:{server.server_port}"), revision)
        server.phase = "rotation"
        request_id = str(uuid4())
        name = "operations/rotate-site-service-account-" + request_id
        body = {
            "requestId": request_id, "sites": ["replicationSites/" + self.deployments[target.id]],
            "etag": self.request("siteReplication")["etag"],
        }

        def rotate():
            return self.request("siteReplication:rotateServiceAccount", body)

        # A later GET or replay may succeed even when the first POST lost its receipt.
        report = {"operation": name, "requests": server.events}
        try:
            first = rotate()
            check_receipt(first, name)
            check_handoff(server.events)
            report["first"] = first["metadata"]["state"]
            current = self.request("siteReplication")["etag"]
            if not current or current == body["etag"]:
                raise AssertionError("site revision did not change after rotation")
            with ThreadPoolExecutor(max_workers=4) as pool:
                replays = [pool.submit(rotate) for _ in range(4)]
            if any(reply.result() != first for reply in replays) or self.request(name) != first:
                raise AssertionError("rotation receipt changed on replay or operation lookup")
            if self.request("siteReplication")["etag"] != current:
                raise AssertionError("replay changed the site revision")
            report["replays"] = len(replays)
            for origin, replica, key in ((h.client_a, h.client_b, "from-a"), (h.client_b, h.client_a, "from-b")):
                payload = key.encode()
                version = origin.put_object(Bucket=bucket, Key=key, Body=payload).get("VersionId")
                if not version or version == "null":
                    raise AssertionError("rotated site did not return a version ID")
                report[key] = h.wait_object(case_id, replica, bucket, key, payload, expected_version=version)
            check_handoff(server.events)
        finally:
            evidence = h.save_json(case_id, "rotation-replay.json", report)
        return [evidence]
