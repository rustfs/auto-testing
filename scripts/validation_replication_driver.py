"""Signed V5 replication controls for the two-site shell scenarios."""

import json
import os
from types import SimpleNamespace
from urllib.parse import urlsplit
from uuid import uuid4

from validation_replication.site_v5 import SiteReplication, assert_status, topology_snapshot
from validation_v5 import Admin, issue_identity, management_origin, run_driver


def target_origin(row):
    return ("https://" if row["secure"] else "http://") + row["endpoint"]


def targets(admin, method, data, query):
    collection = f'buckets/{query["bucket"]}/replicationTargets'
    if method == "POST":
        if data["type"] != "replication" or data["skipTlsVerify"]:
            raise ValueError("expected a verified replication destination")
        return admin.raw("POST", collection, {
            "source": {"provider": "S3", "endpoint": target_origin(data), "bucket": data["targetbucket"]},
            "credentials": data["credentials"],
        }, {"requestId": str(uuid4())})
    rows = list(admin.pages(collection, "replicationTargets"))
    if method == "GET":
        return 200, rows
    arn = query["arn"] if method == "DELETE" else data["arn"]
    current, = (r for r in rows if r["arn"] == arn)
    if current["name"] != f"{collection}/{arn}" or not current["etag"]:
        raise AssertionError("invalid replication target revision")
    name = current["name"]
    if method == "DELETE":
        return admin.raw(method, name, query={"etag": current["etag"]})
    if method != "PATCH":
        raise ValueError("unexpected target method")
    if query.get("healthcheck") == "true":
        if data.get("etag") != current["etag"]:
            raise AssertionError("replication target changed before validation update")
        patch = {"options": {"healthCheckDuration": data["options"]["healthCheckDuration"]}}
    elif query.get("creds") == "true" and query.get("tls") == "true":
        if data["targetbucket"] != current["source"]["bucket"]:
            raise AssertionError("replication destination bucket changed")
        patch = {"source": {"provider": "S3", "endpoint": target_origin(data), "bucket": data["targetbucket"]},
                 "credentials": data["credentials"], "options": {"skipTlsVerify": data["skipTlsVerify"]}}
    else:
        raise ValueError("unexpected target mutation")
    mask = ",".join(patch)
    if "bindSite" in data:
        patch["bindSite"] = data["bindSite"]
    return admin.raw("PATCH", name, dict(patch, name=name, etag=current["etag"]),
                     {"updateMask": mask, "requestId": str(uuid4())})


def sites(admin):
    def peer(prefix):
        endpoint = os.environ[prefix + "_ENDPOINT"].rstrip("/")
        endpoint_admin = management_origin(endpoint, int(os.environ[prefix + "_PORT"]))
        return SimpleNamespace(id=os.environ[prefix + "_NAME"], endpoint=endpoint, admin_endpoint=endpoint_admin,
                               access_key=os.environ["RUSTFS_ACCESS_KEY"], secret_key=os.environ["RUSTFS_SECRET_KEY"])

    def request(site, method, path, *, payload=None, query=""):
        client = Admin(site.admin_endpoint, site.access_key, site.secret_key, admin.region, admin.timeout)
        code, doc = client.raw(method, path, payload, query)
        return code, {}, json.dumps(doc).encode()

    owner, other = peer("PRIMARY"), peer("SECONDARY")
    if urlsplit(owner.admin_endpoint) != admin.endpoint:
        raise ValueError("site mutation must use the primary management endpoint")
    return SiteReplication(request, owner, other)


def resync(admin, method, data):
    if method == "POST":
        code, doc = admin.raw("POST", "siteResyncs", {"site": data["resource"]}, {"requestId": str(uuid4())})
    else:
        if not data["name"].startswith("siteResyncs/") or data["name"].count("/") != 1:
            raise AssertionError("invalid resync name")
        code, doc = admin.raw("GET", data["name"])
    if code != 200:
        return code, doc
    if (doc["site"] != (data["resource"] if method == "POST" else data["site"])
            or method == "GET" and doc["name"] != data["name"]):
        raise AssertionError("resync operation changed")
    seen = set()
    while token := doc.pop("nextPageToken", None):
        if token in seen:
            raise AssertionError("repeated resync page")
        seen.add(token)
        page = admin.call("GET", doc["name"], query={"pageToken": token})
        if page["name"] != doc["name"] or page["site"] != doc["site"] or page["etag"] != doc["etag"]:
            raise AssertionError("resync changed while paging")
        doc["buckets"].extend(page["buckets"])
        doc["nextPageToken"] = page.get("nextPageToken")
    return code, doc


def apply(admin, method, resource, data, query):
    if resource == "replicationTargets":
        return targets(admin, method, data, query)
    if resource == "replicationDiffs":
        key = str(uuid4())
        payload = {"bucket": "buckets/" + query["bucket"], "prefix": query["prefix"]}
        code, receipt = admin.raw("POST", resource, payload, {"requestId": key})
        if code != 200:
            return code, receipt
        if (receipt["name"] != "operations/create-replication-diff-" + key
                or receipt.get("done") is not True or "error" in receipt
                or receipt["metadata"]["state"] != "SUCCEEDED"
                or receipt["response"]["name"] != "artifacts/replication-diff-" + key):
            raise AssertionError("unconfirmed replication diff")
        report = admin.json_artifact(receipt["response"])
        if report["bucket"] != query["bucket"] or report["prefix"] != query["prefix"]:
            raise AssertionError("replication diff selection changed")
        return code, report
    if resource == "siteReplication":
        raw = admin.call("GET", resource, query={"view": "HEALTH"})
        info = topology_snapshot(raw)
        if info["enabled"]:
            local, = (site for site in info["sites"] if site["resource"] == raw["localSite"])
            info["name"] = local["name"]
        return 200, info
    if resource == "siteReplication/status":
        doc = admin.call("GET", resource)
        assert_status(doc)
        return 200, doc
    if resource in ("siteReplication:addSites", "siteReplication:removeSites"):
        api = sites(admin)
        code, _, result = api.add() if resource.endswith(":addSites") else api.remove()
        return code, json.loads(result)
    if resource == "siteResyncs":
        return resync(admin, method, data)
    if method == "PATCH" and resource.startswith("policies/"):
        current = admin.call("GET", resource)
        if current["name"] != resource:
            raise AssertionError("policy name changed")
        return admin.raw("PATCH", resource, {"name": resource, "etag": current["etag"], "document": data},
                         {"updateMask": "document", "requestId": str(uuid4())})
    return issue_identity(admin, method, resource, data, query)


if __name__ == "__main__":
    run_driver(apply)
