"""Admin V5 tiering, lifecycle, notification and audit validation controls."""

import re
import time
from uuid import UUID, uuid4

from validation_v5 import run_driver


def request_id():
    return {"requestId": str(uuid4())}


def switches(admin, data):
    current = admin.call("GET", "moduleSwitches")
    desired = {"NOTIFY": data["notify_enabled"], "AUDIT": data["audit_enabled"]}
    if current["name"] != "moduleSwitches" or not current["etag"] or any(type(v) is not bool for v in desired.values()):
        raise AssertionError("invalid module selection")
    patch = [{"module": key, "enabled": value} for key, value in desired.items()]
    code, doc = admin.raw("PATCH", "moduleSwitches", {"name": current["name"], "etag": current["etag"],
                                                      "switches": patch}, dict(request_id(), updateMask="switches"))
    if code == 200 and (doc["name"] != current["name"] or doc.get("reloadState") == "INCOMPLETE"
                        or {row["module"]: row["enabled"] for row in doc["switches"]} != desired):
        raise AssertionError("module change did not take effect")
    return code, doc


def targets(admin, method, path, data, query):
    collection, _, identifier = path.partition("/")
    if method == "GET":
        rows = list(admin.pages(collection, collection, **query))
        names = [row["name"] for row in rows]
        if len(set(names)) != len(names) or any(not name.startswith(collection + "/") for name in names):
            raise AssertionError("invalid target page")
        if query.get("view") == "ONLINE":
            return 200, [row["arn"] for row in rows]
        return 200, rows
    if method == "DELETE":
        row, = (r for r in admin.pages(collection, collection) if r["name"] == path)
        return admin.raw(method, path, query=dict(request_id(), etag=row["etag"]))
    if method != "POST" or not re.fullmatch(r"webhook:[a-z0-9-]+", identifier):
        raise ValueError("invalid test target")
    payload = {"kind": "webhook", "settings": {"endpoint": data["endpoint"]}}
    if "token" in data:
        payload["credentials"] = [{"key": "auth_token", "value": data["token"]}]
    code, doc = admin.raw(method, collection, payload, dict(request_id(), targetId=identifier))
    if code == 200 and (doc["name"] != path or not doc["enabled"] or not doc["etag"]):
        raise AssertionError("wrong webhook target")
    return code, doc


def list_tiers(admin, detail=False):
    rows = list(admin.pages("tiers", "tiers", view="WITH_STATS" if detail else "BASIC"))
    seen = set()
    for row in rows:
        name = row["name"]
        if (not isinstance(name, str) or not name or name in seen or not row.get("etag")
                or not isinstance(row["provider"], str) or not row["provider"]
                or any(field in row for field in ("accessKey", "secretKey", "credentials", "creds"))):
            raise AssertionError("invalid or unredacted tier entry")
        seen.add(name)
    return rows


def remove(admin, path, query):
    row, = (item for item in list_tiers(admin) if "tiers/" + item["name"] == path)
    params = dict(request_id(), etag=row["etag"])
    if query.get("force") == "true":
        params["force"] = "true"
    elif query.get("force", "false") != "false":
        raise ValueError("invalid force flag")
    operation = "operations/tier-change-" + params["requestId"]
    until = time.monotonic() + admin.timeout
    code, doc = admin.raw("DELETE", path, query=params)
    while code in (200, 202):
        if doc["name"] != operation or doc["metadata"]["target"] != "tiers":
            raise AssertionError("unexpected tier operation")
        if doc["done"] is True:
            if doc["metadata"]["state"] != "SUCCEEDED" or doc.get("response") != {} or "error" in doc:
                raise AssertionError("tier removal did not succeed")
            return 200, doc
        if time.monotonic() >= until:
            raise TimeoutError("tier removal still pending")
        time.sleep(1)
        code, doc = admin.raw("GET", operation)
    return code, doc


def transition(admin, method, path, query):
    if path == "transitionJobs" and method == "POST":
        code, doc = admin.raw("POST", path, {"bucket": query["bucket"], "mode": "ASYNC"}, request_id())
        if code in (200, 202):
            name = doc["name"]
            if not name.startswith("transitionJobs/") or doc["bucket"] != query["bucket"] or not doc["etag"]:
                raise AssertionError("unexpected transition receipt")
            UUID(name.split("/", 1)[1])
        return code, doc
    job = path.removesuffix(":cancel")
    job_id = job.split("/", 1)[1]
    UUID(job_id)
    if method == "GET":
        code, doc = admin.raw("GET", job, query={"view": "DETAIL"})
        if code == 200 and doc["job_id"] != job_id:
            raise AssertionError("wrong transition job")
        return code, doc
    if method != "POST" or path != job + ":cancel":
        raise ValueError("unexpected transition action")
    current = admin.call("GET", job)
    if current["name"] != job:
        raise AssertionError("transition job changed")
    code, doc = admin.raw("POST", path, dict(request_id(), etag=current["etag"]))
    if code == 200 and doc["name"] != job:
        raise AssertionError("wrong transition cancellation")
    return code, doc


def apply(admin, method, path, data, query):
    if path == "moduleSwitches":
        return switches(admin, data)
    if path.startswith(("auditTargets", "notificationTargets")):
        return targets(admin, method, path, data, query)
    if path.startswith("transitionJobs"):
        return transition(admin, method, path, query)
    if path == "serviceAccounts:issue":
        code, doc = admin.raw(method, path, data)
        if code == 200 and (doc["serviceAccount"]["parent"] != data["parent"] or not doc["serviceAccount"]["enabled"]):
            raise AssertionError("unexpected account parent")
        return code, doc
    if path.startswith("serviceAccounts/") and method == "DELETE":
        current = admin.call("GET", path)
        if current["name"] != path or current["parent"] != data["parent"]:
            raise AssertionError("service account changed")
        return admin.raw(method, path, query={"etag": current["etag"]})
    if path == "tiers" and method == "POST":
        return admin.raw(method, path, data, dict(query, **request_id()))
    if path == "tiers" and method == "GET":
        return 200, list_tiers(admin, query.get("view") == "WITH_STATS")
    if path.startswith("tiers/") and method == "DELETE":
        return remove(admin, path, query)
    if path == "tierStats" or path.endswith(":verify") or path.endswith("/deletionCheck"):
        return admin.raw(method, path, data, query)
    raise ValueError("unexpected tiering operation")


if __name__ == "__main__":
    run_driver(apply)
