"""V5 pool operations for the validation harness and the packaged pool driver."""

import re
import time
import uuid


def request_id():
    return str(uuid.uuid4())


def required(document, key):
    value = document.get(key)
    if not isinstance(value, str) or not value:
        raise AssertionError(f"missing {key} in V5 pool response")
    return value


def operation_id(receipt):
    name = required(receipt, "name")
    match = re.fullmatch(r"operations/rebalance-([^/]+)", name)
    if not match or not isinstance(receipt.get("done"), bool) or "error" in receipt:
        raise AssertionError("expected an acknowledged rebalance operation")
    return match[1]


def plan_ready(report):
    if report.get("valid") is not True:
        return False
    if report.get("issues") != [] or not isinstance(report.get("candidateVolumes"), list):
        raise AssertionError("pool preflight omitted the validated candidate")
    required(report, "etag")
    required(report, "planId")
    return True


class PoolControl:
    def __init__(self, send):
        self.send = send

    def request(self, method, resource, payload=None, expected=(200,), query=""):
        code, data = self.send(method, resource, payload, query)
        if code not in expected or not isinstance(data, dict):
            reason = data.get("error", {}).get("details", [{}])[0].get("reason") if isinstance(data, dict) else None
            raise AssertionError(f"{method} {resource} HTTP {code} {reason}")
        return data

    def window(self):
        value = self.request("GET", "poolMaintenance")
        if value.get("name") != "poolMaintenance" or type(value.get("active")) is not bool:
            raise AssertionError("invalid maintenance state")
        if value.get("pendingCommit") is not False:
            raise AssertionError("maintenance has an outstanding commit")
        if value["active"]:
            required(value, "maintenanceId")
        required(value, "etag")
        return value

    def inventory(self):
        from urllib.parse import urlencode
        pools = []
        tokens = set()
        etag = None
        query = "view=OPERATIONS"
        while True:
            page = self.request("GET", "pools", query=query)
            revision = required(page, "snapshotEtag")
            if etag and etag != revision:
                raise AssertionError("pool topology changed during listing")
            etag = revision
            pools.extend(page["pools"])
            token = page.get("nextPageToken")
            if not token:
                break
            if token in tokens:
                raise AssertionError("pool page loop")
            tokens.add(token)
            query = urlencode({"view": "OPERATIONS", "pageToken": token})
        pools.sort(key=lambda p: p["poolIndex"])
        if (not pools or [p["poolIndex"] for p in pools] != list(range(len(pools)))
                or len({p["name"] for p in pools}) != len(pools)
                or not all(re.fullmatch(r"pools/[0-9a-f]{64}", p["name"]) for p in pools)):
            raise AssertionError("missing or duplicate pool identity")
        return etag, pools

    def config(self, volumes):
        if volumes is None:
            return {"source": "FILE"}
        _, pools = self.inventory()
        fields = ("stripeWidth", "standardParity", "rrsParity")
        geometry = {key: pools[0][key] for key in fields}
        if not all(all(row[key] == value for key, value in geometry.items()) for row in pools):
            raise AssertionError("the live pools disagree on stripe width or parity")
        return {"source": "INLINE", "pools": [dict(geometry, endpoints=[volume]) for volume in volumes]}

    def enter(self, mode, reason):
        prior = self.window()
        if prior["active"]:
            raise AssertionError("an existing maintenance window cannot be taken over")
        _, pools = self.inventory()
        entered = self.request("POST", "pools:enterMaintenance", {
            "pools": [row["name"] for row in pools], "mode": mode, "reason": reason,
            "etag": prior["etag"], "requestId": request_id(),
        })
        if (entered.get("active") is not True or entered.get("configLocked") is not True
                or entered.get("maintenanceId") != required(self.window(), "maintenanceId")):
            raise AssertionError("unconfirmed pool maintenance window")
        return entered

    def validate(self, window, config, *, preflight=False, expected=(200,)):
        payload = {"config": config}
        if preflight:
            payload["maintenanceId"] = required(window, "maintenanceId")
            payload["etag"], _ = self.inventory()
        return self.request("POST", "pools:preflightReload" if preflight else "pools:checkConfig",
                            payload, expected=expected)

    def reload(self, window, plan, timeout):
        if not plan_ready(plan):
            raise AssertionError("refusing to apply a failed pool preflight")
        key = request_id()
        payload = {"planId": plan["planId"], "maintenanceId": required(window, "maintenanceId"),
                   "etag": plan["etag"], "requestId": key}
        receipt = self.request("POST", "pools:reload", payload, expected=(200, 202))
        return self.wait_reload(key, receipt, plan, timeout)

    def wait_reload(self, key, receipt, plan, timeout):
        resource = f"operations/reload-pools-{key}"
        deadline = time.monotonic() + timeout
        while receipt.get("name") == resource and receipt.get("done") is False and time.monotonic() < deadline:
            time.sleep(0.5)
            receipt = self.request("GET", resource)
        if (receipt.get("name") != resource or receipt.get("done") is not True or "error" in receipt
                or receipt["metadata"]["state"] != "SUCCEEDED" or receipt["response"]["name"] != "storage"):
            raise AssertionError(f"reload did not complete successfully: {resource}")
        live = self.window()
        if (live["active"] is not False or live["configLocked"] is not False
                or live["activeVolumes"] != plan["candidateVolumes"]
                or len(receipt["response"]["totalSets"]) != len(live["activeVolumes"])):
            raise AssertionError("serving node did not publish the planned topology")
        return live

    def abort(self, window):
        reply = self.request("POST", "pools:exitMaintenance", {
            "maintenanceId": required(window, "maintenanceId"), "etag": required(window, "etag"),
            "requestId": request_id(),
        })
        if reply.get("active") is not False or reply.get("pendingCommit") is not False:
            raise AssertionError("maintenance abort did not close the window")
        return reply
