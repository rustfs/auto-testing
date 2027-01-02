"""V5 observations and maintenance transactions for one expansion fixture."""

import re

from .pool_v5 import PoolControl, operation_id, plan_ready, request_id, required


READS = {
    ("GET", "/storageinfo"): ("storage", "view=DETAIL"),
    ("GET", "/pools/list"): ("pools", "view=DETAIL"),
    ("GET", "/pools/maintenance/status"): ("poolMaintenance", "view=DETAIL"),
    ("GET", "/decommission/status"): ("decommissions", "view=DETAIL"),
    ("GET", "/rebalance/status"): ("rebalance", "view=DETAIL"),
    ("GET", "/scanner/status"): ("scanner", "view=DETAIL"),
    ("GET", "/datausageinfo"): ("dataUsage", "view=DETAIL"),
    ("GET", "/info"): ("cluster", "view=DETAIL"),
    ("GET", "/tier"): ("tiers", ""),
    ("POST", "/background-heal/status"): ("backgroundHeal", ""),
}


class ExpansionControl:
    """Hold only the plan and the window opened by this process on this coordinator."""

    def __init__(self, send):
        self.send = send
        self.control = PoolControl(send)
        self.entered = self.approved = None

    def status(self):
        live = self.control.request("GET", "poolMaintenance", query="view=DETAIL")
        if (live.get("name") != "poolMaintenance" or type(live.get("active")) is not bool
                or live.get("pendingCommit") is not False or not live.get("activePools")
                or live.get("activePoolCount") != len(live["activePools"])):
            raise AssertionError("incomplete or unsettled V5 pool topology")
        return live

    def owned(self):
        live = self.status()
        if (not self.entered or not live["active"]
                or required(live, "maintenanceId") != required(self.entered, "maintenanceId")):
            raise AssertionError("the fixture no longer owns this maintenance window")
        return live

    def enter(self, mode):
        before = self.status()
        if before["active"] or self.entered:
            raise AssertionError("refusing to take over a maintenance window")
        _, pools = self.control.inventory()
        code, doc = self.send("POST", "pools:enterMaintenance", {
            "mode": mode.upper(), "reason": "Expansion validation", "requestId": request_id(),
            "etag": required(before, "etag"), "pools": [pool["name"] for pool in pools],
        }, "")
        if code == 200:
            if doc.get("active") is not True or doc.get("configLocked") is not True:
                raise AssertionError("no maintenance lock")
            required(doc, "maintenanceId")
            self.entered = doc
            self.approved = None
            self.owned()
        return code, doc

    def check(self, body, preflight):
        self.approved = None
        window = self.owned() if preflight else None
        spec = body.get("volumesSpec")
        config = self.control.config(spec.split() if spec is not None else None)
        payload = {"config": config}
        if preflight:
            payload.update(maintenanceId=window["maintenanceId"], etag=self.control.inventory()[0])
        method = "pools:preflightReload" if preflight else "pools:checkConfig"
        status, doc = self.send("POST", method, payload, "")
        if status == 200:
            if preflight:
                ready = (doc.get("maintenanceActive") is True and doc.get("etag") == payload["etag"]
                         and plan_ready(doc))
                if ready:
                    self.approved = (dict(body), doc)
                doc = {k: v for k, v in doc.items() if k != "planId"}
                doc["readyForHotReload"] = ready
            else:
                doc["canExitMaintenance"] = doc.get("valid") is True and doc.get("issues") == []
        return status, doc

    def exit(self, body):
        before = self.owned()
        if not body.get("apply"):
            result = self.control.abort(before)
        else:
            candidate = {key: value for key, value in body.items() if key != "apply"}
            if self.approved is None:
                # Invalid candidates get no plan. Exercise the server's admission
                # guard and require it to leave the owned window intact.
                code, reply = self.send("POST", "pools:reload", {
                    "maintenanceId": before["maintenanceId"], "requestId": request_id(),
                    "etag": self.control.inventory()[0],
                }, "")
                if code != 400 or self.owned()["topologyGeneration"] != before["topologyGeneration"]:
                    raise AssertionError("reload without approval was not rejected safely")
                return code, reply
            requested, plan = self.approved
            if requested != candidate:
                raise AssertionError("candidate changed after preflight")
            self.control.reload(before, plan, 120)
            result = self.status()
            if result["active"] or result["activeVolumes"] != plan["candidateVolumes"]:
                raise AssertionError("serving topology differs from the approved candidate")
            previous = int(required(before, "topologyGeneration"))
            current = int(required(result, "topologyGeneration"))
            result.update(previousGeneration=previous, newGeneration=current, reloaded=current > previous,
                          previousPoolCount=before["activePoolCount"], newPoolCount=result["activePoolCount"],
                          zeroDowntime=before["processPid"] == result["processPid"], maintenanceExited=True)
        self.entered = self.approved = None
        return 200, result

    def request(self, method, path, body):
        if (method, path) in READS:
            resource, query = READS[method, path]
            code, doc = self.send("GET", resource, None, query)
            if code == 200 and resource == "rebalance" and doc["state"] != "NOT_STARTED":
                detail = doc["detail"]
                if doc["operation"] != "operations/rebalance-" + required(detail, "id"):
                    raise AssertionError("rebalance status identity changed")
                return code, detail
            if code == 200 and resource == "tiers":
                return code, doc["tiers"]
            return code, doc
        if method == "POST":
            if path == "/pools/maintenance/enter":
                return self.enter(body["mode"])
            if path == "/pools/maintenance/exit":
                return self.exit(body)
            if path in {"/pools/config/check", "/pools/preflight"}:
                return self.check(body, path == "/pools/preflight")
            if path == "/rebalance/start":
                status, receipt = self.send("POST", "cluster:startRebalance", {}, "")
                if status in (200, 202):
                    receipt = {**receipt, "id": operation_id(receipt)}
                return status, receipt
            match = re.fullmatch(r"/pools/decommission\?pool=(\d+)&by-id=true", path)
            if match:
                etag, pools = self.control.inventory()
                selected = pools[int(match[1])]["name"]
                status, doc = self.send("POST", "decommissions", {
                    "pools": [selected], "etag": etag,
                }, "requestId=" + request_id())
                if status in (200, 202) and doc.get("pools") != [selected]:
                    raise AssertionError("decommission receipt changed the selected pool")
                return status, doc
        raise ValueError(f"unsupported V5 expansion action {method} {path}")
