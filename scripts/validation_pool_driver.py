"""Apply only a V5 pool plan bound to the selected maintenance window."""

import json
import shlex
import sys

from validation_pool.pool_v5 import PoolControl, operation_id, plan_ready, request_id, required
from validation_v5 import Admin, RequestError


def change_decommission(control, action, index):
    etag, pools = control.inventory()
    if not 0 <= index < len(pools):
        raise AssertionError("pool index not in current topology")
    name = pools[index]["name"]
    if action == "decommission":
        task = control.request("POST", "decommissions", {"pools": [name], "etag": etag},
                               query={"requestId": request_id()})
        if task.get("pools") != [name] or task["progress"]["state"] not in {"RUNNING", "QUEUED", "COMPLETE"}:
            raise AssertionError("decommission was not admitted for the selected source")
        return task
    listing = control.request("GET", "decommissions", query={"pool": name})
    tasks = listing["decommissions"]
    if not tasks and not listing.get("nextPageToken"):
        return {"state": "NOT_STARTED"}
    if len(tasks) != 1 or tasks[0]["pools"] != [name] or listing.get("nextPageToken"):
        raise AssertionError("expected exactly one task for the current source pool")
    task = tasks[0]
    resource = required(task, "name")
    if not resource.startswith("decommissions/") or len(resource.split("/")) != 2:
        raise AssertionError("invalid decommission name")
    reply = control.request("POST", resource + ":clear", {"etag": required(task, "etag"), "requestId": request_id()})
    if reply != {}:
        raise AssertionError("unexpected decommission clear response")
    return reply


def apply(control, action, data):
    if action in {"decommission", "clear"}:
        return change_decommission(control, action, int(data["index"]))
    if action == "rebalance":
        receipt = control.request("POST", "cluster:startRebalance", {})
        return {"id": operation_id(receipt)}
    if action == "enter":
        return control.enter(data["mode"].upper(), "auto-testing zero-downtime hot-reload")
    window = data["window"]
    if action == "abort":
        return control.abort(window)
    if action in {"preflight", "check"}:
        volumes = shlex.split(data["volumes"])
        report = control.validate(window, control.config(volumes), preflight=action == "preflight")
        if report["valid"] is not True or report.get("issues") != [] or report["candidateVolumes"] != volumes:
            raise AssertionError(f"{action} rejected the requested volumes")
        if action == "preflight" and not plan_ready(report):
            raise AssertionError("pool preflight did not issue a plan")
        return report
    if action == "reload":
        return control.reload(window, data["plan"], data["timeout"])
    raise ValueError("invalid pool action")


def main():
    def send(method, resource, payload, query):
        code, doc = admin.raw(method, resource, payload, query)
        if code not in (200, 202):
            raise RequestError(code, doc)
        return code, doc

    admin = Admin.environment()
    try:
        result = apply(PoolControl(send), sys.argv[1], json.load(sys.stdin))
        print(json.dumps({"code": 200, "body": result}, separators=(",", ":")))
    except RequestError as error:
        print(json.dumps({"code": error.code, "body": error.document}, separators=(",", ":")))


if __name__ == "__main__":
    main()
