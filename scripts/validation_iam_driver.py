"""V5 control operations for the isolated IAM test environment."""

import os

from validation_v5 import issue_identity, management_origin, run_driver


def apply(admin, method, resource, data, query):
    if method == "GET" and resource == "policies":
        return 200, {"policies": list(admin.pages("policies", "policies"))}
    if method == "POST" and resource == "accessKeys:search":
        rows, seen = [], set()
        payload = dict(data)
        while True:
            page = admin.call("POST", resource, payload)
            if not isinstance(page.get("accessKeys"), list):
                raise AssertionError("missing access key collection")
            rows.extend(page["accessKeys"])
            token = page.get("nextPageToken")
            if not token:
                return 200, {"accessKeys": rows}
            if token in seen:
                raise AssertionError("repeated access key page")
            seen.add(token)
            payload["pageToken"] = token
    if method == "POST" and resource.startswith("users/") and resource.endswith((":enable", ":disable")):
        name, action = resource.rsplit(":", 1)
        current = admin.call("GET", name)
        if current["name"] != name:
            raise AssertionError("user identity changed")
        code, result = admin.raw(method, resource, {"etag": current["etag"]})
        if code == 200 and (result.get("name") != name or result.get("status") != action.upper() + "D"):
            raise AssertionError("unconfirmed user status change")
        return code, result
    if method == "DELETE" and resource.startswith("users/"):
        # V5 only removes an unbound user. Remove the test principal's own
        # explicit bindings first and use a fresh revision for deletion.
        result = admin.call("POST", "policyBindings:search", {"principals": [resource]})
        binding, = result["policyBindings"]
        if binding["principal"] != resource or result.get("nextPageToken"):
            raise AssertionError("unexpected cleanup principal")
        expected = query.pop("fixturePolicies")
        allowed = set() if expected == "none" else {"policies/" + name for name in expected.split(",")}
        if not set(binding["policies"]).issubset(allowed):
            raise AssertionError("refusing cleanup of unrelated bindings")
        if binding["policies"]:
            released = admin.call("POST", "policyBindings:detach", {
                "principal": resource, "policies": binding["policies"], "etag": binding["etag"],
            })
            if released["principal"] != resource or released["policies"]:
                raise AssertionError("fixture user still bound")
    return issue_identity(admin, method, resource, data, query)


if __name__ == "__main__":
    # Management runs on the same host and configured console listener as the test topology.
    endpoint = management_origin(os.environ["RUSTFS_V5_S3"], int(os.environ["RUSTFS_V5_PORT"]))
    override = os.getenv("RUSTFS_V5_ENDPOINT", "")
    if override and override.rstrip("/") != endpoint:
        raise SystemExit("management endpoint does not match the test topology")
    os.environ["RUSTFS_V5_ENDPOINT"] = endpoint
    run_driver(apply)
