"""V5 control actions used by the KMS validation package."""

import os
from uuid import uuid4

from validation_v5 import issue_identity, run_driver


def apply(admin, method, target, payload, query):
    request = str(uuid4())
    if target == "kms:configure":
        # Authorization is enforced independently for the write, including the
        # denial probe whose principal may not have read access to kms.
        code, current = admin.raw("GET", "kms")
        if code not in (200, 403):
            return code, current
        if current.get("state") == "NOT_CONFIGURED" and payload.get("backend_type") == "Local":
            payload["master_key"] = os.environ["RUSTFS_KMS_LOCAL_MASTER_KEY"]
        payload = {"configuration": payload, "etag": current.get("etag", ""), "requestId": request}
    elif target in ("kms:start", "kms:clearCache"):
        payload = {"requestId": request}
    elif target.startswith("kmsKeys/") and method in ("POST", "PATCH"):
        resource, _, action = target.partition(":")
        if action != "generateDataKey":
            code, current = admin.raw("GET", resource)
            if code != 200:
                raise AssertionError(f"key revision unavailable (HTTP {code})")
            if current["name"] != resource:
                raise AssertionError("KMS key identity changed")
            payload = dict(payload or {}, etag=current["etag"])
            if method == "PATCH":
                query = {"updateMask": "description", "requestId": request}
                payload["name"] = resource
            elif action != "destroy":
                payload["requestId"] = request
    elif target == "kms:rekey":
        payload["requestId"] = request
    elif target == "kms/rekeyStatus:cancel":
        current = admin.call("GET", "kms/rekeyStatus")
        operation = current["operation"]
        if operation != payload["operation"] or not operation.startswith("operations/kms-rekey-"):
            raise AssertionError("rekey operation changed")
        target = operation + ":cancel"
        payload = {"requestId": request}
    elif target in ("kmsLocalBackups", "kmsLocalRestores", "kmsLocalRestores:abort"):
        query = {"requestId": request}
        payload = payload or {}
    else:
        return issue_identity(admin, method, target, payload, query)
    return admin.raw(method, target, payload, query)


if __name__ == "__main__":
    run_driver(apply)
