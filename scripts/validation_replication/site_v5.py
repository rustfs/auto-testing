"""Admin V5 site replication operations shared by the validation scenarios."""

import json
import time
import uuid


def _required(document, field):
    value = document.get(field)
    if not isinstance(value, str) or not value:
        raise AssertionError(f"V5 response omitted {field}")
    return value


def _count(document, field):
    value = _required(document, field)
    if not value.isascii() or not value.isdecimal():
        raise AssertionError(f"V5 response has an invalid {field}")
    return int(value)


def topology_snapshot(info):
    """Project verified V5 observations onto the membership oracle's inputs."""
    if info.get("name") != "siteReplication" or type(info.get("enabled")) is not bool:
        raise AssertionError("missing site replication state")
    work = info.get("operationSummary")
    if not isinstance(work, dict) or not isinstance(info.get("sites"), list):
        raise AssertionError("missing site operation summary or membership")
    peers = []
    for peer in info["sites"]:
        resource = _required(peer, "name")
        deployment = resource.removeprefix("replicationSites/")
        if deployment == resource or not uuid.UUID(deployment).int:
            raise AssertionError("invalid peer deployment")
        peers.append({
            "deploymentID": deployment,
            "resource": resource,
            "etag": _required(peer, "etag"),
            "name": _required(peer, "displayName"),
            "endpoint": _required(peer, "s3Endpoint"),
            "adminEndpoint": _required(peer, "adminEndpoint"),
            "sync": "enable" if peer["state"] == "ENABLED" else "disable",
            "replicate-ilm-expiry": peer["options"]["replicateIlmExpiry"],
        })
    if not info["enabled"]:
        if info.get("healthStatus", {}).get("state") != "NOT_CONFIGURED":
            raise AssertionError("disabled replication has no confirmed health state")
        # The coordinator may retain its own row to fence stale removal receipts.
        if peers and (len(peers) != 1 or peers[0]["resource"] != info.get("localSite")):
            raise AssertionError("disabled replication still lists a remote site")
        peers = []
    retries = {"pending": _count(work, "pendingRetries"), "failed": _count(work, "failedRetries")}
    return {
        "etag": _required(info, "etag"),
        "enabled": info["enabled"],
        "sites": peers,
        "serviceAccountFingerprint": work.get("serviceAccountFingerprint"),
        "pendingOperation": work.get("pendingOperation"),
        "retryStats": retries if any(retries.values()) else None,
    }


def assert_status(document):
    if document.get("name") != "siteReplication/status" or document.get("state") not in {"HEALTHY", "DRIFT"}:
        raise AssertionError("site status unavailable or degraded")
    peers = document["peers"]
    if len(peers) != 2 or len({peer["site"] for peer in peers}) != 2:
        raise AssertionError("expected two distinct replication peers")
    for peer in peers:
        if peer["state"] != "REACHABLE":
            raise AssertionError("unreachable site peer")
        for counter in ("pendingCount", "failedCount"):
            _count(peer["queue"], counter)
    for field in ("buckets", "users", "groups", "policies", "ilmExpiryRules"):
        _count(document["inventoryMaxima"], field)


class SiteReplication:
    def __init__(self, request, primary, secondary):
        self.request = request
        self.primary = primary
        self.secondary = secondary

    def read(self, site, path, query=""):
        code, _, body = self.request(site, "GET", path, query=query)
        if code != 200:
            raise AssertionError(f"{site.id} {path} returned HTTP {code}")
        return json.loads(body)

    def info(self, site):
        return topology_snapshot(self.read(site, "siteReplication", "view=HEALTH"))

    def register(self):
        sites = (self.primary, self.secondary)
        bindings = []
        for peer in sites:
            deployment = _required(self.read(peer, "cluster"), "deploymentId")
            if not uuid.UUID(deployment).int or any(deployment == old for old, _ in bindings):
                raise AssertionError("expected distinct non-empty deployments")
            bindings.append((deployment, peer))
        path = "siteReplication/adminEndpoint"
        missing = []
        for owner in sites:
            for deployment, peer in bindings:
                status, _, body = self.request(owner, "GET", path, query=f"deploymentId={deployment}")
                binding = json.loads(body)
                if status == 404 and binding["error"]["details"][0]["reason"] == "SITE_ADMIN_ENDPOINT_NOT_FOUND":
                    missing.append((owner, deployment, peer))
                elif (status != 200 or binding.get("deploymentId") != deployment
                      or binding.get("dataEndpoint") != peer.endpoint
                      or binding.get("adminEndpoint") != peer.admin_endpoint
                      or type(binding.get("revision")) is not int or binding["revision"] < 1):
                    raise AssertionError(f"{owner.id} has a conflicting endpoint for {peer.id}")
        for owner, deployment, peer in missing:
            payload = {"dataEndpoint": peer.endpoint, "adminEndpoint": peer.admin_endpoint,
                       "expectedDeploymentId": deployment, "expectedRevision": 0,
                       "accessKey": peer.access_key, "secretKey": peer.secret_key}
            status, _, body = self.request(owner, "PUT", path, payload=payload)
            if status != 200 or json.loads(body) != {"deploymentId": deployment, "revision": 1}:
                raise AssertionError(f"{owner.id} could not register {peer.id}: HTTP {status}")

    def _submit(self, action, payload, *, negative=False):
        request_id = str(uuid.uuid4())
        prefix = {
            "addSites": "add-replication-sites",
            "removeSites": "validate-remove-replication-sites" if payload.get("validateOnly") else "remove-replication-sites",
            "rotateServiceAccount": "rotate-site-service-account",
        }[action]
        name = f"operations/{prefix}-{request_id}"
        status, headers, body = self.request(
            self.primary, "POST", f"siteReplication:{action}", payload=dict(payload, requestId=request_id)
        )
        if negative:
            if status != 412 or json.loads(body)["error"]["details"][0]["reason"] != "PRECONDITION_FAILED":
                raise AssertionError(f"invalid credentials were not rejected: HTTP {status}")
            return status, headers, body
        if status != 200:
            raise AssertionError(f"{action} returned HTTP {status} for {name}")
        receipt = json.loads(body)
        deadline = time.monotonic() + 90
        while receipt.get("name") == name and receipt.get("done") is False and time.monotonic() < deadline:
            time.sleep(0.5)
            receipt = self.read(self.primary, name)
        if (receipt.get("name") != name or receipt.get("done") is not True or "error" in receipt
                or receipt["metadata"]["state"] != "SUCCEEDED" or not isinstance(receipt["response"], dict)):
            raise AssertionError(f"unconfirmed operation {name}")
        return status, headers, json.dumps(receipt).encode()

    def add(self, *, invalid_secret=None):
        self.register()
        sites = []
        for peer in (self.primary, self.secondary):
            secret = invalid_secret if invalid_secret and peer is self.secondary else peer.secret_key
            sites.append({"displayName": peer.id, "s3Endpoint": peer.endpoint, "adminEndpoint": peer.admin_endpoint,
                          "credentials": {"accessKey": peer.access_key, "secretKey": secret}})
        payload = {"sites": sites, "etag": self.info(self.primary)["etag"]}
        return self._submit("addSites", payload, negative=invalid_secret is not None)

    def change_ilm(self, enabled):
        body = {"name": "siteReplication", "replicateIlmExpiry": enabled, "etag": self.info(self.primary)["etag"]}
        return self.request(self.primary, "PATCH", "siteReplication", payload=body,
                            query=f"requestId={uuid.uuid4()}&updateMask=replicateIlmExpiry")

    def rename(self, peer, name):
        body = {"name": peer["resource"], "displayName": name, "etag": peer["etag"]}
        return self.request(self.primary, "PATCH", peer["resource"], payload=body,
                            query=f"requestId={uuid.uuid4()}&updateMask=displayName")

    def selection(self):
        info = self.info(self.primary)
        members = {(peer["endpoint"], peer["adminEndpoint"]): peer["resource"] for peer in info["sites"]}
        if len(info["sites"]) != 2 or set(members) != {
            (site.endpoint, site.admin_endpoint) for site in (self.primary, self.secondary)
        }:
            raise AssertionError("refusing to change unrelated membership")
        return {"etag": info["etag"], "sites": [members[self.secondary.endpoint, self.secondary.admin_endpoint]]}

    def rotate(self):
        return self._submit("rotateServiceAccount", self.selection())

    def remove(self):
        selection = self.selection()
        _, _, data = self._submit("removeSites", dict(selection, validateOnly=True))
        preview = json.loads(data)["response"]
        if (preview.get("removalProtocol") != "DURABLE_ALL_PEERS_V2"
                or preview.get("etag") != selection["etag"] or not preview.get("planId")):
            raise AssertionError("invalid site removal preview")
        return self._submit("removeSites", dict(selection, validateOnly=False, planId=preview["planId"]))

    def resync(self, peer):
        resource = peer["resource"]
        code, _, body = self.request(self.primary, "POST", "siteResyncs",
                                     query=f"requestId={uuid.uuid4()}", payload={"site": resource})
        if code != 200:
            raise AssertionError(f"start resync returned HTTP {code}")
        job = json.loads(body)
        name = _required(job, "name")
        if not name.startswith("siteResyncs/") or len(name.split("/")) != 2 or not name.split("/")[1]:
            raise AssertionError("invalid resync resource")
        responses = {"start": job}

        def state(document):
            if document["name"] != name or document["site"] != resource:
                raise AssertionError("resync changed operation or peer")
            current = document["progress"]["state"]
            if current not in {"COMPLETED", "RUNNING", "PENDING", "CANCELLING", "CANCELLED"} or _count(document, "failedBuckets"):
                raise AssertionError(f"unexpected resync status: {current}")
            return current

        state(job)
        status = self.read(self.primary, name)
        responses["status"] = status
        deadline = time.monotonic() + 90
        while state(status) in {"RUNNING", "PENDING"}:
            prior = _required(status, "etag")
            code, _, data = self.request(self.primary, "POST", f"{name}:cancel",
                                         payload={"etag": prior, "requestId": str(uuid.uuid4())})
            if code == 409 and json.loads(data)["error"]["details"][0]["reason"] == "ETAG_MISMATCH":
                # Only this operation can be retried. Finishing the last bucket
                # can legitimately race the conditional cancel.
                status = self.read(self.primary, name)
                if time.monotonic() >= deadline or _required(status, "etag") == prior:
                    raise AssertionError("resync conflict without observable progress")
                continue
            if code != 200:
                raise AssertionError(f"cancel resync returned HTTP {code}")
            responses["cancel"] = json.loads(data)
            state(responses["cancel"])
            break
        while state(status) not in {"COMPLETED", "CANCELLED"}:
            if time.monotonic() >= deadline:
                raise AssertionError("resync did not reach a terminal state")
            time.sleep(0.5)
            status = self.read(self.primary, name)
        responses["terminal"] = status
        return responses
