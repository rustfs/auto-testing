"""Signed management-port requests for the packaged validation scenarios."""

from http.client import HTTPConnection, HTTPSConnection
import hashlib
import json
import os
import sys
from uuid import uuid4
from urllib.parse import parse_qsl, quote, urlencode, urlsplit

from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials


def origin(value):
    endpoint = urlsplit(value)
    if (endpoint.scheme not in {"http", "https"} or not endpoint.hostname or endpoint.username is not None
            or endpoint.path not in {"", "/"} or endpoint.query or endpoint.fragment):
        raise ValueError("expected an HTTP(S) origin")
    return endpoint


def management_origin(data, port):
    endpoint = origin(data)
    host = endpoint.hostname
    if ":" in host:
        host = f"[{host}]"
    if endpoint.port == port or not 1 <= port <= 65535:
        raise ValueError("management and S3 must have separate listeners")
    return f"{endpoint.scheme}://{host}:{port}"


class RequestError(Exception):
    def __init__(self, code, document):
        self.code = code
        self.document = document
        super().__init__(f"management request returned HTTP {code}")


class Admin:
    def __init__(self, endpoint, key, secret, region="us-east-1", timeout=60, token=None):
        self.endpoint = origin(endpoint)
        self.credentials = Credentials(key, secret, token)
        self.region = region
        self.timeout = timeout

    @classmethod
    def environment(cls):
        return cls(os.environ["RUSTFS_V5_ENDPOINT"], os.environ["RUSTFS_ACCESS_KEY"],
                   os.environ["RUSTFS_SECRET_KEY"], os.getenv("RUSTFS_REGION") or "us-east-1",
                   int(os.getenv("RUSTFS_V5_TIMEOUT") or "60"), os.getenv("RUSTFS_V5_SESSION_TOKEN") or None)

    def raw(self, method, resource, payload=None, query=""):
        status, data = self._request(method, resource, payload, query)
        return status, json.loads(data) if data else {}

    def json_artifact(self, artifact):
        size = int(artifact["sizeBytes"])
        if not 0 < size <= 64 * 1024 * 1024 or artifact["mediaType"] != "application/json":
            raise AssertionError("invalid JSON artifact metadata")
        status, data = self._request("GET", artifact["name"], None, "", media_size=size)
        if status != 200 or len(data) != size or hashlib.sha256(data).hexdigest() != artifact["sha256"]:
            raise AssertionError(f"artifact download could not be verified (HTTP {status})")
        return json.loads(data)

    def _request(self, method, resource, payload, query, *, media_size=None):
        if (not resource or resource.startswith("/") or any(c in resource for c in "?#\\")
                or any(segment in {"", ".", ".."} for segment in resource.split("/"))):
            raise ValueError("invalid management resource")
        prefix = "/rustfs/admin/media/v5/" if media_size is not None else "/rustfs/admin/v5/"
        path = prefix + quote(resource, safe="/-._~:")
        if query:
            if not isinstance(query, str):
                query = urlencode(query, doseq=True, quote_via=quote)
            path += "?" + query
        body = json.dumps(payload, separators=(",", ":")).encode() if payload is not None else b""
        headers = {"x-amz-content-sha256": hashlib.sha256(body).hexdigest()}
        if payload is not None:
            headers["Content-Type"] = "application/json"
        url = f"{self.endpoint.scheme}://{self.endpoint.netloc}{path}"
        req = AWSRequest(method=method, url=url, data=body, headers=headers)
        SigV4Auth(self.credentials, "s3", self.region).add_auth(req)
        transport = HTTPSConnection if self.endpoint.scheme == "https" else HTTPConnection
        conn = transport(self.endpoint.hostname, self.endpoint.port, timeout=self.timeout)
        try:
            conn.request(method, path, body=body or None, headers=dict(req.headers.items()))
            response = conn.getresponse()
            data = response.read(media_size + 1) if media_size is not None else response.read()
            return response.status, data
        finally:
            conn.close()

    def call(self, method, resource, payload=None, query="", expected=(200,)):
        code, doc = self.raw(method, resource, payload, query)
        if code not in expected:
            raise RequestError(code, doc)
        return doc

    def pages(self, resource, field, **params):
        seen = set()
        while True:
            doc = self.call("GET", resource, query=params)
            if not isinstance(doc.get(field), list):
                raise AssertionError(f"missing collection {field}")
            yield from doc[field]
            token = doc.get("nextPageToken")
            if not token:
                return
            if token in seen:
                raise AssertionError("repeated management page")
            seen.add(token)
            params["pageToken"] = token



def issue_identity(admin, method, resource, data, query):
    """Operate on named test fixtures with fresh V5 revisions."""
    if method == "POST" and resource == "policies":
        return admin.raw(method, resource, {"document": data}, dict(query, requestId=str(uuid4())))
    if method == "POST" and resource in ("policyBindings:attach", "policyBindings:detach"):
        principal = "users/" + data["user"]
        names = ["policies/" + name for name in data["policies"]]
        page = admin.call("POST", "policyBindings:search", {"principals": [principal]})
        binding, = page["policyBindings"]
        if binding["principal"] != principal or page.get("nextPageToken"):
            raise AssertionError("unexpected policy binding")
        code, doc = admin.raw(method, resource, {"principal": principal, "policies": names, "etag": binding["etag"]})
        if code == 200 and (doc["principal"] != principal or any(
                (name in doc["policies"]) != resource.endswith(":attach") for name in names)):
            raise AssertionError("unexpected policy change")
        return code, doc
    if method == "DELETE" and resource.startswith(("users/", "policies/", "accessKeys/", "serviceAccounts/")):
        current = admin.call("GET", resource)
        if current["name"] != resource:
            raise AssertionError("management resource changed")
        return admin.raw(method, resource, query={"etag": current["etag"]})
    return admin.raw(method, resource, data, query)


def run_driver(apply):
    method, target, raw_query, code_file = sys.argv[1:]
    resource, _, embedded_query = target.partition("?")
    query = dict(parse_qsl("&".join(filter(None, (embedded_query, raw_query))), strict_parsing=True))
    text = sys.stdin.read()
    try:
        code, doc = apply(Admin.environment(), method, resource, json.loads(text) if text else None, query)
    except RequestError as exc:
        code, doc = exc.code, exc.document
    with open(code_file, "w", encoding="ascii") as stream:
        stream.write(str(code))
    print(json.dumps(doc, separators=(",", ":")))


if __name__ == "__main__":
    run_driver(issue_identity)
