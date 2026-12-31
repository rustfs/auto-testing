#!/usr/bin/env python3
"""Bounded S3/Admin evidence collector for operator-assisted Heal fleet runs.

This is an operation tool, not an 84-case PASS generator. Run on the jump-host
runner, using a reviewed, expiring lab binding and credentials from environment.
"""

from __future__ import annotations

import argparse
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
import hashlib
import json
import os
from pathlib import Path
import re
import time
import uuid
from urllib import request
from urllib.error import HTTPError
from urllib.parse import quote, unquote, urlencode, urlsplit


MAX_BODY = 64 * 1024**2
# The reviewed candidate's channel::encode_heal_task_status_payload allows
# 8 MiB (channel.rs SHA-256 7f669ca43b9559db9b97fba6b419a6c76a94d76acd8526db132d74b7c534d6b0).
# Retained H2 diagnostics can exceed 2 MiB without exceeding that wire contract.
ADMIN_RESPONSE_LIMIT = 8 * 1024**2
# Only compare monotonic observations from this collector process. Other
# processes/hosts have a different domain even if wall clocks look aligned.
CLOCK_DOMAIN = str(uuid.uuid4())


@contextmanager
def observation_phase(observation, name):
    """Measure an optional collector phase without adding evidence writes."""
    if observation is None:
        yield
        return
    phase = {'startedMonotonicNs': time.monotonic_ns(), 'completed': False}
    observation['phases'][name] = phase
    try:
        yield
        phase['completed'] = True
    finally:
        phase['finishedMonotonicNs'] = time.monotonic_ns()


S3_OPERATIONS = frozenset("""
create_bucket head_bucket delete_bucket put_object get_object head_object delete_object
delete_objects list_objects_v2 list_object_versions copy_object
put_bucket_versioning get_bucket_versioning put_bucket_tagging get_bucket_tagging
put_bucket_policy get_bucket_policy delete_bucket_policy
put_object_tagging get_object_tagging delete_object_tagging
create_multipart_upload upload_part list_parts complete_multipart_upload
abort_multipart_upload list_multipart_uploads
put_bucket_encryption get_bucket_encryption delete_bucket_encryption
put_object_retention get_object_retention put_object_legal_hold get_object_legal_hold
put_object_lock_configuration get_object_lock_configuration
put_bucket_lifecycle_configuration get_bucket_lifecycle_configuration
delete_bucket_lifecycle put_bucket_replication get_bucket_replication
delete_bucket_replication restore_object get_bucket_location
""".split())
SECRET_FIELDS = {"authorization", "ssecustomerkey", "ssecustomerkeymd5",
                 "copysourcessecustomerkey", "copysourcessecustomerkeymd5",
                 "aws_access_key_id", "aws_secret_access_key", "aws_session_token"}


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def canonical(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)


def redact(value):
    if isinstance(value, dict):
        return {key: "[REDACTED]" if key.lower() in SECRET_FIELDS else redact(item)
                for key, item in value.items()}
    if isinstance(value, list):
        return [redact(item) for item in value]
    if isinstance(value, str):
        for name in ("HEAL_ACCESS_KEY", "HEAL_SECRET_KEY", "HEAL_SESSION_TOKEN", "HEAL_SSE_C_KEY", "HEAL_SSE_C_WRONG_KEY"):
            secret = os.environ.get(name)
            if secret:
                value = value.replace(secret, "[REDACTED]")
    return value


def save(path: Path, value: dict) -> None:
    # Never overwrite earlier observations, including failed operations.
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8") as output:
        output.write(json.dumps(redact(value), ensure_ascii=False, indent=2, default=str) + "\n")
        output.flush()
        os.fsync(output.fileno())
    directory = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def validate_binding(binding: dict, now: datetime | None = None) -> None:
    require(binding.get("schemaVersion") == 1, "unsupported lab binding")
    require(bool(re.fullmatch(r"(?:gh|manual)-[a-z0-9-]{5,60}", binding.get("runId", ""))),
            "invalid run ID")
    require(binding.get("jumpHostOnly") is True and binding.get("exclusiveHealService") is True,
            "an exclusive Heal service and jump-host route must be assigned")
    require(binding.get("assignmentRequired", False) is False, "example/unassigned lab cannot run")
    expiry = datetime.fromisoformat(binding["leaseExpiresAt"].replace("Z", "+00:00"))
    require(expiry.tzinfo is not None and expiry > (now or datetime.now(UTC)), "fleet lease expired")
    require(bool(re.fullmatch(r"rv-heal-[a-z0-9-]{6,35}", binding.get("bucketPrefix", ""))),
            "dedicated bucket prefix required")
    endpoints = binding.get("endpoints", {})
    require(bool(endpoints) and binding.get("defaultEndpoint") in endpoints, "missing endpoint binding")
    for name, endpoint in endpoints.items():
        require(bool(re.fullmatch(r"[a-zA-Z0-9_-]+", name)), "invalid endpoint name")
        parsed = urlsplit(endpoint)
        require(parsed.scheme in {"http", "https"} and parsed.hostname is not None
                and parsed.username is None and parsed.password is None and not parsed.query
                and not parsed.fragment and parsed.path in {"", "/"}, "invalid endpoint URL")
        require(parsed.port is not None and 1024 <= parsed.port <= 65535,
                "an explicitly allocated test port is required")
    for name in ("candidateCommit", "harnessCommit"):
        require(bool(re.fullmatch(r"[0-9a-f]{40}", binding.get(name, ""))), f"missing pinned {name}")
    for name in ("candidatePackageSha256", "candidateBinarySha256", "rcBinarySha256"):
        require(bool(re.fullmatch(r"[0-9a-f]{64}", binding.get(name, ""))), f"missing pinned {name}")
    require(type(binding.get("maxInventoryObjects")) is int
            and binding["maxInventoryObjects"] in range(1, 10001), "invalid inventory object budget")
    require(type(binding.get("maxInventoryBytes")) is int
            and 1 <= binding["maxInventoryBytes"] <= 64 * 1024**3, "invalid inventory byte budget")


def bucket_allowed(binding: dict, bucket: str) -> None:
    prefix = binding["bucketPrefix"]
    require(isinstance(bucket, str) and len(bucket) <= 63
            and (bucket == prefix or bucket.startswith(prefix + "-"))
            and bool(re.fullmatch(r"[a-z0-9][a-z0-9.-]+[a-z0-9]", bucket)), "bucket is outside this run")


def automatic_read(probe, token, bucket, key):
    return probe.admin(f"/rustfs/admin/v5/healJobs/{token}",
                       [("view", "AUTOMATIC"), ("bucket", bucket), ("object", key)], b"", method="GET")


def automatic_status(document, token, bucket, key):
    require(document.get("name") == f"healJobs/{token}"
            and document.get("taskIdDigest") == hashlib.sha256(token.encode()).hexdigest()
            and document.get("bucket") == bucket and document.get("prefix") == key,
            "automatic status does not match the exact admitted task and target")
    progress = document.get("progress")
    require(isinstance(progress, dict), "automatic status omitted progress")
    if progress.get("state") == "RUNNING":
        return {"summary": "running"}
    receipt = document.get("versionReceipt")
    require(progress.get("state") == "SUCCEEDED" and progress.get("executionComplete") is True
            and progress.get("coverageComplete") is True and isinstance(receipt, dict)
            and receipt.get("disposition") in {"REPAIRED", "METADATA_HEALTHY", "VERIFIED_HEALTHY", "AUTHORITATIVELY_ABSENT"}
            and "versionId" in receipt and isinstance(receipt.get("counters"), dict),
            "automatic status lacks an exact complete version receipt")
    # V5 only emits a receipt for one untruncated result. Pass its actual
    # identity and counters to the same version and physical repair oracle.
    identity = {name: receipt.get(name) for name in ("kind", "versionId", "bucketIncarnationId", "poolIndex", "setIndex")}
    identity.update(bucket=bucket, object=key)
    return {"summary": "finished", "truncated": False, "outcome": {
        "execution": {"state": "completed"}, "coverage": "complete", "objectsTruncated": False,
        "objects": [{"identity": identity, "disposition": {"state": receipt["disposition"].lower()}}],
        "counters": receipt["counters"]}}


def validate_s3_request(binding: dict, operation: str, params: dict, *, allow_governance_bypass: bool = False) -> None:
    require(operation in S3_OPERATIONS, "S3 operation is not allowlisted")
    bucket_allowed(binding, params.get("Bucket", ""))
    source = params.get("CopySource")
    if source is not None:
        require(isinstance(source, dict), "CopySource must use the structured SDK form")
        bucket_allowed(binding, source.get("Bucket", ""))
    if operation == "delete_objects":
        items = params.get("Delete", {}).get("Objects", [])
        require(0 < len(items) <= 1000 and all(isinstance(item.get("Key"), str) for item in items),
                "invalid bounded batch deletion")
    if params.get("BypassGovernanceRetention"):
        require(allow_governance_bypass is True and params["BypassGovernanceRetention"] is True
                and operation == "delete_object" and isinstance(params.get("Key"), str) and params["Key"]
                and isinstance(params.get("VersionId"), str) and params["VersionId"] not in {"", "null"},
                "retention bypass requires an explicit owned-version DELETE proof or finalizer")
    require("Body" not in params, "use --size/--seed or --body-file; do not put payloads in JSON")


def payload(seed: str, size: int) -> bytes:
    require(type(size) is int and 0 <= size <= MAX_BODY, "payload exceeds 64 MiB budget")
    return hashlib.shake_256(seed.encode()).digest(size)


class NoRedirect(request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise ValueError("Admin redirects are prohibited")


class HealJobId(str):
    """Keep the admission revision with the handle until the owner can clean up."""

    def __new__(cls, job_id, etag, digest):
        value = super().__new__(cls, job_id)
        value.etag, value.digest = etag, digest
        return value

    def __getnewargs__(self):
        return str(self), self.etag, self.digest


class JournalTask(str):
    """The on-disk task identity is independent of the public job resource."""

    def __new__(cls, task, job):
        require(isinstance(job, HealJobId) and str(uuid.UUID(task)) == task and uuid.UUID(task).int
                and hashlib.sha256(task.encode()).hexdigest() == job.digest,
                "wrong admitted task for the journal")
        value = super().__new__(cls, task)
        value.job = job
        return value

    def __getnewargs__(self):
        return str(self), self.job


def admitted_journal_task(fleet, admission, *, scoped=False):
    """Match the admitted digest to a run-owned service event or durable record."""
    handle = admission["response"].get("jobId")
    require(isinstance(handle, HealJobId) and (bool(handle.bucket) if scoped else not handle.bucket and not handle.prefix),
            "wrong V5 journal admission scope")
    deadline = time.monotonic() + 10
    while True:
        for node in fleet.nodes:
            log = fleet.remote(node, "logs")["journal"]
            for task in re.findall(r"\b[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}\b", log):
                if hashlib.sha256(task.encode()).hexdigest() == handle.digest:
                    return JournalTask(task, handle)
        # A busy service can rotate the admission event before a restart check.
        for node in fleet.nodes:
            owner = fleet.remote(node, "task-records", taskIdDigest=handle.digest)
            require(owner.get("readOnly") is True, "unexpected task lookup response")
            if owner["taskId"] is not None:
                return JournalTask(owner["taskId"], handle)
        require(time.monotonic() < deadline, "admitted task digest did not match a run-owned journal event")
        time.sleep(.1)


def journal_status(fleet, task, value):
    """Compare the signed task aggregate with the separately captured physical report."""
    if not isinstance(task, JournalTask) or value.get("summary") == "running":
        return value
    evidence = fleet.record("root-terminal-witness", {
        node: fleet.remote(node, "task-records", taskId=str(task)) for node in fleet.nodes
    })
    reports = [row["value"] for sample in evidence.values() for row in sample["records"]
               if row["kind"] == "report" and row["present"]]
    require(len(reports) == 1 and reports[0].get("schema") == 1 and reports[0]["terminal"]["task_id"] == task,
            "missing or ambiguous original terminal witness")
    report = reports[0]
    outcome, observed = report["outcome"], value["outcome"]
    require(value.get("taskIdDigest") == task.job.digest
            and all(canonical(outcome[key]) == canonical(observed[key]) for key in ("execution", "coverage", "counters")),
            "signed aggregate differs from the original physical report")
    if task.job.bucket:
        rows = [{"identity": item["identity"], "disposition": item["disposition"]} for item in outcome["objects"]]
        require(observed["objects"] == rows and observed["objectsTruncated"] == outcome["objectsTruncated"]
                and all(row["identity"]["bucket"] == task.job.bucket
                        and row["identity"]["object"].startswith(task.job.prefix) for row in rows),
                "scoped task differs from the original physical report")
    else:
        require(observed["objects"] == []
                and observed.get("objectsTruncated") is (outcome["objectsTruncated"] or bool(outcome["objects"])),
                "root task exposed object identities or lost truncation")
    # The signed control response omits diagnostic text. Use the independent
    # disk report for the original failure assertions only after comparing it.
    merged = {**value, "outcome": outcome, "outcomeSource": "original-physical-report"}
    status = report["terminal"]["status"]
    if isinstance(status, dict) and "Failed" in status:
        merged["detail"] = status["Failed"]["error"]
    return merged


def management_origin(probe):
    parsed = urlsplit(probe.endpoint)
    port = probe.binding.get("managementPorts", {}).get(probe.endpoint_name, 9001 if parsed.port == 9000 else None)
    require(type(port) is int and 1024 <= port <= 65535 and port != parsed.port,
            "a distinct management port must be bound to this test node")
    return parsed._replace(netloc=parsed.netloc.rsplit(":", 1)[0] + f":{port}").geturl()


def heal_job_request(binding, target, query, body, *, allow_merge=False):
    from uuid import uuid4

    require("?" not in target and "#" not in target and len(body) <= 2 * 1024**2, "invalid Heal target or body")
    bucket, _, prefix = unquote(target.removeprefix("heal/")).partition("/")
    if bucket:
        bucket_allowed(binding, bucket)
    else:
        require(target == "heal/", "invalid root target")
    require(len(prefix.encode()) <= 1024 and "\x00" not in prefix
            and not any(s in {".", ".."} for s in prefix.split("/")), "invalid Heal prefix")
    collection = "/rustfs/admin/v5/healJobs"
    invalid = query[0][1] if len(query) == 1 and query[0][0] == "invalidCase" else None
    if invalid is not None:
        # Build the six frozen invalid admissions in the V5 grammar. Never
        # accept a caller-supplied destination or unbounded raw request.
        require(invalid in {"duplicate-query", "invalid-bool", "invalid-scan", "conflicting-flags",
                            "invalid-selector", "partial-root-selector", "oversize-body"}, "unknown invalid fixture")
        fields, admission = heal_job_request(binding, target, [], body)
        method, resource, params, encoded = fields
        data = json.loads(encoded)
        if invalid == "duplicate-query":
            params.append(("requestId", str(uuid4())))
        elif invalid == "invalid-bool":
            data["forceStart"] = "not-a-bool"
        elif invalid == "invalid-scan":
            data["options"]["scanMode"] = 99
        elif invalid == "conflicting-flags":
            data["forceStart"] = data["requireNew"] = True
        elif invalid == "invalid-selector":
            data["options"]["pool"] = -1
        elif invalid == "partial-root-selector":
            data["options"].pop("set", None)
            data["options"]["pool"] = 0
        payload = json.dumps(data).encode()
        if invalid == "oversize-body":
            payload = payload.ljust(16 * 1024 + 1)
        return (method, resource, params, payload), admission
    force = query == [("forceStart", "true")]
    if not query or force:
        options = json.loads(body) if body else {}
        require(isinstance(options, dict), "expected Heal options")
        # Older fleet fixtures represented an unselected scope as a pair of
        # nulls. Leave partial selectors intact for server validation.
        if "pool" in options and "set" in options and options["pool"] is None and options["set"] is None:
            del options["pool"], options["set"]
        require(type(allow_merge) is bool and (not allow_merge or (bucket and not force)),
                "only scoped, non-forced scans may merge")
        data = {"requireNew": not (allow_merge or force), "options": options}
        if force:
            data["forceStart"] = True
        if bucket:
            data["bucket"] = bucket
        if prefix:
            data["prefix"] = prefix
        return ("POST", collection, [("requestId", str(uuid4()))], json.dumps(data).encode()), (bucket, prefix, None)
    require(not body and query[0][0] == "jobId" and isinstance(query[0][1], HealJobId), "missing V5 admission")
    handle = query[0][1]
    require(re.fullmatch(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", handle), "invalid job ID")
    require(handle.bucket == bucket and handle.prefix == prefix, "Heal selector differs from admission")
    resource = f"{collection}/{handle}"
    if len(query) == 1:
        return ("GET", resource, [("view", "EXECUTION")], b""), (bucket, prefix, handle)
    if len(query) == 2 and query[1][0] == "afterSequence":
        sequence(query[1][1])
        return ("GET", resource, [("view", "EXECUTION"), query[1]], b""), (bucket, prefix, handle)
    require(query[1:] == [("cancel", "true")], "unsupported Heal job control")
    data = {"etag": handle.etag, "requestId": str(uuid4())}
    return ("POST", resource + ":cancel", [], json.dumps(data).encode()), (bucket, prefix, handle)


def require_invalid_job(observed, *, oversize=False):
    code, status, reason = ((413, "RESOURCE_EXHAUSTED", "PAYLOAD_TOO_LARGE") if oversize
                            else (400, "INVALID_ARGUMENT", "INVALID_REQUEST"))
    body = observed.get("response")
    require(observed.get("httpStatus") == code and not observed.get("transportError")
            and isinstance(body, dict) and not set(body).intersection({"jobId", "name", "taskIdDigest", "progress"})
            and isinstance(body.get("error"), dict), "invalid Heal request was not rejected")
    error = body["error"]
    details = error.get("details")
    require(error.get("status") == status and error.get("code") == code
            and isinstance(details, list) and len(details) == 1 and details[0].get("reason") == reason
            and details[0].get("domain") == "admin.rustfs.com", "unexpected Heal refusal")


def sequence(value):
    require(isinstance(value, str) and re.fullmatch(r"0|[1-9][0-9]{0,19}", value)
            and int(value) < 2**64, "invalid unsigned V5 counter")
    return int(value)


def result_window(raw, handle, after):
    window = raw.get("resultWindow")
    require(isinstance(window, dict) and type(window.get("truncated")) is bool, "missing V5 result window")
    fields = {"minSeq", "nextSeq", "truncated", "items" if handle.bucket else "returnedCount"}
    require(set(window) == fields and isinstance(window.get("items", []), list), "wrong V5 window scope")
    low, high = sequence(window["minSeq"]), sequence(window["nextSeq"])
    count = len(window["items"]) if handle.bucket else window["returnedCount"]
    available = max(0, high - max(low, after + 1))
    require((low == high == 0 or 1 <= low <= high) and type(count) is int and 0 <= count <= min(1024, available)
            and (window["truncated"] or (after + 1 >= low and count == available)),
            "inconsistent V5 sequence bounds or missing truncation")
    rows = []
    for item in window.get("items", []):
        require(isinstance(item, dict) and item.get("bucket") == handle.bucket, "wrong result bucket")
        if set(item) == {"bucket"}:
            rows.append(item)
            continue
        require(set(item) == {"bucket", "object", "versionId", "objectSize"}
                and isinstance(item["object"], str) and item["object"] and item["object"].startswith(handle.prefix)
                and isinstance(item["versionId"], str), "wrong V5 result target")
        rows.append({**item, "objectSize": sequence(item["objectSize"])})
    return {"minSeq": low, "nextSeq": high, "items": rows, "returnedCount": count, "truncated": window["truncated"]}


def heal_job_response(evidence, expected):
    from uuid import UUID

    if evidence["httpStatus"] != 200:
        return evidence
    raw = evidence["response"]
    require(isinstance(raw, dict), "missing Heal receipt")
    if evidence["path"].endswith(":cancel"):
        require(raw.get("accepted") is True and raw.get("state") == "CANCELLED", "unconfirmed Heal cancellation")
        return evidence
    bucket, prefix, handle = expected
    name = raw["name"]
    identifier = UUID(name.removeprefix("healJobs/"))
    require(identifier.int and name == f"healJobs/{identifier}"
            and raw.get("bucket", "") == bucket and raw.get("prefix", "") == prefix
            and re.fullmatch(r'"[0-9a-f]{64}"', raw["etag"])
            and re.fullmatch(r"[0-9a-f]{64}", raw["taskIdDigest"]), "Heal job identity mismatch")
    evidence["wireResponse"] = raw
    if handle is None:
        handle = HealJobId(str(identifier), raw["etag"], raw["taskIdDigest"])
        handle.bucket, handle.prefix = bucket, prefix
        evidence["response"] = {**raw, "jobId": handle}
        return evidence
    require(str(identifier) == handle and raw["etag"] == handle.etag and raw["taskIdDigest"] == handle.digest,
            "Heal revision or task changed")
    progress = raw["progress"]
    state = progress["state"]
    summary = {"RUNNING": "running", "SUCCEEDED": "finished", "CANCELLED": "stopped",
               "PARTIAL": "stopped", "FAILED": "stopped"}[state]
    require(isinstance(raw.get("resultsTruncated"), bool), "missing result completeness")
    if state == "SUCCEEDED":
        require(progress.get("executionComplete") is True and progress.get("coverageComplete") is True
                and raw["outcome"]["execution"]["state"] == "completed" and raw["outcome"]["coverage"] == "complete",
                "incomplete Heal traversal")
    evidence["response"] = {**raw, "summary": summary, "truncated": raw["resultsTruncated"]}
    query = dict(evidence.get("query", ()))
    if "afterSequence" in query:
        evidence["response"].update(result_window(raw, handle, sequence(query["afterSequence"])))
    return evidence


def saved_admission(probe, target, current, saved):
    """Restore only a successful, independently admitted job from this binding."""
    require(target.startswith("heal/") and isinstance(saved, dict)
            and saved.get("command") == "admin" and saved.get("operationCheck") == "PASS"
            and all(saved.get(k) == current[k] for k in ("schemaVersion", "runId", "bindingSha256")),
            "admission belongs to another run or binding")
    record = saved.get("observation")
    require(isinstance(record, dict) and record.get("auth") == "signed" and record.get("method") == "POST"
            and record.get("endpoint") == probe.endpoint_name and record.get("httpStatus") == 200
            and record.get("path") == "/rustfs/admin/v5/healJobs", "expected a signed V5 job admission")
    _, expected = heal_job_request(probe.binding, target, [], b"")
    bucket, prefix, _ = expected
    request_body = json.loads(record["requestBody"])
    require(isinstance(request_body, dict) and request_body.get("requireNew") is True
            and (request_body.get("bucket", ""), request_body.get("prefix", "")) == (bucket, prefix),
            "expected a new job for the same target")
    result = heal_job_response({**record, "response": record["wireResponse"]}, expected)["response"]
    require(record.get("response") == result and result.get("progress", {}).get("state") == "ACCEPTED",
            "saved Heal admission does not match its receipt")
    return result["jobId"]


class Probe:
    def __init__(self, binding: dict, endpoint: str | None = None, *, credential_pair=None):
        validate_binding(binding)
        self.binding = binding
        self.endpoint_name = endpoint or binding["defaultEndpoint"]
        require(self.endpoint_name in binding["endpoints"], "endpoint is not bound")
        self.endpoint = binding["endpoints"][self.endpoint_name].rstrip("/")
        require(credential_pair is None or isinstance(credential_pair, tuple) and len(credential_pair) == 2
                and all(isinstance(value, str) and value for value in credential_pair), "invalid in-memory principal credentials")
        self.credential_pair = credential_pair

    def credentials(self):
        return self.credential_pair or (os.environ["HEAL_ACCESS_KEY"], os.environ["HEAL_SECRET_KEY"])

    def s3_client(self):
        import boto3
        from botocore.config import Config
        access, secret = self.credentials()
        return boto3.client("s3", endpoint_url=self.endpoint,
                            aws_access_key_id=access, aws_secret_access_key=secret,
                            aws_session_token=None if self.credential_pair else os.environ.get("HEAL_SESSION_TOKEN"),
                            region_name="us-east-1",
                            config=Config(signature_version="s3v4", s3={"addressing_style": "path"},
                                          retries={"max_attempts": 0}, connect_timeout=5,
                                          read_timeout=30, proxies={}))

    def s3(self, operation: str, params: dict, body: bytes | None = None, *, allow_governance_bypass: bool = False) -> dict:
        validate_binding(self.binding)  # Recheck expiry before every mutation.
        validate_s3_request(self.binding, operation, params, allow_governance_bypass=allow_governance_bypass)
        outgoing = dict(params)
        for key in ("SSECustomerKey", "CopySourceSSECustomerKey"):
            if outgoing.get(key) in {"$HEAL_SSE_C_KEY", "$HEAL_SSE_C_WRONG_KEY"}:
                outgoing[key] = os.environ[outgoing[key][1:]]
        if body is not None:
            require(operation in {"put_object", "upload_part"}, "body not allowed for this operation")
            outgoing["Body"] = body
        started = time.monotonic()
        evidence = {"operation": operation, "params": redact(params), "endpoint": self.endpoint_name,
                    "startedAt": datetime.now(UTC).isoformat(), "clockDomain": CLOCK_DOMAIN,
                    "callStartedMonotonicNs": time.monotonic_ns(),
                    "clientCallInvoked": False,
                    "timingScope": "client-call; not a server commit/lock witness"}
        if body is not None:
            evidence["payload"] = {"size": len(body), "sha256": hashlib.sha256(body).hexdigest()}
        client = None
        try:
            client = self.s3_client()
            evidence['callStartedMonotonicNs'] = time.monotonic_ns()
            evidence['clientCallInvoked'] = True
            response = getattr(client, operation)(**outgoing)
            stream = response.pop("Body", None)
            if stream is not None:
                digest, count = hashlib.sha256(), 0
                try:
                    while chunk := stream.read(1024**2):
                        count += len(chunk)
                        require(count <= MAX_BODY, "GET exceeds per-object evidence budget")
                        digest.update(chunk)
                finally:
                    stream.close()
                evidence["payload"] = {"size": count, "sha256": digest.hexdigest()}
                require(response.get("ContentLength") == count, "GET length differs from response ContentLength")
            evidence.update(response=response, acknowledged=True, resultUnknown=False)
        except Exception as exc:
            response = getattr(exc, "response", None)
            evidence.update(response=response, acknowledged=False,
                            resultUnknown=response is None,
                            error={"type": type(exc).__name__, "message": str(exc)})
        finally:
            evidence["callFinishedMonotonicNs"] = time.monotonic_ns()
            if client is not None:
                try:client.close()
                except Exception as exc:
                    evidence['clientCleanupError']={'type':type(exc).__name__,'message':str(exc)}
        evidence["elapsedSeconds"] = time.monotonic() - started
        evidence["finishedAt"] = datetime.now(UTC).isoformat()
        return evidence

    def admin(self, path: str, query: list[tuple[str, str]], body: bytes,
              method: str = "POST", auth: str = "signed", *, observation=None, allow_merge=False) -> dict:
        from botocore.awsrequest import AWSRequest
        try:
            from .heal_signing import sign_admin_request
        except ImportError:
            from heal_signing import sign_admin_request
        with observation_phase(observation, 'requestPreparation'):
            validate_binding(self.binding)
            job = None
            if path.startswith("heal/"):
                require(method == "POST" and (auth == "signed" or not allow_merge), "merge requires signed admission")
                request_fields, job = heal_job_request(self.binding, path, query, body, allow_merge=allow_merge)
                method, path, query, body = request_fields
            reading = path in {"/rustfs/admin/v5/healSummary", "/rustfs/admin/v5/backgroundHeal", "/rustfs/admin/v5/cluster", "/rustfs/admin/v5/replacementRecovery"}
            reading = reading or path == "/rustfs/admin/v5/pools"
            pool = re.fullmatch(r"/rustfs/admin/v5/pools/[a-f0-9]{64}", path)
            v5_quota = re.fullmatch(r"/rustfs/admin/v5/buckets/([^/]+)/quota", path)
            if pool:
                require(method == "GET" and not query and not body and auth == "signed", "expected a signed pool read")
            if v5_quota:
                bucket_allowed(self.binding, v5_quota[1])
                require(auth == "signed", "quota must be signed")
                if method == "PATCH":
                    require(len(query) == 2 and query[0] == ("updateMask", "limitBytes")
                            and query[1][0] == "requestId"
                            and re.fullmatch(r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}", query[1][1])
                            and len(body) <= 1024, "expected an exact quota update")
                    change = json.loads(body)
                    require(isinstance(change, dict) and set(change) == {"name", "etag", "limitBytes"}
                            and change["name"] == f"buckets/{v5_quota[1]}/quota"
                            and isinstance(change["etag"], str) and re.fullmatch(r'"[a-f0-9]{64}"', change["etag"])
                            and change["limitBytes"] in {str(1024**2), str(256 * 1024**2)}, "invalid hard quota")
                else:
                    require(method == "GET" and not query and not body, "expected an exact quota read")
            if reading:
                expected_query = [] if path.endswith("backgroundHeal") else [("view", "DETAIL")]
                require(method == "GET" and auth == "signed" and not body and query == expected_query,
                        "expected an exact signed management read")
            replacement = path == "/rustfs/admin/v5/replacementRecovery"
            automatic = not job and path.startswith("/rustfs/admin/v5/healJobs/")
            if automatic:
                require(re.fullmatch(r"/rustfs/admin/v5/healJobs/[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}", path)
                        and method == "GET" and not body and auth == "signed"
                        and len(query) == 3 and all(len(pair) == 2 for pair in query)
                        and query[0] == ("view", "AUTOMATIC") and query[1][0] == "bucket" and query[2][0] == "object"
                        and isinstance(query[2][1], str) and 0 < len(query[2][1].encode()) <= 1024 and "\x00" not in query[2][1],
                        "automatic worker evidence requires an exact signed object status read")
                bucket_allowed(self.binding, query[1][1])
            if replacement:
                require(method == "GET" and query == [("view", "DETAIL")] and not body and auth == "signed",
                        "replacement evidence requires a signed DETAIL read")
            quota_path = path.startswith("/rustfs/admin/v3/quota/")
            quota_config_path = path == "/rustfs/admin/v3/get-bucket-quota"
            pool_path = path in {"/rustfs/admin/v3/pools/list", "/rustfs/admin/v3/pools/status"}
            require(job or reading or pool or v5_quota or path.startswith("/rustfs/admin/v3/heal/") or quota_path or quota_config_path or pool_path or replacement or automatic or path in {
                "/rustfs/admin/v3/background-heal/status", "/rustfs/admin/v4/heal/replacement-recovery",
                "/rustfs/admin/v3/info"}, "only bounded Heal evidence routes are allowed")
            if path == "/rustfs/admin/v3/info":
                require(method == "GET" and not query and body == b"" and auth == "signed",
                        "server-info evidence requires an exact signed read-only GET")
            if pool_path:
                require(self.binding['runId'].endswith('-h5') and len(self.binding['endpoints']) == 4
                        and method == 'GET' and body == b'' and auth == 'signed',
                        'pool observations require the dedicated four-node H5 read-only binding')
                allowed_query = query == [] if path.endswith('/list') else query in (
                    [('pool', '0'), ('by-id', 'true')], [('pool', '1'), ('by-id', 'true')])
                require(allowed_query, 'pool observation selector escaped the two exact registered H5 pools')
            if quota_path:
                bucket = path.removeprefix("/rustfs/admin/v3/quota/")
                bucket_allowed(self.binding, bucket)
                require(method in {"GET", "PUT"} and not query and auth == "signed",
                        "owned quota evidence requires an exact signed GET/PUT")
                if method == "GET":
                    require(body == b"", "quota GET cannot carry a mutation body")
                else:
                    quota = json.loads(body)
                    require(isinstance(quota, dict) and set(quota) == {"quota", "quota_type"}
                            and quota["quota_type"] == "HARD" and type(quota["quota"]) is int
                            and quota["quota"] in {1024**2, 256 * 1024**2},
                            "quota mutation is outside the two registered I02 limits")
            if quota_config_path:
                require(method == "GET" and len(query) == 1 and len(query[0]) == 2
                        and query[0][0] == "bucket" and body == b"" and auth == "signed",
                        "owned quota config requires an exact signed read-only GET")
                bucket_allowed(self.binding, query[0][1])
            require("?" not in path and "#" not in path and len(body) <= 2 * 1024**2,
                    "invalid Admin path or body budget")
            require(not any(part in {".", ".."} for part in unquote(path).split("/")),
                    "Admin route traversal is prohibited")
            # Root traversal is safe only because the binding attests a dedicated
            # service. Bucket paths are still independently bounded to this run.
            suffix = path.removeprefix("/rustfs/admin/v3/heal/")
            if path.startswith("/rustfs/admin/v3/heal/") and suffix:
                bucket_allowed(self.binding, unquote(suffix.split("/", 1)[0]))
            endpoint = management_origin(self) if job or reading or automatic or pool or v5_quota or self.binding.get("managementPorts") else self.endpoint
            encoded = urlencode(query, quote_via=quote) if automatic else urlencode(query)
            url = endpoint + path + ("?" + encoded if query else "")
            headers = {"Content-Type": "application/json", "x-amz-content-sha256": hashlib.sha256(body).hexdigest()}
        with observation_phase(observation, 'signing'):
            require(auth in {"signed", "anonymous", "bad-signature", "expired-signature"}, "unsupported Admin auth mode")
            signing_time = None
            if auth != "anonymous":
                access, secret = self.credentials()
                if auth == "bad-signature":
                    secret = "deliberately-invalid-heal-signature"
                if auth == "expired-signature":
                    signing_time = (datetime.now(UTC) - timedelta(days=1)).strftime("%Y%m%dT%H%M%SZ")
                outgoing = AWSRequest(method=method, url=url, data=body, headers=headers)
                sign_admin_request(outgoing, access, secret,
                                   None if self.credential_pair else os.environ.get("HEAL_SESSION_TOKEN"), timestamp=signing_time)
                headers = dict(outgoing.headers.items())
        started = time.monotonic()
        evidence = {"path": path, "query": query, "requestBody": body.decode(errors="replace"),
                    "method": method, "auth": auth, "endpoint": self.endpoint_name,
                    "startedAt": datetime.now(UTC).isoformat(), "clockDomain": CLOCK_DOMAIN,
                    "callStartedMonotonicNs": time.monotonic_ns(),
                    "timingScope": "client-call; not a server commit/lock witness"}
        if signing_time:
            evidence["isolatedClientSigningTimestamp"] = signing_time
        if observation is not None:
            evidence['statusObservation'] = dict(sessionId=observation['sessionId'], sequence=observation['sequence'])
            observation['callStartedMonotonicNs'] = evidence['callStartedMonotonicNs']
        try:
            response = self._open_admin(request.Request(url, data=body if method != "GET" else None,
                                                       method=method, headers=headers))
        except HTTPError as exc:
            response = exc
        with observation_phase(observation, 'responseBody'):
            with response:
                raw = response.read(ADMIN_RESPONSE_LIMIT + 1)
                require(len(raw) <= ADMIN_RESPONSE_LIMIT, "Admin response exceeds evidence budget")
                length = response.headers.get('Content-Length')
                require(length is None or (isinstance(length, str) and length.isdigit() and int(length) == len(raw)),
                        'Admin response Content-Length differs from complete body')
                evidence["httpStatus"] = response.code
                evidence["responseHeaders"] = dict(response.headers.items())
                evidence["responseBytes"] = len(raw)
                evidence["responseBudgetBytes"] = ADMIN_RESPONSE_LIMIT
        with observation_phase(observation, 'responseParsing'):
            try:
                evidence["response"] = json.loads(raw)
            except (ValueError, UnicodeDecodeError):
                evidence["response"] = raw.decode(errors="replace")
        evidence["elapsedSeconds"] = time.monotonic() - started
        evidence["callFinishedMonotonicNs"] = time.monotonic_ns()
        evidence["finishedAt"] = datetime.now(UTC).isoformat()
        if observation is not None:
            observation.update(callFinishedMonotonicNs=evidence['callFinishedMonotonicNs'], responseObserved=True)
        return heal_job_response(evidence, job) if job else evidence

    def _open_admin(self, outgoing):
        opener = request.build_opener(request.ProxyHandler({}), NoRedirect())
        return opener.open(outgoing, timeout=30)

    def inventory(self, bucket: str, *, unversioned_current_tags: bool = False, page_size: int | None = None,
                  object_read_options: dict | None = None) -> dict:
        """Enumerate every version/marker, then hash complete version-addressed GETs.

        Only call before injection or after attribution/physical proof: a GET can
        itself trigger read repair. Never use this to watch scanner progress.
        """
        bucket_allowed(self.binding, bucket)
        read_options = {} if object_read_options is None else object_read_options
        require(isinstance(read_options, dict) and set(read_options) <= {"SSECustomerAlgorithm", "SSECustomerKey"}
                and (not read_options or read_options == {"SSECustomerAlgorithm": "AES256", "SSECustomerKey": "$HEAL_SSE_C_KEY"}),
                "inventory decryption options must use the reviewed in-memory customer-key reference")
        require(page_size is None or type(page_size) is int and 1 <= page_size <= 1000,
                "invalid explicit inventory page size")
        client, entries, count, byte_count = self.s3_client(), [], 0, 0
        pagination = {"requestedPageSize": page_size, "versionPageSizes": [], "currentPageSizes": []}
        options = {"PaginationConfig": {"PageSize": page_size}} if page_size else {}
        if unversioned_current_tags:
            mode = self.s3("get_bucket_versioning", {"Bucket": bucket})
            require(mode["acknowledged"] and mode["response"].get("Status") is None,
                    "current-tag addressing requires a never-versioned fixture bucket")
        for page in client.get_paginator("list_object_versions").paginate(Bucket=bucket, **options):
            page_count = len(page.get("Versions", [])) + len(page.get("DeleteMarkers", []))
            require(page_size is None or page_count <= page_size, "version LIST exceeded the requested page size")
            pagination["versionPageSizes"].append(page_count)
            require(not unversioned_current_tags or not page.get("DeleteMarkers"),
                    "unversioned fixture unexpectedly has delete markers")
            for marker in page.get("DeleteMarkers", []):
                entries.append({"key": marker["Key"], "versionId": marker["VersionId"],
                                "isLatest": marker["IsLatest"], "deleteMarker": True})
                count += 1
            for version in page.get("Versions", []):
                count += 1
                require(count <= self.binding["maxInventoryObjects"], "inventory object budget exceeded")
                params = {"Bucket": bucket, "Key": version["Key"], "VersionId": version["VersionId"]}
                result = self.s3("get_object", {**params, **read_options})
                require(result["acknowledged"], "version GET failed: " + canonical(result))
                tag_params = dict(params)
                if unversioned_current_tags:
                    require(version["VersionId"] == "null" and version["IsLatest"] is True,
                            "current-tag addressing cannot read historical versions")
                    tag_params.pop("VersionId")
                tags = self.s3("get_object_tagging", tag_params)
                require(tags["acknowledged"], "version tag GET failed: " + canonical(tags))
                response = result["response"]
                byte_count += result["payload"]["size"]
                require(byte_count <= self.binding["maxInventoryBytes"], "inventory byte budget exceeded")
                entries.append({"key": version["Key"], "versionId": version["VersionId"],
                                "isLatest": version["IsLatest"], "deleteMarker": False,
                                "payload": result["payload"],
                                "properties": {key: response[key] for key in (
                                    "ETag", "ContentLength", "ContentType", "ContentEncoding",
                                    "ContentDisposition", "CacheControl", "Metadata", "StorageClass",
                                    "ServerSideEncryption", "SSEKMSKeyId", "SSECustomerAlgorithm", "SSECustomerKeyMD5",
                                    "ObjectLockMode", "ObjectLockRetainUntilDate",
                                    "ObjectLockLegalHoldStatus", "TagCount") if key in response},
                                "tags": sorted(tags["response"].get("TagSet", []), key=lambda item: item["Key"])})
            require(count <= self.binding["maxInventoryObjects"], "inventory object budget exceeded")
        identities = [(entry["key"], entry["versionId"]) for entry in entries]
        require(len(set(identities)) == len(identities), "duplicate version/marker in pagination")
        # Cross-check current LIST against the separately paginated version view.
        current = []
        for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, **options):
            require(page_size is None or len(page.get("Contents", [])) <= page_size,
                    "current LIST exceeded the requested page size")
            pagination["currentPageSizes"].append(len(page.get("Contents", [])))
            current.extend((item["Key"], item["Size"], item["ETag"]) for item in page.get("Contents", []))
            require(len(current) <= self.binding["maxInventoryObjects"], "current LIST exceeds budget")
        expected = [(item["key"], item["payload"]["size"], item["properties"]["ETag"])
                    for item in entries if item["isLatest"] and not item["deleteMarker"]]
        require(sorted(current) == sorted(expected), "current LIST differs from version manifest")
        if unversioned_current_tags:
            mode = self.s3("get_bucket_versioning", {"Bucket": bucket})
            require(mode["acknowledged"] and mode["response"].get("Status") is None,
                    "fixture versioning changed during inventory")
        return {"bucket": bucket, "entries": sorted(entries, key=lambda item: (item["key"], item["versionId"])),
                "objectsAndMarkers": count, "bytesRead": byte_count,
                "tagAddressing": "current-never-versioned-fixture" if unversioned_current_tags else "explicit-version",
                "pagination": pagination}


def validate_inventory_shape(inventory: dict, *, label: str = "inventory") -> dict:
    """Validate the completeness counters and pagination summary of one S3 census."""

    require(isinstance(inventory, dict) and isinstance(inventory.get("entries"), list),
            f"{label} has no complete entry list")
    identities = [(entry.get("key"), entry.get("versionId")) for entry in inventory["entries"]]
    require(all(isinstance(key, str) and isinstance(version, str) for key, version in identities),
            f"{label} contains an invalid object/version identity")
    require(len(identities) == len(set(identities)), f"{label} contains duplicate object/version identities")
    if not any(name in inventory for name in ("objectsAndMarkers", "bytesRead", "pagination")):
        require(bool(identities), f"{label} empty legacy inventory lacks completeness evidence")
        return {"entries": len(identities), "summaryChecked": False}
    count = inventory.get("objectsAndMarkers")
    byte_count = inventory.get("bytesRead")
    pagination = inventory.get("pagination")
    require(type(count) is int and count >= 0 and type(byte_count) is int and byte_count >= 0,
            f"{label} has invalid completeness counters")
    require(count == len(identities), f"{label} object/marker count differs from its entries")
    expected_bytes = 0
    for entry in inventory["entries"]:
        if entry.get("deleteMarker"):
            continue
        payload_info = entry.get("payload")
        require(isinstance(payload_info, dict) and type(payload_info.get("size")) is int
                and payload_info["size"] >= 0,
                f"{label} contains an invalid payload size")
        expected_bytes += payload_info["size"]
    require(byte_count == expected_bytes, f"{label} byte count differs from its payload entries")
    require(isinstance(pagination, dict), f"{label} has no pagination summary")
    version_pages = pagination.get("versionPageSizes")
    current_pages = pagination.get("currentPageSizes")
    require(isinstance(version_pages, list) and isinstance(current_pages, list)
            and all(type(size) is int and size >= 0 for size in version_pages + current_pages),
            f"{label} has invalid pagination sizes")
    require(version_pages and current_pages, f"{label} pagination summary is empty")
    current_entries = sum(
        entry.get("isLatest") is True and not entry.get("deleteMarker")
        for entry in inventory["entries"]
    )
    require(sum(version_pages) == count and sum(current_pages) == current_entries,
            f"{label} pagination summary omits entries")
    return {"entries": count, "bytesRead": byte_count, "summaryChecked": True,
            "versionPages": len(version_pages), "currentPages": len(current_pages)}


def compare_manifest_entries(expected: dict, observed: dict) -> dict:
    """Compare an expected manifest with an observed inventory entry list."""

    require(isinstance(expected, dict) and isinstance(observed, dict)
            and expected.get("bucket") == observed.get("bucket"), "wrong inventory bucket")
    require(isinstance(expected.get("entries"), list)
            and isinstance(observed.get("entries"), list),
            "expected manifest or observed inventory has no entry list")
    require(canonical(expected["entries"]) == canonical(observed["entries"]),
            "S3 versions/content/metadata/tags differ from the expected manifest")
    return {"equal": True, "entries": len(expected["entries"]),
            "proof": "expected-manifest-content-and-public-metadata"}


def compare_inventories(before: dict, after: dict) -> dict:
    require(isinstance(before, dict) and isinstance(after, dict)
            and before.get("bucket") == after.get("bucket"), "wrong inventory bucket")
    before_shape = validate_inventory_shape(before, label="baseline inventory")
    after_shape = validate_inventory_shape(after, label="recovery inventory")
    compare_manifest_entries(before, after)
    if before_shape["summaryChecked"] or after_shape["summaryChecked"]:
        require(before_shape["summaryChecked"] and after_shape["summaryChecked"]
                and before_shape["entries"] == after_shape["entries"]
                and before_shape["bytesRead"] == after_shape["bytesRead"],
                "S3 inventory completeness evidence is missing or changed")
    return {"equal": True, "objectsAndMarkers": len(before["entries"]),
            "proof": "full-version-content-and-public-metadata", "physicalRepairProved": False,
            "availability": {"baseline": before_shape, "recovery": after_shape}}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binding", type=Path, required=True)
    parser.add_argument("--endpoint")
    parser.add_argument("--out", type=Path, required=True)
    subs = parser.add_subparsers(dest="command", required=True)
    admin = subs.add_parser("admin")
    admin.add_argument("--path", required=True)
    admin.add_argument("--method", choices=("POST", "GET"), default="POST")
    admin.add_argument("--query", action="append", default=[])
    admin.add_argument("--body", default="")
    admin.add_argument("--body-file", type=Path)
    admin.add_argument("--admission", type=Path, help="Saved successful V5 start evidence for status or cancellation")
    admin.add_argument("--auth", choices=("signed", "anonymous", "bad-signature", "expired-signature"), default="signed")
    admin.add_argument("--expect-http", type=int, default=200)
    s3 = subs.add_parser("s3")
    s3.add_argument("--operation", choices=sorted(S3_OPERATIONS), required=True)
    s3.add_argument("--params", default="{}")
    s3.add_argument("--params-file", type=Path)
    s3.add_argument("--size", type=int)
    s3.add_argument("--seed", default="heal")
    s3.add_argument("--body-file", type=Path)
    s3.add_argument("--expect-http", type=int, default=200)
    inventory = subs.add_parser("inventory")
    inventory.add_argument("--bucket", required=True)
    compare = subs.add_parser("compare")
    compare.add_argument("--before", type=Path, required=True)
    compare.add_argument("--after", type=Path, required=True)
    subs.add_parser("binding-check")
    args = parser.parse_args()
    require(not args.out.exists(), "output already exists; preserve earlier evidence")
    binding = json.loads(args.binding.read_text())
    evidence = {"schemaVersion": 1, "runId": binding.get("runId"),
                "bindingSha256": hashlib.sha256(args.binding.read_bytes()).hexdigest(),
                "capturedAt": datetime.now(UTC).isoformat(), "command": args.command,
                "casePassClaimed": False}
    exit_code = 0
    try:
        probe = Probe(binding, args.endpoint)
        if args.command == "admin":
            query = []
            for item in args.query:
                require("=" in item, "query must be name=value; repeats are preserved")
                query.append(tuple(item.split("=", 1)))
            body = args.body_file.read_bytes() if args.body_file else args.body.encode()
            if args.admission:
                require(args.auth == "signed" and args.method == "POST" and not body,
                        "saved jobs require signed controls without a request body")
                require(args.admission.stat().st_size <= ADMIN_RESPONSE_LIMIT, "admission file exceeds budget")
                handle = saved_admission(probe, args.path, evidence, json.loads(args.admission.read_bytes()))
                query.insert(0, ("jobId", handle))
            evidence["observation"] = probe.admin(args.path, query, body, args.method, args.auth)
            require(evidence["observation"]["httpStatus"] == args.expect_http, "unexpected Admin HTTP status")
        elif args.command == "s3":
            params = json.loads(args.params_file.read_text() if args.params_file else args.params)
            require(not (args.body_file and args.size is not None), "choose file or generated body")
            if args.body_file:
                require(args.body_file.stat().st_size <= MAX_BODY, "body file exceeds budget")
                body = args.body_file.read_bytes()
            else:
                body = payload(args.seed, args.size) if args.size is not None else None
            result = probe.s3(args.operation, params, body)
            evidence["observation"] = result
            actual = (result.get("response") or {}).get("ResponseMetadata", {}).get("HTTPStatusCode")
            require(actual == args.expect_http, "unexpected S3 HTTP status (unknown writes require ACK reconciliation)")
        elif args.command == "inventory":
            evidence["inventory"] = probe.inventory(args.bucket)
        elif args.command == "compare":
            before, after = (json.loads(path.read_text())["inventory"] for path in (args.before, args.after))
            evidence["comparison"] = compare_inventories(before, after)
        else:
            evidence["bindingCheck"] = {"valid": True, "liveEnvironmentVerified": False}
        evidence["operationCheck"] = "PASS"
    except Exception as exc:
        evidence.update(operationCheck="FAIL", error={"type": type(exc).__name__, "message": str(exc)})
        exit_code = 1
    save(args.out, evidence)
    print(json.dumps({"evidence": str(args.out), "operationCheck": evidence["operationCheck"],
                      "casePassClaimed": False}))
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
