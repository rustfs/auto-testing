"""Exercise first-use management of persisted bucket identities after upgrading."""

from base64 import b64encode
from datetime import datetime, timezone
from urllib.parse import urlencode
from uuid import UUID

from . import expansion_gate as pool
from .upgrade_integrity import VERSIONED, create_fixture_bucket, payload, put


ADMIN_ADMISSION_CASE = "legacy-admin-admission"
INTEGRITY_BUCKET = "upgrade-integrity"
SOURCE_KEY = "source"
MIGRATED_KEY = "migrated"


def seed_integrity_source(s3, ledger, phases, *, node):
    create_fixture_bucket(s3, INTEGRITY_BUCKET, phases, node=node)
    _, expected = put(s3, INTEGRITY_BUCKET, SOURCE_KEY, payload(SOURCE_KEY, 32771))
    ledger.plain[INTEGRITY_BUCKET] = {SOURCE_KEY: expected}


class AdminAdmission:
    def __init__(self, cluster, nodes, ledger, timeout):
        self.cluster = cluster
        self.nodes = nodes
        self.ledger = ledger
        self.timeout = timeout
        self.receipts = {
            "sourceMetadata": self.metadata_on_disk(".metadata.bin"),
            "sourceSidecars": self.metadata_on_disk(".bucket-incarnation"),
            "calls": {},
        }
        self.initial_incarnations = {}
        self.incarnations = {}

    def metadata_on_disk(self, name):
        observed = {VERSIONED: {}, INTEGRITY_BUCKET: {}}
        for node in self.nodes:
            for drive in self.cluster.node_drives[node]:
                root = self.cluster.data(node) / f"rustfs{drive}" / ".rustfs.sys" / "buckets"
                for bucket in observed:
                    metadata = root / bucket / name / "xl.meta"
                    if metadata.is_file():
                        observed[bucket][f"node{node}/drive{drive}"] = pool.sha256(metadata)
        return observed

    def admin(self, label, method, path, body=None, *, node=None):
        request_node = self.nodes[0] if node is None else node
        status, response = self.cluster.admin(request_node, method, path, body)
        self.receipts["calls"][label] = {
            "node": request_node, "status": status, "response": response,
            "at": datetime.now(timezone.utc).isoformat(),
        }
        return status, response

    def json(self, label, method, path, body=None, *, node=None, expected=200):
        status, response = self.admin(label, method, path, body, node=node)
        pool.require(status == expected and isinstance(response, dict), f"{label}: expected HTTP {expected}, got {status}")
        return response

    def heal(self, *, dry_run):
        path = f"/heal/{VERSIONED}"
        label = "dry-run" if dry_run else "heal"
        status, response = self.admin(label, "POST", path, {"recursive": True, "scanMode": 2, "dryRun": dry_run})
        if dry_run and status == 500 and not self.receipts["beforeOperations"][VERSIONED]:
            # The storage-backed admission check can reject a dry run when the
            # legacy bucket has no durable identity. The disk check below still
            # requires that this request leave the original metadata alone.
            return
        pool.require(
            status == 200 and isinstance(response, dict) and response.get("clientToken"),
            f"{label}: no heal token in HTTP {status}",
        )
        target = f"{path}?{urlencode({'clientToken': response['clientToken']})}"

        def finished():
            report = self.json(f"{label}-status", "POST", target)
            return report if report.get("summary") in {"finished", "stopped", "notFound"} else None

        outcome = pool.wait_for(label, finished, self.timeout).get("outcome", {})
        pool.require(
            outcome.get("execution", {}).get("state") == "completed" and outcome.get("coverage") == "complete",
            f"{label}: heal did not complete with full coverage",
        )

    def incarnation_from_inventory(self, bucket, phase):
        path = f"/integrity/{bucket}/inventory?limit=1"
        observed = {}
        for node in self.nodes:
            report = self.json(f"{phase}-{bucket}-node{node}", "GET", path, node=node)
            identity = UUID(report["bucket_incarnation"])
            pool.require(identity.int != 0, f"{bucket} on node{node}: nil bucket incarnation")
            observed[node] = str(identity)
        pool.require(len(set(observed.values())) == 1, f"{bucket}: nodes disagree on the bucket incarnation")
        return observed[self.nodes[0]]

    def inventory(self, bucket):
        if self.receipts["beforeOperations"][bucket]:
            self.initial_incarnations[bucket] = self.incarnation_from_inventory(bucket, "read-only")
        else:
            status, _ = self.admin(f"read-only-{bucket}", "GET", f"/integrity/{bucket}/inventory?limit=1")
            pool.require(status in (200, 500), f"{bucket}: unexpected inventory HTTP {status}")

    def require_incarnation(self, bucket):
        observed = self.incarnation_from_inventory(bucket, "initialized")
        previous = self.initial_incarnations.get(bucket, observed)
        pool.require(previous == observed, f"{bucket}: first management operation changed the existing identity")
        pool.require(self.metadata_on_disk(".bucket-incarnation")[bucket], f"{bucket}: no durable sidecar after initialization")
        self.incarnations[bucket] = observed
        return observed

    def migrate(self):
        ready = self.json("integrity-readiness", "GET", "/integrity/readiness")
        pool.require(ready["new_writes_enabled_here"] is True, "Fixture Integrity writes were not enabled")
        expected = self.ledger.plain[INTEGRITY_BUCKET][SOURCE_KEY]
        path = f"/integrity/{INTEGRITY_BUCKET}/jobs"
        body = {
            "mode": "migrate",
            "items": [{
                "key": SOURCE_KEY, "version_id": "null", "target_key": MIGRATED_KEY,
                "expected_sha256": b64encode(bytes.fromhex(expected.sha256)).decode("ascii"),
            }],
            "bytes_per_second": 1048576,
            "max_object_bytes": max(expected.size, 1),
        }
        job = self.json("create-integrity-job", "POST", path, body, expected=201)
        pool.require(job["state"] == "paused", "Integrity job was not persisted in its initial state")
        identity = self.require_incarnation(INTEGRITY_BUCKET)
        pool.require(job["bucket_incarnation"] == identity, "Integrity job did not retain its admitted bucket identity")
        self.job_id = str(UUID(job["id"]))
        pool.require(UUID(self.job_id).int != 0, "Integrity job has a nil ID")
        target = f"{path}/{self.job_id}"
        self.json("resume-integrity-job", "POST", f"{target}/control", {"operation": "resume"})

        def finished():
            status = self.json("integrity-job-status", "GET", target)
            return status if status["state"] in {"complete", "failed", "cancelled"} else None

        result = pool.wait_for("Integrity migration", finished, self.timeout)
        pool.require(
            result["state"] == "complete" and [item["state"] for item in result["results"]] == ["migrated"],
            "Integrity migration did not complete its only item",
        )
        self.ledger.plain[INTEGRITY_BUCKET][MIGRATED_KEY] = expected

    def check_heal(self):
        self.heal(dry_run=False)
        self.require_incarnation(VERSIONED)

    def verify_after_restart(self):
        for bucket, expected in self.incarnations.items():
            actual = self.incarnation_from_inventory(bucket, "restart")
            pool.require(actual == expected, f"{bucket}: bucket identity changed after restart")
        if MIGRATED_KEY in self.ledger.plain[INTEGRITY_BUCKET]:
            job = self.json("restart-integrity-job", "GET", f"/integrity/{INTEGRITY_BUCKET}/jobs/{self.job_id}")
            pool.require(
                job["state"] == "complete" and job["bucket_incarnation"] == self.incarnations[INTEGRITY_BUCKET],
                "Completed Integrity job changed after restart",
            )
        pool.require(
            set(self.incarnations) == {VERSIONED, INTEGRITY_BUCKET} and MIGRATED_KEY in self.ledger.plain[INTEGRITY_BUCKET],
            "Restart verification requires both admitted identities and a completed Integrity migration",
        )

    def record_phase(self, phases, label, operation):
        try:
            operation()
        except Exception as error:
            phases[label] = {"pass": False, "error": str(error)}
        else:
            phases[label] = {"pass": True}
        finally:
            self.receipts.setdefault("sidecarsAfter", {})[label] = self.metadata_on_disk(".bucket-incarnation")
            pool.write_json(self.cluster.evidence / "legacy-admin-admission.json", self.receipts)

    def run(self, phases):
        self.receipts["beforeOperations"] = self.metadata_on_disk(".bucket-incarnation")

        def original_disk_state():
            for bucket in (VERSIONED, INTEGRITY_BUCKET):
                pool.require(self.receipts["sourceMetadata"][bucket], f"{bucket}: source metadata fixture is missing")
                pool.require(
                    bool(self.receipts["sourceSidecars"][bucket]) == bool(self.receipts["beforeOperations"][bucket]),
                    f"{bucket}: sidecar presence changed before the management probe",
                )

        def preserve_sidecars(operation):
            try:
                operation()
            finally:
                pool.require(
                    self.metadata_on_disk(".bucket-incarnation") == self.receipts["beforeOperations"],
                    "Read-only management changed sidecars",
                )

        self.record_phase(phases, "admin-source-disk-state", original_disk_state)
        for label, operation in (
            ("admin-heal-dry-run", lambda: preserve_sidecars(lambda: self.heal(dry_run=True))),
            ("admin-inventory-versioned", lambda: preserve_sidecars(lambda: self.inventory(VERSIONED))),
            ("admin-inventory-unversioned", lambda: preserve_sidecars(lambda: self.inventory(INTEGRITY_BUCKET))),
            ("admin-heal", self.check_heal),
            ("admin-integrity-migration", self.migrate),
        ):
            self.record_phase(phases, label, operation)
            self.ledger.record_checkpoint(self.cluster, self.nodes, f"{label}-readback", phases)
