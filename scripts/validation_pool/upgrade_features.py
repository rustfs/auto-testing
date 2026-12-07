"""Feature workloads and faults that span the upgrade fixture's checkpoints."""

from dataclasses import dataclass, replace
from datetime import datetime, timezone
import os
import subprocess

from botocore.exceptions import ClientError

from . import expansion_gate as pool
from .upgrade_integrity import (
    Version, create_fixture_bucket, delete_noncurrent_version, delete_with_marker, expect_absent, overwrite_version,
    payload, put, seed_versions, stream_digest, verify_object, verify_versions,
)

EXPIRY_BUCKET = "upgrade-expiry"
TIER_BUCKET = "upgrade-tier"
REMOTE_TIER = "upgrade-tier-remote"
REPL_BUCKET = "upgrade-replication"
REPL_HISTORY_KEY = "history/2"
REPL_OUTAGE_KEY = "queued/during-peer-outage"
TIER_CLASS = "UPGRADEWARM"


@dataclass(frozen=True)
class Fault:
    kind: str
    node: int
    key: str | None = None
    progress: dict | None = None


class ScannerWindowUnavailable(AssertionError):
    pass


def missing_node_shards(cluster, node, ledger, active, label, phases):
    key = f"heal/{label}"
    group = tuple(member for member in active if member != node)
    cluster.stop((node,))
    with cluster.s3(group[0]) as s3:
        _, ledger.plain[pool.BUCKET][key] = put(s3, pool.BUCKET, key, payload(key, 3 * 1024 * 1024))
    pool.require(not node_shards(cluster, node, key), f"{label}: target already contains shards")
    ledger.record_checkpoint(cluster, group, label, phases)
    return Fault("heal", node, key=key)


def node_shards(cluster, node, key):
    return sorted(
        str(root.relative_to(cluster.data(node)))
        for root in cluster.data(node).glob(f"*/{pool.BUCKET}/{key}/xl.meta")
        if root.is_file() and root.stat().st_size
    )


def inject_before_upgrade(cluster, active, name, ledger, phases):
    if name.startswith("legacy-heal"):
        return missing_node_shards(cluster, active[-1], ledger, active, "legacy-node-down", phases)
    return None


def inject_before_expansion(cluster, active, name, ledger, timeout, phases):
    if name.startswith("heal") or name.startswith("all-features"):
        fault = missing_node_shards(cluster, active[-1], ledger, active, "pre-expand-node-down", phases)
        cluster.start((fault.node,))
        cluster.wait_ready(active)
        return fault
    if not name.startswith("scanner"):
        return None

    def scanning():
        observed = {}
        for node in active:
            status = cluster.admin_ok(node, "GET", "/scanner/status")
            metrics = status.get("metrics", {})
            observed[node] = {
                "enabled": status.get("enabled"), "schedule": status.get("cycle_schedule"),
                "currentCycle": metrics.get("current_cycle"), "active": metrics.get("current_cycle_active"),
            }
            if metrics.get("current_cycle_active") is True and status.get("enabled") is True:
                progress = pool.extract_scanner_progress(cluster.admin_ok(node, "GET", "/datausageinfo"))
                return node, progress, observed[node]
        pool.write_json(cluster.evidence / "scanner-poll.json", observed)
        return None

    try:
        owner, before, status = pool.wait_for("active scanner cycle before fault", scanning, timeout, poll_interval=0.15)
    except AssertionError as error:
        raise ScannerWindowUnavailable(str(error)) from error
    pool.write_json(cluster.evidence / "scanner-before-crash.json", {"owner": owner, "progress": before, "status": status})
    pool.run("docker", "kill", cluster.name(owner))
    survivors = tuple(node for node in active if node != owner)
    try:
        ledger.checkpoint(cluster, survivors, "scanner-owner-down")
    finally:
        cluster.start((owner,))
    cluster.wait_ready(active)
    ledger.checkpoint(cluster, active, "scanner-owner-restarted")
    return Fault("scanner", owner, progress=before)


def verify_recovery(cluster, nodes, ledger, fault, timeout):
    if fault.kind == "heal":
        def repaired():
            return node_shards(cluster, fault.node, fault.key)

        shards = pool.wait_for(f"healed shards on node{fault.node} for {fault.key}", repaired, timeout)
        label = "legacy-heal" if "legacy" in fault.key else "post-expand-heal"
        pool.write_json(cluster.evidence / f"{label}-shards.json", {"key": fault.key, "restored": shards})
        ledger.checkpoint(cluster, nodes, label)
        return

    def published():
        snapshot = pool.extract_scanner_progress(cluster.admin_ok(fault.node, "GET", "/datausageinfo"))
        before, current = fault.progress.get("scanner_cycle"), snapshot.get("scanner_cycle")
        if current is not None and current > (before or 0):
            return snapshot
        before_update, current_update = fault.progress.get("last_update"), snapshot.get("last_update")
        if current_update and (
            (before_update and current_update > before_update)
            or (not before_update and (snapshot.get("objects_total_count") or 0) > 0)
        ):
            return snapshot
        return None

    snapshot = pool.wait_for("new Scanner publication after owner crash", published, timeout)
    pool.write_json(cluster.evidence / "scanner-after-crash.json", snapshot)
    ledger.checkpoint(cluster, nodes, "scanner-recovered")


class Features:
    def __init__(self, name, rc, peer, phases):
        both = name.startswith("all-features")
        self.expiry = both or name.startswith("ilm")
        self.tier = both or name.startswith("tier")
        self.replication = both or name.startswith("replication")
        self.replica = peer if self.replication else None
        self.tier_peer = peer + int(self.replication) if self.tier else None
        self.peers = tuple(node for node in (self.replica, self.tier_peer) if node is not None)
        self.rc = rc
        self.phases = phases
        self.replica_pending_deletes = []

    def _cli(self, cluster, *args):
        config = cluster.sandbox / "rc-config"
        config.mkdir(exist_ok=True)
        completed = subprocess.run(
            [
                "docker", "run", "--rm", "--pull=never", "--network", cluster.network,
                "--user", f"{os.getuid()}:{os.getgid()}",
                "--mount", f"type=bind,source={self.rc},target=/opt/rc,readonly",
                "--mount", f"type=bind,source={config},target=/rc-config",
                "--env", "RC_CONFIG_DIR=/rc-config", "--entrypoint", "/opt/rc", cluster.image, *args,
            ],
            capture_output=True, text=True, timeout=60, check=False,
        )
        text = (completed.stdout + completed.stderr).replace(cluster.secret, "[REDACTED]")
        pool.require(completed.returncode == 0, f"rc {args[0]} failed: {text.strip()}")

    def _rules(self, client, ledger, bucket, rules):
        client.put_bucket_lifecycle_configuration(Bucket=bucket, LifecycleConfiguration={"Rules": rules})
        ledger.lifecycle[bucket] = client.get_bucket_lifecycle_configuration(Bucket=bucket)["Rules"]

    def prepare(self, cluster, nodes, ledger):
        source = nodes[0]
        if self.peers:
            cluster.stage(self.peers, "/data/rustfs1")
            cluster.start_new(self.peers)
            cluster.wait_ready(self.peers)
            aliases = [("source", source)]
            if self.replica is not None:
                aliases.append(("peer", self.replica))
            for name, node in aliases:
                self._cli(cluster, "alias", "set", name, f"http://node{node}:9000",
                          cluster.credentials.access_key, cluster.secret)
        with cluster.s3(source) as s3:
            if self.expiry:
                create_fixture_bucket(s3, EXPIRY_BUCKET, self.phases)
                ledger.plain[EXPIRY_BUCKET] = {}
                for key in ("keep", "expire"):
                    _, ledger.plain[EXPIRY_BUCKET][key] = put(s3, EXPIRY_BUCKET, key, payload(key, 128))
                self._rules(s3, ledger, EXPIRY_BUCKET, [{
                    "ID": "expiration", "Filter": {"Prefix": "expire"}, "Status": "Disabled",
                    "Expiration": {"Date": datetime(2026, 1, 1, tzinfo=timezone.utc)},
                }])
            if self.tier:
                with cluster.s3(self.tier_peer) as peer:
                    create_fixture_bucket(peer, REMOTE_TIER, self.phases)
                create_fixture_bucket(s3, TIER_BUCKET, self.phases)
                s3.put_bucket_versioning(Bucket=TIER_BUCKET, VersioningConfiguration={"Status": "Enabled"})
                ledger.versioning[TIER_BUCKET] = "Enabled"
                ledger.versions[TIER_BUCKET] = []
                self.tier_put(s3, ledger, "old/transitioned", payload("old/historical", 65537))
                self.tier_put(s3, ledger, "old/transitioned", payload("old/current", 65539))
            if self.replication:
                with cluster.s3(self.replica) as peer:
                    create_fixture_bucket(peer, REPL_BUCKET, self.phases)
                    peer.put_bucket_versioning(Bucket=REPL_BUCKET, VersioningConfiguration={"Status": "Enabled"})
                create_fixture_bucket(s3, REPL_BUCKET, self.phases)
                s3.put_bucket_versioning(Bucket=REPL_BUCKET, VersioningConfiguration={"Status": "Enabled"})
                self._cli(
                    cluster, "bucket", "replication", "add", f"source/{REPL_BUCKET}", "--remote-bucket",
                    f"peer/{REPL_BUCKET}", "--replicate", "delete,delete-marker,existing-objects",
                    "--healthcheck-seconds", "1", "--force",
                )
                ledger.replication[REPL_BUCKET] = s3.get_bucket_replication(Bucket=REPL_BUCKET)["ReplicationConfiguration"]
                pool.require(ledger.replication[REPL_BUCKET].get("Rules"), "Expected active bucket replication")
                seed_versions(s3, ledger, REPL_BUCKET)
    def activate_tier(self, cluster, node, ledger, timeout, stage):
        self._run_feature_phases(f"activation-{stage}", {"tier": self.tier}, self._activate_tier,
                                 cluster, node, ledger, timeout)

    def _activate_tier(self, _feature, cluster, node, ledger, timeout):
        self._cli(
            cluster, "ilm", "tier", "add", "rustfs", TIER_CLASS, "source", "--endpoint",
            f"http://node{self.tier_peer}:9000", "--access-key", cluster.credentials.access_key,
            "--secret-key", cluster.secret, "--bucket", REMOTE_TIER,
        )
        with cluster.s3(node) as s3:
            self._rules(s3, ledger, TIER_BUCKET, [self.tier_rule("old/")])
        self.wait_for_tier(cluster, node, ledger.versions[TIER_BUCKET], timeout)

    @staticmethod
    def tier_put(s3, ledger, key, payload_bytes):
        rows = ledger.versions[TIER_BUCKET]
        reply, data = put(s3, TIER_BUCKET, key, payload_bytes)
        version_id = reply.get("VersionId")
        pool.require(version_id and version_id != "null", "Tier fixture PUT omitted its version ID")
        rows[:] = [replace(row, latest=False) if row.key == key else row for row in rows]
        rows.append(Version(key, version_id, True, data))

    @staticmethod
    def tier_rule(prefix):
        return {"ID": prefix.rstrip("/"), "Filter": {"Prefix": prefix}, "Status": "Enabled",
                "Transitions": [{"Days": 0, "StorageClass": TIER_CLASS}],
                "NoncurrentVersionTransitions": [{"NoncurrentDays": 0, "StorageClass": TIER_CLASS}]}

    def wait_for_tier(self, cluster, node, versions, timeout):
        def ready():
            with cluster.s3(node) as s3:
                return all(
                    s3.head_object(Bucket=TIER_BUCKET, Key=row.key, VersionId=row.version_id).get("StorageClass") == TIER_CLASS
                    for row in versions
                )

        pool.wait_for("tiered fixture objects", ready, timeout, poll_interval=2)

    def check_replica(self, cluster, ledger, label, timeout):
        def exact_replica():
            properties = []
            with cluster.s3(self.replica) as remote:
                try:
                    verify_versions(remote, REPL_BUCKET, ledger.versions[REPL_BUCKET], replica_properties=properties)
                except AssertionError as error:
                    pool.write_json(cluster.evidence / f"{label}-replication-retry.json", {"mismatch": str(error)})
                    return None
            return {"versions": len(ledger.versions[REPL_BUCKET]), "propertyMismatches": properties}

        receipt = pool.wait_for("replicated versions and delete markers", exact_replica, timeout, poll_interval=2)
        self._record_replica(cluster, label, receipt)

    def _record_replica(self, cluster, label, receipt):
        if receipt["propertyMismatches"]:
            failure = self.phases.setdefault("replication-object-properties", {
                "pass": False, "error": "Replica metadata or tags differ after inventory and payload verification",
                "mismatchCounts": {},
            })
            failure["mismatchCounts"][label] = len(receipt["propertyMismatches"])
        pool.write_json(cluster.evidence / f"{label}-replication.json", receipt)

    def checkpoint(self, cluster, ledger, label, timeout):
        self._run_feature_phases(
            label, {"replication": self.replication, "tier": TIER_BUCKET in ledger.lifecycle},
            self._checkpoint, cluster, ledger, label, timeout,
        )

    def _checkpoint(self, feature, cluster, ledger, label, timeout):
        if feature == "replication":
            self.check_replica(cluster, ledger, label, timeout)
        else:
            expected = sorted((row.data.size, row.data.sha256) for row in ledger.versions[TIER_BUCKET])
            with cluster.s3(self.tier_peer) as remote:
                rows = (row for page in remote.get_paginator("list_objects_v2").paginate(Bucket=REMOTE_TIER)
                        for row in page.get("Contents", []))
                actual = sorted(
                    stream_digest(remote.get_object(Bucket=REMOTE_TIER, Key=row["Key"])) for row in rows
                )
            pool.require(actual == expected, f"{label}: remote tier inventory or payloads differ")
            pool.write_json(cluster.evidence / f"{label}-tier.json", {"contents": actual})

    def begin_operations(self, cluster, nodes, ledger):
        run = {
            "replication": self.replication,
            "expiry": self.expiry,
            "tier": TIER_BUCKET in ledger.lifecycle,
        }
        return self._run_feature_phases("begin", run, self._begin, cluster, nodes, ledger)

    def _run_feature_phases(self, stage, features, action, *args):
        successes = {}
        for name, enabled in features.items():
            if not enabled:
                continue
            label = f"{name}-{stage}"
            try:
                action(name, *args)
            except Exception as error:
                self.phases[label] = {"pass": False, "error": str(error), "errorType": type(error).__name__}
            else:
                self.phases[label] = {"pass": True}
                successes[name] = True
        return successes

    def _begin(self, feature, cluster, nodes, ledger):
        if feature == "replication":
            cluster.stop((self.replica,))
        with cluster.s3(nodes[0]) as s3:
            if feature == "replication":
                key = REPL_OUTAGE_KEY
                reply, data = put(s3, REPL_BUCKET, key, payload("replication-backlog", 2049))
                version = reply.get("VersionId")
                pool.require(version, "Backlog PUT omitted its version ID")
                ledger.versions[REPL_BUCKET].append(Version(key, version, True, data))
                status = s3.head_object(Bucket=REPL_BUCKET, Key=key, VersionId=version).get("ReplicationStatus")
                pool.require(status in ("PENDING", "FAILED"), f"Outbound work was not queued during the outage: {status!r}")
                pool.write_json(cluster.evidence / "replication-peer-down.json", {"key": key, "version": version, "status": status})
                deleted = next(row for row in ledger.versions[REPL_BUCKET]
                               if row.key == REPL_HISTORY_KEY and row.data is not None and not row.latest)
                overwrite_version(s3, ledger, REPL_BUCKET, REPL_HISTORY_KEY)
                self.replica_pending_deletes = [deleted.version_id, None]
                try:
                    self._delete_replica_versions(s3, ledger)
                except ClientError as error:
                    if error.response["ResponseMetadata"]["HTTPStatusCode"] != 503:
                        raise
                    self.phases["replication-delete-while-peer-down"] = {"pass": False, "error": str(error)}
            elif feature == "expiry":
                ledger.expiry_pending[EXPIRY_BUCKET] = {"expire": ledger.plain[EXPIRY_BUCKET].pop("expire")}
                self._rules(s3, ledger, EXPIRY_BUCKET, [dict(ledger.lifecycle[EXPIRY_BUCKET][0], Status="Enabled")])
            else:
                self.tier_put(s3, ledger, "new/transitioned", payload("new/transitioned", 98305))
                self._rules(s3, ledger, TIER_BUCKET, [self.tier_rule("old/"), self.tier_rule("new/")])

    def settle_operations(self, cluster, nodes, ledger, started, timeout):
        if self.replication and not cluster.state(self.replica)["Running"]:
            self._run_feature_phases("peer-recovery", {"replication": True}, self._restart_peer, cluster)
        self._run_feature_phases("settle", started, self._settle, cluster, nodes, ledger, timeout)

    def _restart_peer(self, _feature, cluster):
        cluster.start((self.replica,))
        cluster.wait_ready((self.replica,))

    def _delete_replica_versions(self, s3, ledger):
        while self.replica_pending_deletes:
            version = self.replica_pending_deletes[0]
            if version is None:
                delete_with_marker(s3, ledger, REPL_BUCKET, REPL_HISTORY_KEY)
            else:
                delete_noncurrent_version(s3, ledger, REPL_BUCKET, REPL_HISTORY_KEY, version)
            self.replica_pending_deletes.pop(0)

    def _verify_replica_backlog(self, _feature, cluster, ledger, timeout):
        queued = next(row for row in ledger.versions[REPL_BUCKET] if row.key == REPL_OUTAGE_KEY)

        def readable():
            properties = []
            try:
                with cluster.s3(self.replica) as s3:
                    verify_object(s3, REPL_BUCKET, queued.key, queued.data, queued.version_id, replica_properties=properties)
            except ClientError as error:
                if error.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
                    raise
                return None
            return {"versionId": queued.version_id, "size": queued.data.size, "sha256": queued.data.sha256,
                    "propertyMismatches": properties}

        receipt = pool.wait_for("full read of the version queued during the peer outage", readable, timeout, poll_interval=2)
        self._record_replica(cluster, "replication-backlog-recovered", receipt)

    def _retry_replica_deletes(self, cluster, nodes, ledger, timeout):
        def verified_source():
            for node in nodes:
                try:
                    with cluster.s3(node) as s3:
                        verify_versions(s3, REPL_BUCKET, ledger.versions[REPL_BUCKET])
                except ClientError as error:
                    if error.response["ResponseMetadata"]["HTTPStatusCode"] != 503:
                        raise
                else:
                    return node
            return None

        # A lost response to a marker creation must not produce a second marker.
        # Reconcile the affected bucket before replaying the remaining requests.
        node = pool.wait_for("source replication inventory before retrying deletes", verified_source, timeout)
        with cluster.s3(node) as s3:
            self._delete_replica_versions(s3, ledger)
            verify_versions(s3, REPL_BUCKET, ledger.versions[REPL_BUCKET])
        pool.write_json(cluster.evidence / "replication-delete-retry.json", {"verifiedSourceNode": node})

    def _settle(self, feature, cluster, nodes, ledger, timeout):
        if feature == "replication":
            self._run_feature_phases("backlog-read", {"replication": True}, self._verify_replica_backlog,
                                     cluster, ledger, timeout)
            if self.replica_pending_deletes:
                self._retry_replica_deletes(cluster, nodes, ledger, timeout)
            self.check_replica(cluster, ledger, "replication-recovered", timeout)
        elif feature == "expiry":
            def expired():
                with cluster.s3(nodes[0]) as s3:
                    try:
                        s3.head_object(Bucket=EXPIRY_BUCKET, Key="expire")
                    except ClientError as error:
                        if error.response["ResponseMetadata"]["HTTPStatusCode"] == 404:
                            return True
                        raise
                    verify_object(s3, EXPIRY_BUCKET, "expire", ledger.expiry_pending[EXPIRY_BUCKET]["expire"])
                return False

            pool.wait_for("ILM expiry while the control survives", expired, timeout, poll_interval=2)
            ledger.expiry_pending.pop(EXPIRY_BUCKET)
            for node in nodes:
                with cluster.s3(node) as s3:
                    expect_absent(s3, EXPIRY_BUCKET, "expire")
        else:
            versions = ledger.versions[TIER_BUCKET]
            self.wait_for_tier(cluster, nodes[0], versions, timeout)
            historical, = [row for row in versions if row.key == "old/transitioned" and not row.latest]
            restore_args = {"Bucket": TIER_BUCKET, "Key": historical.key, "VersionId": historical.version_id}
            with cluster.s3(nodes[0]) as s3:
                s3.restore_object(**restore_args, RestoreRequest={"Days": 1})

            def restored():
                with cluster.s3(nodes[0]) as s3:
                    head = s3.head_object(**restore_args)
                    return 'ongoing-request="false"' in head.get("Restore", "")

            pool.wait_for("successful restore of a pre-expansion tier object", restored, timeout, poll_interval=2)
