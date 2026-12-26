"""Provide disposable loopback sites and exercise management registry loss."""

from contextlib import ExitStack
from hashlib import sha256
import json
import os
from pathlib import Path
import secrets
import socket
import sys
import tempfile
from urllib.parse import urlsplit
from uuid import UUID

if __package__:
    from ..local_rustfs import HOST, local_rustfs
else:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from local_rustfs import HOST, local_rustfs


def configure(args, parser):
    if args.module != "site" or args.case != ["site-replication.outage-recovery"]:
        parser.error(f"{args.site_outage_mode} requires only the site replication outage recovery case")
    if any((args.endpoint_a, args.endpoint_b, args.admin_endpoint_a, args.admin_endpoint_b,
            args.access_key, args.secret_key)) or any(
        value is not None for name, value in vars(args).items() if name.endswith("_hook")
    ):
        parser.error(f"{args.site_outage_mode} does not accept endpoints, credentials or hooks")
    if not args.rustfs_bin or not args.rustfs_bin.is_file() or not os.access(args.rustfs_bin, os.X_OK):
        parser.error(f"{args.site_outage_mode} requires an executable --rustfs-bin")
    fields = ["endpoint_a", "endpoint_b", "admin_endpoint_a", "admin_endpoint_b"]
    if args.site_outage_mode == "retry-order":
        fields.extend(("endpoint_c", "admin_endpoint_c"))
    with ExitStack() as reservations:
        for field in fields:
            listener = reservations.enter_context(socket.socket())
            listener.bind((HOST, 0))
            setattr(args, field, f"http://{HOST}:{listener.getsockname()[1]}")
    args.access_key = "rv" + secrets.token_hex(8)
    args.secret_key = secrets.token_hex(24)


class LocalSites:
    def __init__(self, harness):
        self.harness = harness
        self.sites = (harness.site_a, harness.site_b)
        self.temp = tempfile.TemporaryDirectory(prefix="rustfs-site-outage-")
        self.root = Path(self.temp.name).resolve()
        self.instances = ExitStack()
        self.deployments = {}

    def close(self):
        try:
            self.instances.close()
        finally:
            self.temp.cleanup()

    def start(self, sites=None):
        for site in sites or self.sites:
            data = urlsplit(site.endpoint)
            admin = urlsplit(site.admin_endpoint)
            if data.hostname != HOST or admin.hostname != HOST:
                raise ValueError("local outage tests only accept loopback origins")
            directory = self.root / site.id
            directory.mkdir(exist_ok=True)
            self.instances.enter_context(local_rustfs(
                self.harness.args.rustfs_bin, site, directory,
                {
                    "RUSTFS_CONSOLE_ADDRESS": admin.netloc,
                    "RUSTFS_ADMIN_LEGACY_ON_S3": "false",
                    "RUSTFS_REPLICATION_ALLOW_LOOPBACK_TARGET": "true",
                    "RUSTFS_REGION": self.harness.args.region,
                    "TOKIO_WORKER_THREADS": "2",
                },
                port=data.port,
            ))

    def request(self, resource, payload=None, *, query=""):
        source, _ = self.sites
        status, _, raw = self.harness.signed_request(
            source, "GET" if payload is None else "POST", "/rustfs/admin/v5/" + resource, query=query,
            body=None if payload is None else json.dumps(payload).encode(),
            content_type=None if payload is None else "application/json", endpoint=source.admin_endpoint,
        )
        if status != 200:
            raise AssertionError(f"{resource} returned HTTP {status}")
        return self.harness.required_json_object(raw, resource)

    def deployment_id(self, site):
        status, _, raw = self.harness.admin_request(site, "GET", "info")
        if status != 200:
            raise RuntimeError(f"{site.id} discovery returned HTTP {status}")
        return str(UUID(json.loads(raw)["info"]["deploymentID"]))

    def prepare(self):
        self.deployments = {site.id: self.deployment_id(site) for site in self.sites}
        if len(set(self.deployments.values())) != 2:
            raise RuntimeError("local sites must have distinct deployment IDs")
        for source in self.sites:
            for target in self.sites:
                self.register(source, target, 0)

    def register(self, source, target, revision):
        deployment = self.deployments[target.id]
        status, _, raw = self.harness.admin_request(
            source, "PUT", "site-replication/admin-endpoint",
            payload={
                "expectedDeploymentId": deployment, "expectedRevision": revision,
                "dataEndpoint": target.endpoint, "adminEndpoint": target.admin_endpoint,
                "accessKey": target.access_key, "secretKey": target.secret_key,
            },
        )
        if status != 200 or json.loads(raw) != {"deploymentId": deployment, "revision": revision + 1}:
            raise AssertionError(f"failed to register {source.id} to {target.id} at revision {revision + 1}")


class RegistrationLoss(LocalSites):
    def config(self, site):
        return self.root / site.id / "data/.rustfs.sys/config/site-replication"

    def switch_table(self, restore_old=False):
        self.instances.close()
        directory = self.config(self.sites[0])
        table = directory / "admin-endpoints.json"
        saved = self.root / "original-table"
        if table.resolve(strict=True) != table or not (table / "xl.meta").is_file():
            raise RuntimeError("expected a local single-disk registration object")
        if not (directory / "admin-required-revisions.json/xl.meta").is_file():
            raise RuntimeError("registration floor is missing")
        table.rename(self.root / "newer-table" if restore_old else saved)
        if restore_old:
            saved.rename(table)
        self.start()

    def snapshot(self, bucket):
        result = {}
        for site, client in zip(self.sites, (self.harness.client_a, self.harness.client_b)):
            directory = self.config(site)
            rules = client.get_bucket_replication(Bucket=bucket)["ReplicationConfiguration"]
            if not rules.get("Rules"):
                raise AssertionError(f"{site.id} has no replication rules")
            result[site.id] = {
                "state": sha256((directory / "state.json/xl.meta").read_bytes()).hexdigest(),
                "floor": sha256((directory / "admin-required-revisions.json/xl.meta").read_bytes()).hexdigest(),
                "peers": self.harness.site_info(site)["sites"],
                "rules": rules,
            }
        return result

    def removal_request(self, peer):
        source, target = self.sites
        sites = [peer["name"]]
        status, _, raw = self.harness.admin_request(
            source, "PUT", "site-replication/remove-v2", payload={"mode": "dry-run", "sites": sites},
        )
        if status != 200:
            raise AssertionError(f"removal preview failed (HTTP {status})")
        plan = json.loads(raw)
        if (plan.get("status") != "planned" or not plan.get("operationId") or not plan.get("preflightToken")
                or plan.get("removedDeploymentIds") != [self.deployments[target.id]]):
            raise AssertionError("removal preview did not authorize the selected deployment")
        return {"mode": "execute", "sites": sites, "operationId": plan["operationId"],
                "preflightToken": plan["preflightToken"]}

    def check_rejections(self, phase, bucket):
        source, target = self.sites
        for site in self.sites:
            status, _, raw = self.harness.admin_request(
                source, "GET", "site-replication/admin-endpoint",
                query="deploymentId=" + self.deployments[site.id],
            )
            if phase == "localMissing" and site == target:
                if status != 200 or json.loads(raw).get("revision") != 2:
                    raise AssertionError("the remote mapping should already be restored")
            elif status != 412 or b"missing or stale" not in raw:
                raise AssertionError(f"{phase}: expected a missing or stale mapping for {site.id}")
        baseline = self.snapshot(bucket)
        peer = self.harness.site_peer({"sites": baseline[source.id]["peers"]}, target.endpoint)
        execute = self.removal_request(peer)
        if self.snapshot(bucket) != baseline:
            raise AssertionError(f"{phase}: removal preview changed the stored state")
        results = {}
        for name, action, query, body in (
            ("rename", "edit", "", dict(peer, name="blocked-rename")),
            ("sync", "edit", "", dict(peer, sync="disable")),
            ("ilm", "edit", "enableILMExpiryReplication=true", {}),
            ("remove", "remove", "", {"sites": [peer["name"]], "all": False}),
            ("execute", "remove-v2", "", execute),
        ):
            status, _, raw = self.harness.admin_request(
                source, "PUT", "site-replication/" + action, query=query, payload=body,
            )
            if self.snapshot(bucket) != baseline:
                raise AssertionError(f"{phase}: {name} changed topology, revisions or rules (HTTP {status})")
            if status != 412 or b"missing or stale" not in raw:
                raise AssertionError(f"{phase}: {name} did not reject the missing registration (HTTP {status})")
            results[name] = status
        return results

    def run(self, case_id):
        source, target = self.sites
        bucket = self.harness.create_site_bucket(case_id)
        original = self.snapshot(bucket)
        self.switch_table()
        # Repair even on failure so ordinary bucket cleanup can still contact
        # both sites. Never retry a registration that failed ambiguously.
        with ExitStack() as recovery:
            recovery.callback(self.register, source, source, 1)
            try:
                report = {"missing": self.check_rejections("missing", bucket)}
            finally:
                self.register(source, target, 1)
            report["localMissing"] = self.check_rejections("localMissing", bucket)
        self.switch_table(restore_old=True)
        with ExitStack() as recovery:
            for peer in self.sites:
                recovery.callback(self.register, source, peer, 2)
            report["stale"] = self.check_rejections("stale", bucket)
        restored = self.snapshot(bucket)
        for site in self.sites:
            if any(restored[site.id][key] != original[site.id][key] for key in ("peers", "rules")):
                raise AssertionError("restoring the mappings changed peers or replication rules")
        evidence = self.harness.case_site_peer_edit(case_id)
        report["recoveredRevision"] = 3
        self.harness.cleanup_created_buckets(case_id)
        peer = self.harness.site_peer(self.harness.site_info(source), target.endpoint)
        execute = self.removal_request(peer)
        status, _, raw = self.harness.admin_request(source, "PUT", "site-replication/remove-v2", payload=execute)
        done = json.loads(raw) if status == 200 else {}
        if (done.get("status") != "success" or done.get("operationId") != execute["operationId"]
                or done.get("localCleanupComplete") is not True or done.get("pendingPeers") or done.get("errors")
                or self.harness.site_info(source).get("enabled") is not False):
            raise AssertionError(f"removal after registration repair failed (HTTP {status})")
        report["decommissioned"] = True
        return [*evidence, self.harness.save_json(case_id, "registration-loss.json", report)]
