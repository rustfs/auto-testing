"""Exercise RustFS #10829 against two equal four-drive pools on one Linux host."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from hashlib import sha256, shake_256
from http.client import HTTPConnection, HTTPException
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import time
import xml.etree.ElementTree as ET

from scripts.heal_timeout_followup import sigv4_headers
from scripts.sts_root_regression import stop_process
from .pool_status import rebalance_complete


CASE = "pool.rebalance-stale-usage"
BUCKET = "rebalance-stale-usage"
HOSTS = [f"127.0.0.{n}" for n in range(1, 5)]
SCENARIOS = {
    "direction": (1, 2),
    "overshoot": (0, 2),
    "equal": (2, 2),
    "deletes": (24, 26),
}
FINAL_COUNTS = (24, 12)
OBJECT_SIZE = 4 * 1024**2
# Each migration moves one unversioned, uncompressed object on a 2+2 set.
EC_SIZE = 2 * OBJECT_SIZE


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def wait_for(label, condition, timeout=120):
    deadline = time.monotonic() + timeout
    while True:
        value = condition()
        if value:
            return value
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Timed out waiting for {label}")
        time.sleep(0.5)


def snapshot(info, counts):
    """Admin info reads the complete scanner cache for each individual set."""
    pools = info.get("info", info).get("pools") or {}
    if set(pools) != {"0", "1"}:
        return None
    result = []
    for index, count in enumerate(counts):
        sets = pools[str(index)]
        if set(sets) != {"0"}:
            return None
        entry = sets["0"]
        if (entry.get("usageError") or entry.get("objectsCount") != count
                or entry.get("usage") != count * OBJECT_SIZE):
            return None
        result.append({"objects": count, "bytes": entry["usage"]})
    return result


def disk_usage(drives):
    totals = []
    for start in (0, 4):
        stats = [os.statvfs(drive) for drive in drives[start:start + 4]]
        totals.append(sum((s.f_blocks - s.f_bfree) * s.f_frsize for s in stats))
    return totals


def placement(drives, key, timeout=0):
    # Successful PUT may return as soon as write quorum commits.
    deadline = time.monotonic() + timeout
    while True:
        counts = [sum((d / "data" / BUCKET / key / "xl.meta").is_file() for d in drives[i:i + 4]) for i in (0, 4)]
        if counts in ([4, 0], [0, 4]) or time.monotonic() >= deadline:
            break
        time.sleep(0.02)
    require(counts in ([4, 0], [0, 4]), f"Expected a single four-drive owner for {key}, got {counts}")
    return counts.index(4)


def verify_movement(report, *, check_space=True):
    before, after = report["usedBefore"], report["usedAfter"]
    expected = (before[0] - before[1]) // 2
    require(expected >= 4 * EC_SIZE, "Fixture did not establish sufficient physical skew")
    require(report["sources"], "Rebalance finished with no participants despite physical skew")
    require(report["sources"] == [0], f"Wrong source pools {report['sources']}")
    require(report["movedFrom"][1] == 0, "The less occupied pool lost objects")
    require(report["movedFrom"][0] * EC_SIZE == report["progressBytes"],
            "Rebalance counters disagree with observed object placement")
    # A single worker can cross the goal by one whole object. Leave one more
    # object of headroom for unrelated filesystem and RustFS metadata changes.
    require(abs(report["progressBytes"] - expected) <= 2 * EC_SIZE,
            f"Expected about {expected} bytes moved, got {report['progressBytes']}")
    if check_space:
        require(abs(after[0] - after[1]) <= 4 * EC_SIZE,
                f"Final drive usage outside the two-object tolerance: {after}")


class Cluster:
    def __init__(self, binary, port, drives, root):
        self.binary, self.port, self.drives, self.root = binary, port, drives, root
        self.credentials = (secrets.token_hex(8), secrets.token_hex(20))
        for i, host in enumerate(HOSTS):
            node = root / host
            node.mkdir()
            for pool in (0, 1):
                (node / f"pool{pool}").symlink_to(drives[4 * pool + i], target_is_directory=True)

    @contextmanager
    def running(self, scanner):
        # The same two endpoint paths resolve against each process's own cwd.
        # Data stays on eight distinct filesystems without mount privileges.
        volumes = " ".join(f"http://127.0.0.{{1...4}}:{self.port}/proc/self/cwd/pool{p}/data" for p in (0, 1))
        processes = []
        try:
            for host in HOSTS:
                node = self.root / host
                env = {
                    "PATH": os.environ.get("PATH", os.defpath),
                    "NO_PROXY": "*", "no_proxy": "*",
                    "RUSTFS_ADDRESS": f"{host}:{self.port}",
                    "RUSTFS_LOCAL_ENDPOINT_HOST": host,
                    "RUSTFS_STARTUP_TOPOLOGY_WAIT_MODE": "orchestrated",
                    "RUSTFS_VOLUMES": volumes,
                    "RUSTFS_ACCESS_KEY": self.credentials[0],
                    "RUSTFS_SECRET_KEY": self.credentials[1],
                    "RUSTFS_CONSOLE_ENABLE": "false",
                    "RUSTFS_REGION": "us-east-1",
                    "RUSTFS_OBS_LOG_DIRECTORY": str(node / "logs"),
                    "RUSTFS_OBS_LOGGER_LEVEL": "warn",
                    "RUSTFS_ERASURE_SET_DRIVE_COUNT": "4",
                    "RUSTFS_STORAGE_CLASS_STANDARD": "EC:2",
                    "RUSTFS_REBALANCE_ENTRY_CONCURRENCY": "1",
                    "RUSTFS_SCANNER_ENABLED": "true" if scanner else "false",
                    "RUSTFS_SCANNER_CYCLE": "5",
                }
                with (node / "stdout.log").open("ab") as log:
                    processes.append(subprocess.Popen(
                        [self.binary], env=env, cwd=node, start_new_session=True,
                        stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                    ))

            def ready():
                for host, process in zip(HOSTS, processes):
                    require(process.poll() is None, f"RustFS on {host} exited with {process.returncode}")
                    try:
                        with closing(HTTPConnection(host, self.port, timeout=2)) as conn:
                            conn.request("GET", "/health/ready")
                            if conn.getresponse().status != 200:
                                return False
                    except (OSError, HTTPException):
                        return False
                return True

            wait_for("four ready nodes", ready)
            yield
        finally:
            with ThreadPoolExecutor(max_workers=4) as pool:
                list(pool.map(stop_process, processes))

    def request(self, method, path, body=b"", host=HOSTS[0]):
        headers = sigv4_headers(f"{host}:{self.port}", *self.credentials, method, path,
                                body=body, content_type="application/octet-stream" if body else None)
        with closing(HTTPConnection(host, self.port, timeout=90)) as conn:
            conn.request(method, path, body=body, headers=headers)
            response = conn.getresponse()
            data = response.read()
            require(200 <= response.status < 300,
                    f"{method} {path} returned HTTP {response.status} ({response.getheader('x-amz-request-id')})")
            return data

    def admin(self, path, method="GET"):
        return json.loads(self.request(method, f"/rustfs/admin/v3/{path}"))

    def populate(self, inventory, targets):
        # The deletes scenario reaches the same final layout purely by
        # shrinking the destination after the scanner has seen all its data.
        for pool, target in enumerate(targets):
            keys = [key for key, owner in inventory.items() if owner == pool]
            for key in keys[target:]:
                self.request("DELETE", f"/{BUCKET}/{key}")
                del inventory[key]

        # Choose keys through normal S3 placement. Discard unmatched probes
        # before writing large payloads so pending deletes cannot mask skew.
        counts = [list(inventory.values()).count(pool) for pool in (0, 1)]
        for i in range(256):
            if tuple(counts) == targets:
                return
            key = f"obj-{targets[0]}-{targets[1]}-{i:03}"
            path = f"/{BUCKET}/{key}"
            self.request("PUT", path, b"probe")
            owner = placement(self.drives, key, timeout=5)
            if counts[owner] >= targets[owner]:
                self.request("DELETE", path)
                continue
            self.request("PUT", path, payload(key))
            require(placement(self.drives, key, timeout=5) == owner, f"Overwrite changed the owner of {key}")
            inventory[key] = owner
            counts[owner] += 1
        raise AssertionError(f"Could not seed {targets} objects, got {counts}")

    def verify_inventory(self, inventory):
        listing = ET.fromstring(self.request("GET", f"/{BUCKET}"))
        keys = [item.text for item in listing.findall(".//{*}Contents/{*}Key")]
        require(sorted(keys) == sorted(inventory), "LIST returned missing, unexpected or duplicate keys")
        moved = [0, 0]
        for index, (key, owner) in enumerate(inventory.items()):
            data = self.request("GET", f"/{BUCKET}/{key}", host=HOSTS[index % len(HOSTS)])
            require(sha256(data).digest() == sha256(payload(key)).digest(), f"GET payload mismatch for {key}")
            if placement(self.drives, key, timeout=5) != owner:
                moved[owner] += 1
        return moved


def payload(key):
    return shake_256(key.encode("ascii")).digest(OBJECT_SIZE)


def run_scenario(cluster, seed, report):
    inventory = {}
    with cluster.running(scanner=True):
        cluster.request("PUT", f"/{BUCKET}")
        cluster.populate(inventory, seed)

        def scanned():
            info = cluster.admin("info")
            report["scannerPools"] = info.get("info", info).get("pools")
            return snapshot(info, seed)

        report["seed"] = wait_for("complete scanner snapshots", scanned)

    with cluster.running(scanner=False):
        cluster.populate(inventory, FINAL_COUNTS)

        # Disk probes are cached briefly. Establish that storageinfo already
        # reflects the writes while the scanner still reports the old counts.
        def drives_current():
            disks = cluster.admin("storageinfo")["info"]["disks"]
            require(len(disks) == 8 and all(not d.get("rootDisk") and d["totalspace"] > 0 for d in disks),
                    "Expected eight dedicated non-root drives")
            slots = {(d["pool_index"], d["set_index"], d["disk_index"]) for d in disks}
            require(slots == {(pool, 0, disk) for pool in (0, 1) for disk in range(4)},
                    "Expected one complete four-drive set in each pool")
            capacities = [sum(d["totalspace"] for d in disks if d["pool_index"] == i) for i in (0, 1)]
            require(capacities[0] == capacities[1], f"Effective pool capacities differ: {capacities}")
            report["capacities"] = capacities
            used = [sum(d["usedspace"] for d in disks if d["pool_index"] == i) for i in (0, 1)]
            observed = disk_usage(cluster.drives)
            report.update(storageUsed=used, usedBefore=observed)
            skew = (FINAL_COUNTS[0] - FINAL_COUNTS[1]) * EC_SIZE
            if abs(observed[0] - observed[1] - skew) >= EC_SIZE:
                return False
            return all(abs(u - o) < EC_SIZE for u, o in zip(used, observed))

        wait_for("storageinfo to reflect the physical writes", drives_current, timeout=30)
        report["cacheAtStart"] = snapshot(cluster.admin("info"), seed)
        require(report["cacheAtStart"] == report["seed"], "The scanner cache changed after restart")
        report["initialCounts"] = FINAL_COUNTS
        start = time.monotonic()
        op_id = cluster.admin("rebalance/start", "POST")["id"]
        report["startMs"] = round(1000 * (time.monotonic() - start))
        report["id"] = op_id

        def completed():
            document = cluster.admin("rebalance/status")
            if rebalance_complete(document, op_id):
                return document
            # Equal cached counts can finish with no participants. Record
            # the terminal state and verify the inventory before failing.
            if document.get("stoppedAt") and all(p["status"].lower() == "none" for p in document["pools"]):
                return document
            return None

        status = wait_for("rebalance with positive movement", completed)
        report["states"] = [pool["status"] for pool in status["pools"]]
        sources = [pool for pool in status["pools"] if pool["status"].lower() == "completed"]
        report["sources"] = [pool["id"] for pool in sources]
        report["progressBytes"] = sum(pool["progress"]["bytes"] for pool in sources)
        report["movedFrom"] = cluster.verify_inventory(inventory)
        report["verifiedObjects"] = len(inventory)
        report["usedAfter"] = disk_usage(cluster.drives)
        # Source cleanup may have queued physical deletion. Reject a bad
        # direction or byte count immediately, then wait for space to settle.
        verify_movement(report, check_space=False)

        def settled():
            used = disk_usage(cluster.drives)
            report["usedAfter"] = used
            return abs(used[0] - used[1]) <= 4 * EC_SIZE

        wait_for("physical drive convergence", settled, timeout=60)
        verify_movement(report)

    with cluster.running(scanner=False):
        restored = wait_for("persisted rebalance completion after restart", completed)
        require(rebalance_complete(restored, op_id), "Restart lost the completed operation")
        require(cluster.verify_inventory(inventory) == report["movedFrom"], "Object placement changed on restart")
        report["restartVerified"] = True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--drives", nargs=8, type=Path, required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--port-base", type=int, default=19300)
    parser.add_argument("--scenario", choices=SCENARIOS)
    args = parser.parse_args()
    args.evidence.mkdir(parents=True, exist_ok=True)
    for drive in args.drives:
        drive.mkdir(parents=True, exist_ok=True)
    require(len({d.stat().st_dev for d in args.drives}) == 8, "Use eight separate filesystems")
    require(len({os.statvfs(d).f_blocks * os.statvfs(d).f_frsize for d in args.drives}) == 1,
            "Use equal-capacity drives")
    for host in HOSTS:
        with socket.socket() as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind((host, args.port_base))
    failed = False
    for name, seed in SCENARIOS.items():
        if args.scenario and name != args.scenario:
            continue
        report = {"case": CASE, "scenario": name}
        with ExitStack() as stack:
            root = Path(stack.enter_context(tempfile.TemporaryDirectory(dir=args.evidence))).resolve()
            drives = [Path(stack.enter_context(tempfile.TemporaryDirectory(dir=d))).resolve() for d in args.drives]
            for drive in drives:
                (drive / "data").mkdir()
            cluster = Cluster(args.binary.resolve(strict=True), args.port_base, drives, root)
            try:
                run_scenario(cluster, seed, report)
                report["result"] = "PASS"
            except Exception as exc:
                report["result"] = "FAIL"
                report["error"] = str(exc)
                for token in cluster.credentials:
                    report["error"] = report["error"].replace(token, "[redacted]")
                failed = True
                for host in HOSTS:
                    log = root / host / "stdout.log"
                    if log.exists():
                        tail = log.read_bytes()[-8192:].decode(errors="replace")
                        for token in cluster.credentials:
                            tail = tail.replace(token, "[redacted]")
                        (args.evidence / f"{name}-{host}.log").write_text(tail)
        (args.evidence / f"{name}.json").write_text(json.dumps(report, indent=2) + "\n")
        print(json.dumps(report), flush=True)
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
