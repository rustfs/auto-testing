"""Pair reviewed Heal management origins with S3 node IDs."""

import os
import re
import sys
from urllib.parse import urlsplit


def origin(value, *, test_port=True):
    try:
        if not isinstance(value, str) or any(char.isspace() or ord(char) < 32 for char in value):
            raise ValueError
        parts = urlsplit(value)
        if (parts.scheme not in {"http", "https"} or not parts.hostname or parts.username is not None
                or parts.password is not None or "?" in value or "#" in value or parts.path not in {"", "/"}
                or parts.port == 0 or test_port and (parts.port is None or parts.port < 1024)):
            raise ValueError
    except ValueError:
        raise ValueError("invalid endpoint URL or unallocated test port") from None
    return value.removesuffix("/")


def validate_pairing(endpoints, admin):
    if not isinstance(admin, dict) or admin.keys() != endpoints.keys():
        raise ValueError("Admin endpoint IDs must match the S3 node IDs")
    data = {node: origin(url) for node, url in endpoints.items()}
    result = {node: origin(url) for node, url in admin.items()}
    if len({url.lower() for url in result.values()}) != len(result):
        raise ValueError("each Heal node needs its own Admin endpoint")
    if any(url.lower() == data[other].lower() for node, url in result.items() for other in data if other != node):
        raise ValueError("Admin endpoint belongs to another S3 node")
    return result


def named_endpoints(spec):
    result = {}
    for entry in spec.split():
        name, sep, value = entry.partition("=")
        if not sep or not re.fullmatch(r"node[1-9][0-9]*", name) or name in result:
            raise ValueError("expected one nodeN=URL per Heal node")
        result[name] = value
    return result


def fleet_endpoints(count):
    return {f"node{i}": f"http://rustfs-node{i}:9000" for i in range(1, count + 1)}


def fleet_admin_endpoints(count):
    spec = os.environ.get("RUSTFS_HEAL_ADMIN_ENDPOINTS")
    if not spec:
        return {}
    admin = named_endpoints(spec)
    # A combined H1/H2 run uses only the first member for its H1 phase.
    members = 4 if count == 1 and len(admin) == 4 else count
    paired = validate_pairing(fleet_endpoints(members), admin)
    for node, url in paired.items():
        parsed = urlsplit(url)
        if parsed.hostname != "rustfs-" + node or parsed.scheme != "http":
            raise ValueError("automatic Heal requires the direct HTTP origin of each assigned rustfs-nodeN")
    return {key: paired[key] for key in fleet_endpoints(count)}


def admin_endpoints(binding):
    endpoints = binding["endpoints"]
    if "adminEndpoints" in binding:
        return validate_pairing(endpoints, binding["adminEndpoints"])
    if binding.get("runId", "").startswith("gh-") and endpoints == fleet_endpoints(len(endpoints)):
        return fleet_admin_endpoints(len(endpoints)) or endpoints
    return endpoints


def shell_endpoint(endpoint, admin, count):
    spec = os.environ.get("RUSTFS_HEAL_ADMIN_ENDPOINTS")
    if not spec:
        data = origin(endpoint, test_port=False)
        return origin(admin, test_port=False) if admin else data
    data = os.environ.get("RUSTFS_NODE_ENDPOINTS", "").split()
    endpoints = {f"node{i}": origin(value) for i, value in enumerate(data, 1)} if data else fleet_endpoints(count)
    if len(endpoints) != count:
        raise ValueError("provide one S3 endpoint per Heal node")
    paired = validate_pairing(endpoints, named_endpoints(spec))
    matches = [node for node, url in endpoints.items() if url == origin(endpoint)]
    if len(matches) != 1:
        raise ValueError("--endpoint must select exactly one configured S3 node")
    return paired[matches[0]]


if __name__ == "__main__":
    try:
        if len(sys.argv) == 2:
            fleet_admin_endpoints(int(sys.argv[1]))
        else:
            print(shell_endpoint(sys.argv[1], sys.argv[2], int(sys.argv[3])))
    except ValueError as exc:
        sys.exit(str(exc))
