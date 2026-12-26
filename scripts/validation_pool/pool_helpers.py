"""Pool topology and fixture rules used by the source behavior checks."""

import sys
from urllib.parse import urlsplit


MIN_ACTIVE_FIXTURE_BYTES = 32 * 1024 * 1024
MIN_ACTIVE_REBALANCE_FIXTURE_BYTES = 128 * 1024 * 1024


def active_endpoint_indices(endpoint_count: int, layout: str) -> tuple[int, ...]:
    if layout not in {"initial", "expanded", "retired"}:
        raise ValueError(f"unknown pool topology layout: {layout}")
    if endpoint_count == 2:
        return {
            "initial": (0,),
            "expanded": (0, 1),
            "retired": (1,),
        }[layout]
    if endpoint_count == 4:
        return {
            "initial": (0, 1),
            "expanded": (0, 1, 2, 3),
            "retired": (2, 3),
        }[layout]
    raise ValueError("pool lifecycle requires exactly two or four node endpoints")


def active_fixture_bytes(configured_bytes: int) -> int:
    return max(configured_bytes, MIN_ACTIVE_FIXTURE_BYTES)


def active_rebalance_fixture_bytes(configured_bytes: int, minimum_bytes: int = MIN_ACTIVE_REBALANCE_FIXTURE_BYTES) -> int:
    if minimum_bytes < MIN_ACTIVE_FIXTURE_BYTES:
        raise ValueError("active rebalance fixtures must be at least 32 MiB per object")
    return max(configured_bytes, minimum_bytes)


def paired_admin_endpoints(endpoints: list[str], spec: str) -> dict[str, str]:
    """Use the S3 node ID, not input order or an inferred port, for each management origin."""
    if not spec:
        return {endpoint: endpoint for endpoint in endpoints}
    nodes = {f"node{i}": endpoint for i, endpoint in enumerate(endpoints, 1)}
    paired = {}
    for entry in spec.split():
        name, sep, value = entry.partition("=")
        if not sep or name not in nodes or nodes[name] in paired:
            raise ValueError("expected one nodeN=URL per pool node")
        parsed = urlsplit(value)
        if (parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.username is not None
                or parsed.password is not None or parsed.port == 0 or parsed.path not in {"", "/"}
                or "?" in value or "#" in value or any(ord(c) < 32 for c in value)):
            raise ValueError("invalid pool management origin")
        origin = value.removesuffix("/")
        if any(origin.lower() == endpoint.lower() for endpoint in endpoints if endpoint != nodes[name]):
            raise ValueError("management origin belongs to another S3 node")
        paired[nodes[name]] = origin
    if len({origin.lower() for origin in paired.values()}) != len(endpoints):
        raise ValueError("each pool node needs a distinct management origin")
    return paired


if __name__ == "__main__":
    try:
        spec, count, endpoints = sys.argv[1], int(sys.argv[2]), sys.argv[3:]
        # A two-node case can run on the first two members of a larger fleet.
        selected = endpoints[:count]
        mapping = paired_admin_endpoints(selected if len(spec.split()) == count else endpoints, spec)
        print(*(mapping[endpoint] for endpoint in selected))
    except ValueError as error:
        sys.exit(str(error))
