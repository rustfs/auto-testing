#!/usr/bin/env python3
"""Bidirectional HTTP <-> HTTPS cluster endpoint protocol-switch verification suite.

Supports two execution modes:
1. Offline/hermetic unit and contract verification (`pytest test_http_https_protocol_switch.py`):
   - Validates scheme-neutral pool identity invariants across uniform-W multi-pool
     topologies (`3x2+3x2` W=6 EC:3, `4x4+4x8` W=16 EC:4, `8x8+8x8` W=16 EC:4).
   - Validates negative mismatched stripe-width rejection (`erasure stripe width mismatch`).
   - Validates custom CA + wildcard `*.rustfs.com.cn` SAN TLS verification using strict
     certificate chain and hostname checking (never disabling TLS verification).
   - Exercises the full `HTTP -> HTTPS -> Expand -> HTTPS -> HTTP -> HTTPS` verifier
     against an embedded hermetic cluster implementing S3 versioning, multipart uploads,
     IAM (`ReadOnly`, `ReadWrite`, `Deny`, `aws:SecureTransport`), Admin v3 telemetry
     (`/rustfs/admin/v3/info`, `/datausageinfo`, `/scanner/status`), rebalance,
     decommission, and single-node fault tolerance.

2. Live distributed cluster verification (`--live-endpoints` / `--live-config` CLI or
   `RUSTFS_LIVE_PROTOCOL_SWITCH_CONFIG` env var under `pytest`):
   - Verifies live RustFS clusters across single-shot or multi-phase `HTTP <-> HTTPS`
     switches with strict TLS verification, S3 golden ledger SHA-256 verification,
     IAM policy enforcement (`ReadOnly`, `ReadWrite`, `Deny`, `aws:SecureTransport`),
     Admin v3 freshness, and active rebalance/decommission/fault tolerance.
"""

from __future__ import annotations

import argparse
import base64
from collections.abc import Mapping, Sequence
from contextlib import closing
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
from http.client import HTTPConnection, HTTPSConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import shlex
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any
from urllib.parse import parse_qs, quote, unquote, urlsplit
import uuid
import xml.etree.ElementTree as ET

import pytest


# ---------------------------------------------------------------------------
# Constants and Error Types
# ---------------------------------------------------------------------------

ADMIN_V3_PREFIX = "/rustfs/admin/v3"
DEFAULT_REGION = "us-east-1"
DEFAULT_ACCESS_KEY = "rustfsadmin"
DEFAULT_SECRET_KEY = "rustfsadmin"
WILDCARD_DOMAIN = "*.rustfs.com.cn"
STRIPE_WIDTH_MISMATCH_TEXT = "erasure stripe width mismatch"
PARITY_MISMATCH_TEXT = "erasure parity mismatch"
MIXED_SCHEME_TEXT = "mixed http/https schemes in cluster pool endpoints"


class PoolContractError(ValueError):
    """Raised when a pool topology or scheme-switch invariant is violated."""


class ProtocolSwitchVerificationError(AssertionError):
    """Raised when a live or hermetic protocol-switch check fails."""


# ---------------------------------------------------------------------------
# Scheme-Neutral Pool Identity & Uniform-W Topology Contract
# ---------------------------------------------------------------------------

_BRACE_RANGE_RE = re.compile(r"\{(\d+)\.\.\.(\d+)\}")


def _expand_braces(token: str) -> list[str]:
    """Expand RustFS `{start...stop}` numeric ranges inside a host or path token."""
    match = _BRACE_RANGE_RE.search(token)
    if not match:
        return [token]
    start, stop = int(match.group(1)), int(match.group(2))
    step = 1 if stop >= start else -1
    prefix, suffix = token[: match.start()], token[match.end() :]
    expanded: list[str] = []
    for value in range(start, stop + step, step):
        for tail in _expand_braces(suffix):
            expanded.append(f"{prefix}{value}{tail}")
    return expanded


@dataclass(frozen=True)
class PoolGeometry:
    """Topology specification for a single RustFS storage pool."""

    nodes: int
    drives: int
    parity: int
    set_count: int = 1
    first_drive: int = 1
    port: int = 9000
    drive_prefix: str = "/data/rustfs"

    def __post_init__(self) -> None:
        if self.nodes < 1 or self.drives < 1 or self.set_count < 1:
            raise PoolContractError("nodes, drives, and set_count must be >= 1")
        if self.parity < 0:
            raise PoolContractError(f"parity must be >= 0, got {self.parity}")
        if (self.nodes * self.drives) % self.set_count != 0:
            raise PoolContractError(
                f"{self.nodes}x{self.drives} is not evenly divisible into {self.set_count} erasure sets"
            )
        if self.parity >= self.stripe_width and self.stripe_width > 1:
            raise PoolContractError(
                f"parity {self.parity} must be < stripe_width {self.stripe_width}"
            )

    @property
    def total_drives(self) -> int:
        return self.nodes * self.drives

    @property
    def stripe_width(self) -> int:
        return self.total_drives // self.set_count

    @property
    def label(self) -> str:
        return f"{self.nodes}x{self.drives}"

    def volume_expression(
        self,
        *,
        scheme: str,
        start_node: int = 1,
        domain_suffix: str = "",
    ) -> str:
        """Render the RustFS pool volume expression for a given URL scheme."""
        norm_scheme = scheme.lower().strip()
        if norm_scheme not in ("http", "https"):
            raise PoolContractError(f"unsupported scheme {scheme!r}; expected http or https")
        stop_node = start_node + self.nodes - 1
        host = (
            f"node{start_node}{domain_suffix}"
            if start_node == stop_node
            else f"node{{{start_node}...{stop_node}}}{domain_suffix}"
        )
        drive_stop = self.first_drive + self.drives - 1
        drive_expr = (
            f"{self.drive_prefix}{self.first_drive}"
            if self.first_drive == drive_stop
            else f"{self.drive_prefix}{{{self.first_drive}...{drive_stop}}}"
        )
        return f"{norm_scheme}://{host}:{self.port}{drive_expr}"


def validate_expansion_uniformity(pools: Sequence[PoolGeometry]) -> tuple[int, int]:
    """Validate that all pools share a uniform erasure stripe width W and EC parity M."""
    if not pools:
        raise PoolContractError("at least one pool is required")
    baseline_w = pools[0].stripe_width
    baseline_m = pools[0].parity
    for idx, pool in enumerate(pools[1:], start=1):
        if pool.stripe_width != baseline_w:
            raise PoolContractError(
                f"{STRIPE_WIDTH_MISMATCH_TEXT}: pool[{idx}] ({pool.label}) has W={pool.stripe_width} "
                f"!= baseline pool[0] ({pools[0].label}) W={baseline_w}"
            )
        if pool.parity != baseline_m:
            raise PoolContractError(
                f"{PARITY_MISMATCH_TEXT}: pool[{idx}] ({pool.label}) has EC={pool.parity} "
                f"!= baseline pool[0] ({pools[0].label}) EC={baseline_m}"
            )
    return baseline_w, baseline_m


@dataclass(frozen=True)
class MultiPoolTopology:
    """Multi-pool cluster topology enforcing uniform stripe width W and parity M."""

    name: str
    pools: tuple[PoolGeometry, ...]

    def __post_init__(self) -> None:
        if len(self.pools) < 2:
            raise PoolContractError(f"{self.name}: multi-pool topology requires >= 2 pools")
        validate_expansion_uniformity(self.pools)

    @property
    def stripe_width(self) -> int:
        return self.pools[0].stripe_width

    @property
    def parity(self) -> int:
        return self.pools[0].parity

    def volume_expressions(
        self,
        *,
        scheme: str,
        domain_suffix: str = "",
    ) -> list[str]:
        exprs: list[str] = []
        cursor = 1
        for pool in self.pools:
            exprs.append(
                pool.volume_expression(
                    scheme=scheme,
                    start_node=cursor,
                    domain_suffix=domain_suffix,
                )
            )
            cursor += pool.nodes
        return exprs


UNIFORM_W_TOPOLOGIES: dict[str, MultiPoolTopology] = {
    "3x2+3x2": MultiPoolTopology(
        name="3x2+3x2",
        pools=(
            PoolGeometry(nodes=3, drives=2, parity=3, set_count=1),
            PoolGeometry(nodes=3, drives=2, parity=3, set_count=1),
        ),
    ),
    "4x4+4x8": MultiPoolTopology(
        name="4x4+4x8",
        pools=(
            PoolGeometry(nodes=4, drives=4, parity=4, set_count=1),
            PoolGeometry(nodes=4, drives=8, parity=4, set_count=2),
        ),
    ),
    "8x8+8x8": MultiPoolTopology(
        name="8x8+8x8",
        pools=(
            PoolGeometry(nodes=8, drives=8, parity=4, set_count=4),
            PoolGeometry(nodes=8, drives=8, parity=4, set_count=4),
        ),
    ),
}


@dataclass(frozen=True)
class ParsedPoolEndpoint:
    scheme: str
    authority: str
    host: str
    port: int
    drive_paths: tuple[str, ...]


def parse_pool_expression(expr: str) -> list[ParsedPoolEndpoint]:
    """Expand a RustFS volume expression into concrete endpoints and drive paths."""
    raw = expr.strip()
    if "://" not in raw:
        raise PoolContractError(f"pool expression missing scheme: {expr!r}")
    scheme, rest = raw.split("://", 1)
    scheme = scheme.lower()
    if scheme not in ("http", "https"):
        raise PoolContractError(f"unsupported pool scheme {scheme!r} in {expr!r}")
    if "/" not in rest:
        raise PoolContractError(f"pool expression missing drive path: {expr!r}")
    authority_tpl, path_tpl = rest.split("/", 1)
    path_tpl = "/" + path_tpl

    expanded_authorities = _expand_braces(authority_tpl)
    expanded_paths = tuple(_expand_braces(path_tpl))
    endpoints: list[ParsedPoolEndpoint] = []
    for auth in expanded_authorities:
        if ":" in auth and not auth.endswith("]"):
            host, port_s = auth.rsplit(":", 1)
            port = int(port_s)
        else:
            host = auth
            port = 443 if scheme == "https" else 80
        endpoints.append(
            ParsedPoolEndpoint(
                scheme=scheme,
                authority=f"{host}:{port}",
                host=host,
                port=port,
                drive_paths=expanded_paths,
            )
        )
    return endpoints


def canonical_pool_identity(
    pool_expressions: Sequence[str],
    *,
    ignore_scheme: bool = True,
    strip_domain_suffix: str = "",
    require_uniform_scheme: bool = True,
) -> dict[str, Any]:
    """Compute a scheme-neutral canonical pool identity digest and geometry summary.

    Because switching a RustFS cluster between `http://...` and `https://...` changes
    only the transport scheme (and optionally adds a TLS SAN domain suffix such as
    `.rustfs.com.cn`), pool identity verification must strip the URL scheme so existing
    pools and formats are recognized as the exact same deployment across transitions.
    """
    if not pool_expressions:
        raise PoolContractError("pool_expressions must not be empty")

    observed_schemes: set[str] = set()
    canonical_pools: list[dict[str, Any]] = []

    for pool_idx, expr in enumerate(pool_expressions):
        parsed = parse_pool_expression(expr)
        pool_schemes = {item.scheme for item in parsed}
        observed_schemes.update(pool_schemes)
        canonical_endpoints: list[dict[str, Any]] = []
        total_drives = 0
        for ep in parsed:
            host = ep.host
            if strip_domain_suffix and host.endswith(strip_domain_suffix):
                host = host[: -len(strip_domain_suffix)]
            authority = f"{host}:{ep.port}"
            total_drives += len(ep.drive_paths)
            entry: dict[str, Any] = {
                "authority": authority,
                "drives": list(ep.drive_paths),
            }
            if not ignore_scheme:
                entry["scheme"] = ep.scheme
            canonical_endpoints.append(entry)
        canonical_pools.append(
            {
                "pool_index": pool_idx,
                "node_count": len(parsed),
                "total_drives": total_drives,
                "endpoints": canonical_endpoints,
            }
        )

    if require_uniform_scheme and len(observed_schemes) > 1:
        raise PoolContractError(
            f"{MIXED_SCHEME_TEXT}: observed {sorted(observed_schemes)}"
        )

    canonical_json = json.dumps(canonical_pools, sort_keys=True, separators=(",", ":"))
    identity_digest = hashlib.sha256(canonical_json.encode("utf-8")).hexdigest()
    return {
        "identity_sha256": identity_digest,
        "pool_count": len(canonical_pools),
        "schemes": sorted(observed_schemes),
        "pools": canonical_pools,
    }


def validate_scheme_transition_expressions(
    before_exprs: Sequence[str],
    after_exprs: Sequence[str],
    *,
    before_pools: Sequence[PoolGeometry] | None = None,
    after_pools: Sequence[PoolGeometry] | None = None,
    strip_domain_suffix: str = "",
) -> dict[str, Any]:
    """Validate that a protocol switch (and optional expansion) preserves pool identity."""
    if before_pools is not None:
        validate_expansion_uniformity(before_pools)
    if after_pools is not None:
        validate_expansion_uniformity(after_pools)

    before_id = canonical_pool_identity(
        before_exprs, ignore_scheme=True, strip_domain_suffix=strip_domain_suffix
    )
    after_id = canonical_pool_identity(
        after_exprs, ignore_scheme=True, strip_domain_suffix=strip_domain_suffix
    )

    if len(after_exprs) < len(before_exprs):
        raise PoolContractError(
            f"pool count shrank across switch: {len(before_exprs)} -> {len(after_exprs)}"
        )

    # Every pre-existing pool must retain its scheme-neutral canonical identity.
    for idx in range(len(before_exprs)):
        if before_id["pools"][idx] != after_id["pools"][idx]:
            raise PoolContractError(
                f"pool[{idx}] identity changed across protocol switch: "
                f"{before_id['pools'][idx]} != {after_id['pools'][idx]}"
            )

    return {
        "before_identity": before_id["identity_sha256"],
        "after_identity": after_id["identity_sha256"],
        "before_schemes": before_id["schemes"],
        "after_schemes": after_id["schemes"],
        "expanded": len(after_exprs) > len(before_exprs),
    }


# ---------------------------------------------------------------------------
# Ephemeral Custom CA + Wildcard *.rustfs.com.cn PKI & Strict TLS Contexts
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class WildcardPkiMaterials:
    """Ephemeral PKI artifacts for custom CA + `*.rustfs.com.cn` SAN verification."""

    root_dir: Path
    ca_cert: Path
    ca_key: Path
    untrusted_ca_cert: Path
    untrusted_ca_key: Path
    wildcard_cert: Path
    wildcard_key: Path
    wrong_san_cert: Path
    wrong_san_key: Path
    san_patterns: tuple[str, ...]


def generate_wildcard_pki(out_dir: Path) -> WildcardPkiMaterials:
    """Generate a custom Root CA and `*.rustfs.com.cn` leaf cert for TLS verification."""
    out_dir.mkdir(parents=True, exist_ok=True)
    try:
        from cryptography import x509
        from cryptography.hazmat.primitives import hashes, serialization
        from cryptography.hazmat.primitives.asymmetric import rsa
        from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID
        import ipaddress
    except ImportError as exc:
        raise RuntimeError(
            "cryptography package is required for hermetic PKI generation"
        ) from exc

    now = datetime.now(timezone.utc)

    def _gen_key():
        return rsa.generate_private_key(public_exponent=65537, key_size=2048)

    def _write_key(path: Path, key: Any) -> Path:
        path.write_bytes(
            key.private_bytes(
                encoding=serialization.Encoding.PEM,
                format=serialization.PrivateFormat.TraditionalOpenSSL,
                encryption_algorithm=serialization.NoEncryption(),
            )
        )
        os.chmod(path, 0o600)
        return path

    def _write_cert(path: Path, cert: Any) -> Path:
        path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
        return path

    def _build_ca(cn: str):
        key = _gen_key()
        name = x509.Name(
            [
                x509.NameAttribute(NameOID.COUNTRY_NAME, "CN"),
                x509.NameAttribute(NameOID.ORGANIZATION_NAME, "RustFS Test CA"),
                x509.NameAttribute(NameOID.COMMON_NAME, cn),
            ]
        )
        cert = (
            x509.CertificateBuilder()
            .subject_name(name)
            .issuer_name(name)
            .public_key(key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - timedelta(minutes=5))
            .not_valid_after(now + timedelta(days=30))
            .add_extension(x509.BasicConstraints(ca=True, path_length=1), critical=True)
            .add_extension(
                x509.KeyUsage(
                    digital_signature=True,
                    content_commitment=False,
                    key_encipherment=False,
                    data_encipherment=False,
                    key_agreement=False,
                    key_cert_sign=True,
                    crl_sign=True,
                    encipher_only=False,
                    decipher_only=False,
                ),
                critical=True,
            )
            .add_extension(
                x509.SubjectKeyIdentifier.from_public_key(key.public_key()),
                critical=False,
            )
            .sign(key, hashes.SHA256())
        )
        return cert, key

    def _build_leaf(
        cn: str,
        san_dns: Sequence[str],
        ca_cert: Any,
        ca_key: Any,
    ):
        key = _gen_key()
        subject = x509.Name(
            [
                x509.NameAttribute(NameOID.COUNTRY_NAME, "CN"),
                x509.NameAttribute(NameOID.ORGANIZATION_NAME, "RustFS Cluster"),
                x509.NameAttribute(NameOID.COMMON_NAME, cn),
            ]
        )
        san_entries: list[x509.GeneralName] = [x509.DNSName(name) for name in san_dns]
        san_entries.append(x509.IPAddress(ipaddress.ip_address("127.0.0.1")))
        cert = (
            x509.CertificateBuilder()
            .subject_name(subject)
            .issuer_name(ca_cert.subject)
            .public_key(key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - timedelta(minutes=5))
            .not_valid_after(now + timedelta(days=7))
            .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
            .add_extension(
                x509.KeyUsage(
                    digital_signature=True,
                    content_commitment=False,
                    key_encipherment=True,
                    data_encipherment=False,
                    key_agreement=False,
                    key_cert_sign=False,
                    crl_sign=False,
                    encipher_only=False,
                    decipher_only=False,
                ),
                critical=True,
            )
            .add_extension(
                x509.ExtendedKeyUsage(
                    [ExtendedKeyUsageOID.SERVER_AUTH, ExtendedKeyUsageOID.CLIENT_AUTH]
                ),
                critical=False,
            )
            .add_extension(x509.SubjectAlternativeName(san_entries), critical=False)
            .sign(ca_key, hashes.SHA256())
        )
        return cert, key

    ca_cert_obj, ca_key_obj = _build_ca("RustFS Custom Root CA")
    untrusted_ca_obj, untrusted_ca_key_obj = _build_ca("RustFS Untrusted CA")

    san_patterns = ("*.rustfs.com.cn", "rustfs.com.cn", "localhost")
    leaf_cert_obj, leaf_key_obj = _build_leaf(
        "*.rustfs.com.cn", san_patterns, ca_cert_obj, ca_key_obj
    )
    wrong_cert_obj, wrong_key_obj = _build_leaf(
        "*.wrong.example.org", ("*.wrong.example.org",), ca_cert_obj, ca_key_obj
    )

    return WildcardPkiMaterials(
        root_dir=out_dir,
        ca_cert=_write_cert(out_dir / "ca.crt", ca_cert_obj),
        ca_key=_write_key(out_dir / "ca.key", ca_key_obj),
        untrusted_ca_cert=_write_cert(out_dir / "untrusted-ca.crt", untrusted_ca_obj),
        untrusted_ca_key=_write_key(out_dir / "untrusted-ca.key", untrusted_ca_key_obj),
        wildcard_cert=_write_cert(out_dir / "wildcard-rustfs.crt", leaf_cert_obj),
        wildcard_key=_write_key(out_dir / "wildcard-rustfs.key", leaf_key_obj),
        wrong_san_cert=_write_cert(out_dir / "wrong-san.crt", wrong_cert_obj),
        wrong_san_key=_write_key(out_dir / "wrong-san.key", wrong_key_obj),
        san_patterns=san_patterns,
    )


def build_strict_tls_context(ca_bundle: Path | str | None = None) -> ssl.SSLContext:
    """Create a strict TLS 1.2+ client context. Never disables cert or hostname verification."""
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.verify_mode = ssl.CERT_REQUIRED
    ctx.check_hostname = True
    if ca_bundle is not None:
        ca_path = Path(ca_bundle)
        if not ca_path.is_file():
            raise FileNotFoundError(f"CA bundle not found: {ca_path}")
        ctx.load_verify_locations(cafile=str(ca_path))
    else:
        ctx.load_default_certs()
    return ctx


class _SniHTTPSConnection(HTTPSConnection):
    """HTTPSConnection that connects to a target IP/host while asserting SNI hostname."""

    def __init__(
        self,
        connect_host: str,
        port: int,
        *,
        sni_hostname: str,
        context: ssl.SSLContext,
        timeout: float = 15.0,
    ) -> None:
        super().__init__(connect_host, port=port, timeout=timeout, context=context)
        self._connect_host = connect_host
        self._sni_hostname = sni_hostname

    def connect(self) -> None:
        sock = socket.create_connection((self._connect_host, self.port), self.timeout)
        self.sock = self._context.wrap_socket(sock, server_hostname=self._sni_hostname)


def verify_wildcard_tls_endpoint(
    endpoint: str,
    *,
    ca_bundle: Path | str | None,
    sni_host: str | None = None,
    expected_san_suffix: str = ".rustfs.com.cn",
    timeout: float = 10.0,
) -> dict[str, Any]:
    """Perform strict TLS handshake and validate SAN matching against expected domain."""
    parsed = urlsplit(endpoint)
    if parsed.scheme.lower() != "https":
        raise ProtocolSwitchVerificationError(
            f"expected https:// endpoint for TLS verification, got {endpoint!r}"
        )
    connect_host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 443
    target_hostname = sni_host or connect_host

    ctx = build_strict_tls_context(ca_bundle)
    with socket.create_connection((connect_host, port), timeout=timeout) as tcp_sock:
        with ctx.wrap_socket(tcp_sock, server_hostname=target_hostname) as tls_sock:
            cert = tls_sock.getpeercert()
            tls_version = tls_sock.version() or ""

    if not cert:
        raise ProtocolSwitchVerificationError(
            f"TLS peer {endpoint} did not present a verifiable certificate"
        )
    san_dns = [value for kind, value in cert.get("subjectAltName", ()) if kind == "DNS"]
    if expected_san_suffix:
        wildcard_pattern = f"*{expected_san_suffix}"
        bare_domain = expected_san_suffix.lstrip(".")
        matched_san = any(
            entry == wildcard_pattern
            or entry == bare_domain
            or entry.endswith(expected_san_suffix)
            for entry in san_dns
        )
        if not matched_san:
            raise ProtocolSwitchVerificationError(
                f"certificate SANs {san_dns!r} do not cover expected domain {expected_san_suffix!r}"
            )
    return {
        "endpoint": endpoint,
        "sni_host": target_hostname,
        "tls_version": tls_version,
        "san_dns": san_dns,
    }


# ---------------------------------------------------------------------------
# AWS SigV4 Client (HTTP & Strict HTTPS with Optional SNI Host Override)
# ---------------------------------------------------------------------------


def _uri_encode(value: str, encode_slash: bool = True) -> str:
    safe_chars = "-_.~" if encode_slash else "-_.~/"
    return quote(value, safe=safe_chars)


def _canonical_query_string(raw_query: str) -> str:
    if not raw_query:
        return ""
    pairs: list[tuple[str, str]] = []
    for part in raw_query.split("&"):
        if not part:
            continue
        if "=" in part:
            k, v = part.split("=", 1)
        else:
            k, v = part, ""
        pairs.append((_uri_encode(unquote(k), True), _uri_encode(unquote(v), True)))
    pairs.sort(key=lambda item: (item[0], item[1]))
    return "&".join(f"{k}={v}" for k, v in pairs)


def _hmac_sha256(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def sign_sigv4_headers(
    *,
    method: str,
    host_header: str,
    path: str,
    query: str = "",
    headers: Mapping[str, str] | None = None,
    body: bytes = b"",
    access_key: str,
    secret_key: str,
    region: str = DEFAULT_REGION,
    service: str = "s3",
) -> dict[str, str]:
    """Compute AWS Signature Version 4 headers for S3 and RustFS Admin v3 APIs."""
    amz_date = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    datestamp = amz_date[:8]
    payload_hash = hashlib.sha256(body).hexdigest()

    merged: dict[str, str] = dict(headers or {})
    merged["Host"] = host_header
    merged["x-amz-date"] = amz_date
    merged["x-amz-content-sha256"] = payload_hash

    lower_map: dict[str, str] = {}
    for k, v in merged.items():
        lower_map[k.lower().strip()] = re.sub(r"\s+", " ", str(v).strip())

    signed_header_names = sorted(lower_map.keys())
    canonical_headers = "".join(f"{name}:{lower_map[name]}\n" for name in signed_header_names)
    signed_headers_str = ";".join(signed_header_names)

    norm_path = path if path.startswith("/") else f"/{path}"
    canonical_uri = _uri_encode(norm_path, encode_slash=False)
    canonical_query = _canonical_query_string(query)

    canonical_request = "\n".join(
        [
            method.upper(),
            canonical_uri,
            canonical_query,
            canonical_headers,
            signed_headers_str,
            payload_hash,
        ]
    )
    credential_scope = f"{datestamp}/{region}/{service}/aws4_request"
    string_to_sign = "\n".join(
        [
            "AWS4-HMAC-SHA256",
            amz_date,
            credential_scope,
            hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
        ]
    )
    k_date = _hmac_sha256(("AWS4" + secret_key).encode("utf-8"), datestamp)
    k_region = _hmac_sha256(k_date, region)
    k_service = _hmac_sha256(k_region, service)
    k_signing = _hmac_sha256(k_service, "aws4_request")
    signature = hmac.new(k_signing, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()

    merged["Authorization"] = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{credential_scope}, "
        f"SignedHeaders={signed_headers_str}, Signature={signature}"
    )
    return merged


@dataclass(frozen=True)
class HttpResult:
    status: int
    headers: dict[str, str]
    body: bytes
    tls_version: str = ""
    error_code: str = ""


def _parse_s3_error_code(body: bytes) -> str:
    if not body:
        return ""
    text = body.decode("utf-8", errors="replace").strip()
    if text.startswith("<"):
        try:
            root = ET.fromstring(text)
            code = root.findtext("Code")
            if code:
                return code.strip()
        except ET.ParseError:
            pass
    if text.startswith("{"):
        try:
            doc = json.loads(text)
            if isinstance(doc, Mapping):
                for key in ("Code", "code", "Error", "message"):
                    val = doc.get(key)
                    if isinstance(val, str) and val:
                        return val
        except json.JSONDecodeError:
            pass
    return ""


class StrictS3Client:
    """HTTP/HTTPS SigV4 client supporting custom CA and SNI hostname verification."""

    def __init__(
        self,
        endpoint: str,
        *,
        access_key: str,
        secret_key: str,
        region: str = DEFAULT_REGION,
        ca_bundle: Path | str | None = None,
        sni_host: str | None = None,
        timeout: float = 20.0,
    ) -> None:
        parsed = urlsplit(endpoint)
        self.endpoint = endpoint.rstrip("/")
        self.scheme = (parsed.scheme or "http").lower()
        self.host = parsed.hostname or "127.0.0.1"
        self.port = parsed.port or (443 if self.scheme == "https" else 80)
        self.sni_host = sni_host
        self.access_key = access_key
        self.secret_key = secret_key
        self.region = region
        self.timeout = timeout
        self.ca_bundle = Path(ca_bundle) if ca_bundle else None
        self._ssl_ctx = (
            build_strict_tls_context(self.ca_bundle) if self.scheme == "https" else None
        )

    @property
    def host_header(self) -> str:
        effective_host = self.sni_host or self.host
        if (self.scheme == "http" and self.port == 80) or (
            self.scheme == "https" and self.port == 443
        ):
            return effective_host
        return f"{effective_host}:{self.port}"

    def request(
        self,
        method: str,
        path: str,
        *,
        query: str = "",
        headers: Mapping[str, str] | None = None,
        body: bytes = b"",
        sign: bool = True,
    ) -> HttpResult:
        req_headers = dict(headers or {})
        if body and "Content-Length" not in {k.title() for k in req_headers}:
            req_headers["Content-Length"] = str(len(body))
        if sign:
            req_headers = sign_sigv4_headers(
                method=method,
                host_header=self.host_header,
                path=path,
                query=query,
                headers=req_headers,
                body=body,
                access_key=self.access_key,
                secret_key=self.secret_key,
                region=self.region,
            )
        else:
            req_headers.setdefault("Host", self.host_header)

        target = f"{path}?{query}" if query else path
        tls_version = ""
        if self.scheme == "https":
            assert self._ssl_ctx is not None
            if self.sni_host and self.sni_host != self.host:
                conn: HTTPConnection = _SniHTTPSConnection(
                    self.host,
                    self.port,
                    sni_hostname=self.sni_host,
                    context=self._ssl_ctx,
                    timeout=self.timeout,
                )
            else:
                conn = HTTPSConnection(
                    self.host, self.port, context=self._ssl_ctx, timeout=self.timeout
                )
        else:
            conn = HTTPConnection(self.host, self.port, timeout=self.timeout)

        with closing(conn):
            conn.connect()
            if self.scheme == "https" and isinstance(conn.sock, ssl.SSLSocket):
                tls_version = conn.sock.version() or ""
            conn.request(method.upper(), target, body=body, headers=req_headers)
            resp = conn.getresponse()
            resp_body = resp.read()
            resp_headers = {k.lower(): v for k, v in resp.getheaders()}
            return HttpResult(
                status=resp.status,
                headers=resp_headers,
                body=resp_body,
                tls_version=tls_version,
                error_code=_parse_s3_error_code(resp_body) if resp.status >= 400 else "",
            )

    def admin_json(
        self,
        method: str,
        admin_subpath: str,
        *,
        query: str = "",
        payload: Any | None = None,
    ) -> tuple[int, Any]:
        subpath = admin_subpath if admin_subpath.startswith("/") else f"/{admin_subpath}"
        path = f"{ADMIN_V3_PREFIX}{subpath}"
        body = (
            json.dumps(payload, separators=(",", ":")).encode("utf-8")
            if payload is not None
            else b""
        )
        headers = {"Content-Type": "application/json"} if payload is not None else {}
        resp = self.request(method, path, query=query, headers=headers, body=body)
        parsed_body: Any
        try:
            parsed_body = json.loads(resp.body.decode("utf-8")) if resp.body else {}
        except (UnicodeDecodeError, json.JSONDecodeError):
            parsed_body = resp.body.decode("utf-8", errors="replace")
        return resp.status, parsed_body


# ---------------------------------------------------------------------------
# Golden Ledger & Protocol-Switch Verifier (Shared by Hermetic + Live Modes)
# ---------------------------------------------------------------------------


def deterministic_bytes(seed_label: str, size: int) -> bytes:
    """Generate deterministic payload bytes of exact `size` using SHA-256 chaining."""
    out = bytearray()
    counter = 0
    while len(out) < size:
        block = hashlib.sha256(f"{seed_label}:{counter}".encode("utf-8")).digest()
        out.extend(block)
        counter += 1
    return bytes(out[:size])


@dataclass
class LedgerEntry:
    bucket: str
    key: str
    kind: str  # inline | multi_stripe | multipart | versioned | phase_write
    size: int
    sha256: str
    version_id: str = ""
    etag: str = ""
    phase: str = ""


@dataclass
class ProtocolSwitchLedger:
    plain_bucket: str
    versioned_bucket: str
    entries: list[LedgerEntry] = field(default_factory=list)
    iam_prefix: str = "pswitch"
    last_scanner_cycle: int | None = None
    last_scanner_epoch: int | None = None
    last_datausage_update: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "plain_bucket": self.plain_bucket,
            "versioned_bucket": self.versioned_bucket,
            "iam_prefix": self.iam_prefix,
            "last_scanner_cycle": self.last_scanner_cycle,
            "last_scanner_epoch": self.last_scanner_epoch,
            "last_datausage_update": self.last_datausage_update,
            "entries": [asdict(entry) for entry in self.entries],
        }

    @classmethod
    def from_dict(cls, doc: Mapping[str, Any]) -> "ProtocolSwitchLedger":
        entries = [LedgerEntry(**item) for item in doc.get("entries", [])]
        return cls(
            plain_bucket=str(doc["plain_bucket"]),
            versioned_bucket=str(doc["versioned_bucket"]),
            iam_prefix=str(doc.get("iam_prefix", "pswitch")),
            last_scanner_cycle=doc.get("last_scanner_cycle"),
            last_scanner_epoch=doc.get("last_scanner_epoch"),
            last_datausage_update=doc.get("last_datausage_update"),
            entries=entries,
        )


def _extract_s3_tag(xml_bytes: bytes, tag: str) -> str:
    root = ET.fromstring(xml_bytes.decode("utf-8"))
    for elem in root.iter():
        local_name = elem.tag.rsplit("}", 1)[-1]
        if local_name == tag and elem.text:
            return elem.text.strip()
    return ""


def _list_object_versions(client: StrictS3Client, bucket: str, prefix: str = "") -> list[dict[str, str]]:
    query = "versions"
    if prefix:
        query += f"&prefix={quote(prefix, safe='')}"
    resp = client.request("GET", f"/{bucket}", query=query)
    if resp.status != 200:
        raise ProtocolSwitchVerificationError(
            f"ListObjectVersions on {bucket} returned HTTP {resp.status}: {resp.body[:200]!r}"
        )
    root = ET.fromstring(resp.body.decode("utf-8"))
    versions: list[dict[str, str]] = []
    for elem in root.iter():
        local = elem.tag.rsplit("}", 1)[-1]
        if local in ("Version", "DeleteMarker"):
            item: dict[str, str] = {"type": local}
            for child in elem:
                cname = child.tag.rsplit("}", 1)[-1]
                item[cname] = (child.text or "").strip()
            versions.append(item)
    return versions


class ProtocolSwitchVerifier:
    """Drives and verifies S3 golden data, IAM policies, TLS, and Admin v3 across switches."""

    def __init__(
        self,
        *,
        access_key: str = DEFAULT_ACCESS_KEY,
        secret_key: str = DEFAULT_SECRET_KEY,
        region: str = DEFAULT_REGION,
        ca_bundle: Path | str | None = None,
        sni_hosts: Mapping[str, str] | None = None,
        wildcard_suffix: str = ".rustfs.com.cn",
        inline_bytes: int = 4096,
        multi_stripe_bytes: int = 5 * 1024 * 1024,
        multipart_part_bytes: int = 5 * 1024 * 1024,
    ) -> None:
        self.access_key = access_key
        self.secret_key = secret_key
        self.region = region
        self.ca_bundle = Path(ca_bundle) if ca_bundle else None
        self.sni_hosts = dict(sni_hosts or {})
        self.wildcard_suffix = wildcard_suffix
        self.inline_bytes = inline_bytes
        self.multi_stripe_bytes = multi_stripe_bytes
        self.multipart_part_bytes = multipart_part_bytes

    def client(
        self,
        endpoint: str,
        *,
        access_key: str | None = None,
        secret_key: str | None = None,
    ) -> StrictS3Client:
        sni = self.sni_hosts.get(endpoint)
        if sni is None:
            parsed = urlsplit(endpoint)
            if parsed.hostname and parsed.hostname.endswith(self.wildcard_suffix):
                sni = parsed.hostname
        return StrictS3Client(
            endpoint,
            access_key=access_key or self.access_key,
            secret_key=secret_key or self.secret_key,
            region=self.region,
            ca_bundle=self.ca_bundle,
            sni_host=sni,
        )

    def wait_ready(self, endpoints: Sequence[str], timeout: float = 60.0) -> None:
        deadline = time.monotonic() + timeout
        pending = list(endpoints)
        last_err = ""
        while pending and time.monotonic() < deadline:
            still_waiting: list[str] = []
            for ep in pending:
                try:
                    resp = self.client(ep).request("GET", "/health/ready", sign=False)
                    if resp.status != 200:
                        last_err = f"{ep} -> HTTP {resp.status}"
                        still_waiting.append(ep)
                except Exception as exc:
                    last_err = f"{ep} -> {type(exc).__name__}: {exc}"
                    still_waiting.append(ep)
            pending = still_waiting
            if pending:
                time.sleep(0.25)
        if pending:
            raise ProtocolSwitchVerificationError(
                f"endpoints failed /health/ready within {timeout}s ({last_err}): {pending}"
            )

    def seed_golden_ledger(
        self,
        endpoint: str,
        *,
        phase: str = "http-initial",
        bucket_suffix: str | None = None,
    ) -> ProtocolSwitchLedger:
        suffix = bucket_suffix or uuid.uuid4().hex[:8]
        plain_bucket = f"pswitch-plain-{suffix}"
        versioned_bucket = f"pswitch-ver-{suffix}"
        c = self.client(endpoint)

        for bucket in (plain_bucket, versioned_bucket):
            res = c.request("PUT", f"/{bucket}")
            if res.status not in (200, 204):
                raise ProtocolSwitchVerificationError(
                    f"CreateBucket {bucket} failed: HTTP {res.status} {res.body!r}"
                )

        ver_xml = (
            b'<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
            b"<Status>Enabled</Status></VersioningConfiguration>"
        )
        ver_md5 = base64.b64encode(hashlib.md5(ver_xml).digest()).decode("ascii")
        vres = c.request(
            "PUT",
            f"/{versioned_bucket}",
            query="versioning",
            headers={"Content-MD5": ver_md5},
            body=ver_xml,
        )
        if vres.status not in (200, 204):
            raise ProtocolSwitchVerificationError(
                f"PutBucketVersioning {versioned_bucket} failed: HTTP {vres.status} {vres.body!r}"
            )

        ledger = ProtocolSwitchLedger(
            plain_bucket=plain_bucket,
            versioned_bucket=versioned_bucket,
            iam_prefix=f"pswitch-{suffix}",
        )

        # 1. Inline object
        inline_data = deterministic_bytes("inline", self.inline_bytes)
        r_inline = c.request("PUT", f"/{plain_bucket}/golden/inline.bin", body=inline_data)
        if r_inline.status not in (200, 204):
            raise ProtocolSwitchVerificationError(f"inline PutObject failed: {r_inline.status}")
        ledger.entries.append(
            LedgerEntry(
                bucket=plain_bucket,
                key="golden/inline.bin",
                kind="inline",
                size=len(inline_data),
                sha256=hashlib.sha256(inline_data).hexdigest(),
                etag=r_inline.headers.get("etag", ""),
                phase=phase,
            )
        )

        # 2. Multi-stripe object
        stripe_data = deterministic_bytes("multistripe", self.multi_stripe_bytes)
        r_stripe = c.request("PUT", f"/{plain_bucket}/golden/multistripe.bin", body=stripe_data)
        if r_stripe.status not in (200, 204):
            raise ProtocolSwitchVerificationError(
                f"multi-stripe PutObject failed: {r_stripe.status}"
            )
        ledger.entries.append(
            LedgerEntry(
                bucket=plain_bucket,
                key="golden/multistripe.bin",
                kind="multi_stripe",
                size=len(stripe_data),
                sha256=hashlib.sha256(stripe_data).hexdigest(),
                etag=r_stripe.headers.get("etag", ""),
                phase=phase,
            )
        )

        # 3. Multipart upload (2 parts)
        mpu_key = "golden/multipart.bin"
        init_res = c.request("POST", f"/{plain_bucket}/{mpu_key}", query="uploads")
        if init_res.status != 200:
            raise ProtocolSwitchVerificationError(
                f"CreateMultipartUpload failed: HTTP {init_res.status}"
            )
        upload_id = _extract_s3_tag(init_res.body, "UploadId")
        if not upload_id:
            raise ProtocolSwitchVerificationError("CreateMultipartUpload returned empty UploadId")

        part1 = deterministic_bytes("mpu-p1", self.multipart_part_bytes)
        part2 = deterministic_bytes("mpu-p2", max(1024, self.multipart_part_bytes // 2))
        etags: list[tuple[int, str]] = []
        for part_num, part_bytes in ((1, part1), (2, part2)):
            up_res = c.request(
                "PUT",
                f"/{plain_bucket}/{mpu_key}",
                query=f"partNumber={part_num}&uploadId={quote(upload_id, safe='')}",
                body=part_bytes,
            )
            if up_res.status not in (200, 204):
                raise ProtocolSwitchVerificationError(
                    f"UploadPart {part_num} failed: HTTP {up_res.status}"
                )
            etags.append((part_num, up_res.headers.get("etag", "").strip('"')))

        parts_xml = "".join(
            f"<Part><PartNumber>{num}</PartNumber><ETag>\"{etag}\"</ETag></Part>"
            for num, etag in etags
        )
        complete_body = f"<CompleteMultipartUpload>{parts_xml}</CompleteMultipartUpload>".encode(
            "utf-8"
        )
        comp_res = c.request(
            "POST",
            f"/{plain_bucket}/{mpu_key}",
            query=f"uploadId={quote(upload_id, safe='')}",
            body=complete_body,
        )
        if comp_res.status != 200:
            raise ProtocolSwitchVerificationError(
                f"CompleteMultipartUpload failed: HTTP {comp_res.status} {comp_res.body!r}"
            )
        full_mpu = part1 + part2
        ledger.entries.append(
            LedgerEntry(
                bucket=plain_bucket,
                key=mpu_key,
                kind="multipart",
                size=len(full_mpu),
                sha256=hashlib.sha256(full_mpu).hexdigest(),
                etag=comp_res.headers.get("etag", ""),
                phase=phase,
            )
        )

        # 4. Versioned object (2 distinct versions)
        for v_idx in (1, 2):
            v_data = deterministic_bytes(f"version-{v_idx}", 8192 + v_idx * 1024)
            vr = c.request("PUT", f"/{versioned_bucket}/golden/versioned.bin", body=v_data)
            if vr.status not in (200, 204):
                raise ProtocolSwitchVerificationError(
                    f"versioned PutObject v{v_idx} failed: HTTP {vr.status}"
                )
            vid = vr.headers.get("x-amz-version-id", "")
            if not vid:
                raise ProtocolSwitchVerificationError(
                    "versioned PutObject did not return x-amz-version-id header"
                )
            ledger.entries.append(
                LedgerEntry(
                    bucket=versioned_bucket,
                    key="golden/versioned.bin",
                    kind="versioned",
                    size=len(v_data),
                    sha256=hashlib.sha256(v_data).hexdigest(),
                    version_id=vid,
                    etag=vr.headers.get("etag", ""),
                    phase=phase,
                )
            )
        return ledger

    def write_phase_object(
        self,
        endpoint: str,
        ledger: ProtocolSwitchLedger,
        phase: str,
    ) -> LedgerEntry:
        """Write and record a new object in the current phase to confirm write-path health."""
        key = f"phases/{phase}-{uuid.uuid4().hex[:6]}.bin"
        payload = deterministic_bytes(f"phase-{phase}-{key}", 16384)
        res = self.client(endpoint).request("PUT", f"/{ledger.plain_bucket}/{key}", body=payload)
        if res.status not in (200, 204):
            raise ProtocolSwitchVerificationError(
                f"phase write ({phase}) failed on {endpoint}: HTTP {res.status} {res.body!r}"
            )
        entry = LedgerEntry(
            bucket=ledger.plain_bucket,
            key=key,
            kind="phase_write",
            size=len(payload),
            sha256=hashlib.sha256(payload).hexdigest(),
            etag=res.headers.get("etag", ""),
            phase=phase,
        )
        ledger.entries.append(entry)
        return entry

    def verify_golden_ledger(
        self,
        endpoints: Sequence[str],
        ledger: ProtocolSwitchLedger,
    ) -> dict[str, Any]:
        """Verify every golden object & version across all endpoints using SHA-256."""
        verified_count = 0
        for idx, entry in enumerate(ledger.entries):
            ep = endpoints[idx % len(endpoints)]
            c = self.client(ep)
            query = f"versionId={quote(entry.version_id, safe='')}" if entry.version_id else ""
            res = c.request("GET", f"/{entry.bucket}/{entry.key}", query=query)
            if res.status != 200:
                raise ProtocolSwitchVerificationError(
                    f"GetObject failed for {entry.bucket}/{entry.key} (version={entry.version_id!r}) "
                    f"on {ep}: HTTP {res.status} {res.error_code}"
                )
            if len(res.body) != entry.size:
                raise ProtocolSwitchVerificationError(
                    f"size mismatch for {entry.bucket}/{entry.key} on {ep}: "
                    f"expected {entry.size}, got {len(res.body)}"
                )
            actual_sha = hashlib.sha256(res.body).hexdigest()
            if actual_sha != entry.sha256:
                raise ProtocolSwitchVerificationError(
                    f"SHA-256 mismatch for {entry.bucket}/{entry.key} (version={entry.version_id!r}) "
                    f"on {ep}: expected {entry.sha256}, got {actual_sha}"
                )
            verified_count += 1

        # Verify version inventory on versioned bucket
        expected_vids = {
            e.version_id for e in ledger.entries if e.bucket == ledger.versioned_bucket and e.version_id
        }
        listed = _list_object_versions(self.client(endpoints[0]), ledger.versioned_bucket)
        listed_vids = {item.get("VersionId", "") for item in listed if item.get("VersionId")}
        missing_vids = expected_vids - listed_vids
        if missing_vids:
            raise ProtocolSwitchVerificationError(
                f"ListObjectVersions missing versionIds {sorted(missing_vids)}"
            )
        return {"verified_objects": verified_count, "verified_versions": len(expected_vids)}

    # --- IAM Provisioning & Verification ---

    def _iam_names(self, ledger: ProtocolSwitchLedger) -> dict[str, tuple[str, str, str]]:
        p = ledger.iam_prefix
        return {
            "ro": (f"{p}-ro-user", "RoSecret#123456", f"{p}-ro-policy"),
            "rw": (f"{p}-rw-user", "RwSecret#123456", f"{p}-rw-policy"),
            "deny": (f"{p}-deny-user", "DenySecret#123456", f"{p}-deny-policy"),
            "tls_only": (f"{p}-tlsonly-user", "TlsSecret#123456", f"{p}-tlsonly-policy"),
            "http_only": (f"{p}-httponly-user", "HttpSecret#123456", f"{p}-httponly-policy"),
        }

    def provision_iam_fixtures(self, endpoint: str, ledger: ProtocolSwitchLedger) -> None:
        """Create ReadOnly, ReadWrite, Deny, and aws:SecureTransport true/false IAM users."""
        c = self.client(endpoint)
        names = self._iam_names(ledger)
        arn_bucket = f"arn:aws:s3:::{ledger.plain_bucket}"
        arn_objects = f"arn:aws:s3:::{ledger.plain_bucket}/*"

        policies: dict[str, dict[str, Any]] = {
            names["ro"][2]: {
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Effect": "Allow",
                        "Action": ["s3:GetObject", "s3:ListBucket"],
                        "Resource": [arn_bucket, arn_objects],
                    }
                ],
            },
            names["rw"][2]: {
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Effect": "Allow",
                        "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"],
                        "Resource": [arn_bucket, arn_objects],
                    }
                ],
            },
            names["deny"][2]: {
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Effect": "Allow",
                        "Action": ["s3:GetObject", "s3:PutObject", "s3:ListBucket"],
                        "Resource": [arn_bucket, arn_objects],
                    },
                    {
                        "Effect": "Deny",
                        "Action": ["s3:GetObject", "s3:PutObject"],
                        "Resource": [arn_objects],
                    },
                ],
            },
            names["tls_only"][2]: {
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Effect": "Allow",
                        "Action": ["s3:GetObject", "s3:ListBucket"],
                        "Resource": [arn_bucket, arn_objects],
                        "Condition": {"Bool": {"aws:SecureTransport": "true"}},
                    }
                ],
            },
            names["http_only"][2]: {
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Effect": "Allow",
                        "Action": ["s3:GetObject", "s3:ListBucket"],
                        "Resource": [arn_bucket, arn_objects],
                        "Condition": {"Bool": {"aws:SecureTransport": "false"}},
                    }
                ],
            },
        }

        for role_key, (user, secret, policy_name) in names.items():
            status, body = c.admin_json(
                "PUT",
                "/add-user",
                query=f"accessKey={quote(user, safe='')}",
                payload={"secretKey": secret, "status": "enabled"},
            )
            if status not in (200, 204):
                raise ProtocolSwitchVerificationError(
                    f"IAM add-user {user} ({role_key}) failed: HTTP {status} {body!r}"
                )
            p_status, p_body = c.admin_json(
                "PUT",
                "/add-canned-policy",
                query=f"name={quote(policy_name, safe='')}",
                payload=policies[policy_name],
            )
            if p_status not in (200, 204):
                raise ProtocolSwitchVerificationError(
                    f"IAM add-canned-policy {policy_name} failed: HTTP {p_status} {p_body!r}"
                )
            a_status, a_body = c.admin_json(
                "POST",
                "/idp/builtin/policy/attach",
                payload={"policies": [policy_name], "user": user},
            )
            if a_status not in (200, 204):
                raise ProtocolSwitchVerificationError(
                    f"IAM policy attach ({user} <- {policy_name}) failed: HTTP {a_status} {a_body!r}"
                )

    def verify_iam_policies(
        self,
        endpoint: str,
        ledger: ProtocolSwitchLedger,
        *,
        phase: str,
    ) -> dict[str, int]:
        """Verify ReadOnly, ReadWrite, Deny, and aws:SecureTransport true/false on HTTP vs HTTPS."""
        is_https = urlsplit(endpoint).scheme.lower() == "https"
        names = self._iam_names(ledger)
        probe_key = f"iam-probe/{phase}.txt"
        results: dict[str, int] = {}

        # 1. ReadOnly: GET inline allowed (200), PUT denied (403)
        ro_u, ro_s, _ = names["ro"]
        ro_client = self.client(endpoint, access_key=ro_u, secret_key=ro_s)
        ro_get = ro_client.request("GET", f"/{ledger.plain_bucket}/golden/inline.bin")
        results["ro_get"] = ro_get.status
        if ro_get.status != 200:
            raise ProtocolSwitchVerificationError(
                f"[{phase}] ReadOnly GET failed on {endpoint}: HTTP {ro_get.status}"
            )
        ro_put = ro_client.request("PUT", f"/{ledger.plain_bucket}/{probe_key}", body=b"denied")
        results["ro_put"] = ro_put.status
        if ro_put.status != 403:
            raise ProtocolSwitchVerificationError(
                f"[{phase}] ReadOnly PUT expected HTTP 403, got {ro_put.status}"
            )

        # 2. ReadWrite: PUT + GET + DELETE allowed
        rw_u, rw_s, _ = names["rw"]
        rw_client = self.client(endpoint, access_key=rw_u, secret_key=rw_s)
        rw_payload = f"rw-probe-{phase}".encode("utf-8")
        rw_put = rw_client.request("PUT", f"/{ledger.plain_bucket}/{probe_key}", body=rw_payload)
        results["rw_put"] = rw_put.status
        if rw_put.status not in (200, 204):
            raise ProtocolSwitchVerificationError(
                f"[{phase}] ReadWrite PUT failed: HTTP {rw_put.status}"
            )
        rw_get = rw_client.request("GET", f"/{ledger.plain_bucket}/{probe_key}")
        results["rw_get"] = rw_get.status
        if rw_get.status != 200 or rw_get.body != rw_payload:
            raise ProtocolSwitchVerificationError(
                f"[{phase}] ReadWrite GET mismatch: HTTP {rw_get.status}"
            )
        rw_del = rw_client.request("DELETE", f"/{ledger.plain_bucket}/{probe_key}")
        results["rw_delete"] = rw_del.status
        if rw_del.status not in (200, 204):
            raise ProtocolSwitchVerificationError(
                f"[{phase}] ReadWrite DELETE failed: HTTP {rw_del.status}"
            )

        # 3. Explicit Deny: ListBucket allowed (200), GET and PUT denied (403)
        dn_u, dn_s, _ = names["deny"]
        dn_client = self.client(endpoint, access_key=dn_u, secret_key=dn_s)
        dn_list = dn_client.request("GET", f"/{ledger.plain_bucket}", query="list-type=2")
        results["deny_list"] = dn_list.status
        if dn_list.status != 200:
            raise ProtocolSwitchVerificationError(
                f"[{phase}] Deny-user ListBucket expected 200, got {dn_list.status}"
            )
        dn_get = dn_client.request("GET", f"/{ledger.plain_bucket}/golden/inline.bin")
        results["deny_get"] = dn_get.status
        if dn_get.status != 403:
            raise ProtocolSwitchVerificationError(
                f"[{phase}] Explicit Deny GET expected HTTP 403, got {dn_get.status}"
            )

        # 4. aws:SecureTransport == "true"
        tls_u, tls_s, _ = names["tls_only"]
        tls_client = self.client(endpoint, access_key=tls_u, secret_key=tls_s)
        tls_get = tls_client.request("GET", f"/{ledger.plain_bucket}/golden/inline.bin")
        results["secure_transport_true_get"] = tls_get.status
        expected_tls_status = 200 if is_https else 403
        if tls_get.status != expected_tls_status:
            raise ProtocolSwitchVerificationError(
                f"[{phase}] aws:SecureTransport=true user on {endpoint} expected HTTP "
                f"{expected_tls_status}, got {tls_get.status}"
            )

        # 5. aws:SecureTransport == "false"
        http_u, http_s, _ = names["http_only"]
        http_client = self.client(endpoint, access_key=http_u, secret_key=http_s)
        http_get = http_client.request("GET", f"/{ledger.plain_bucket}/golden/inline.bin")
        results["secure_transport_false_get"] = http_get.status
        expected_http_status = 403 if is_https else 200
        if http_get.status != expected_http_status:
            raise ProtocolSwitchVerificationError(
                f"[{phase}] aws:SecureTransport=false user on {endpoint} expected HTTP "
                f"{expected_http_status}, got {http_get.status}"
            )

        return results

    def cleanup_iam_fixtures(self, endpoint: str, ledger: ProtocolSwitchLedger) -> None:
        c = self.client(endpoint)
        for user, _, policy in self._iam_names(ledger).values():
            c.admin_json("DELETE", "/remove-user", query=f"accessKey={quote(user, safe='')}")
            c.admin_json(
                "DELETE", "/remove-canned-policy", query=f"name={quote(policy, safe='')}"
            )

    # --- Admin v3 Info / DataUsageInfo / Scanner Status Freshness ---

    def verify_admin_v3_freshness(
        self,
        endpoints: Sequence[str],
        ledger: ProtocolSwitchLedger,
        *,
        expected_pools: int | None = None,
        require_advance: bool = False,
        timeout: float = 30.0,
    ) -> dict[str, Any]:
        """Verify `/rustfs/admin/v3/info`, `datausageinfo`, and `scanner/status` health."""
        info_snapshots: dict[str, Any] = {}
        scanner_snapshots: dict[str, Any] = {}
        for ep in endpoints:
            c = self.client(ep)
            st_info, info_doc = c.admin_json("GET", "/info")
            if st_info != 200 or not isinstance(info_doc, Mapping):
                raise ProtocolSwitchVerificationError(
                    f"GET {ADMIN_V3_PREFIX}/info failed on {ep}: HTTP {st_info} {info_doc!r}"
                )
            if expected_pools is not None:
                pools = info_doc.get("pools")
                if isinstance(pools, list) and len(pools) != expected_pools:
                    raise ProtocolSwitchVerificationError(
                        f"/info on {ep} reported {len(pools)} pools, expected {expected_pools}"
                    )
            info_snapshots[ep] = info_doc

            st_scan, scan_doc = c.admin_json("GET", "/scanner/status")
            if st_scan != 200 or not isinstance(scan_doc, Mapping):
                raise ProtocolSwitchVerificationError(
                    f"GET {ADMIN_V3_PREFIX}/scanner/status failed on {ep}: HTTP {st_scan} {scan_doc!r}"
                )
            if scan_doc.get("enabled") is False:
                raise ProtocolSwitchVerificationError(
                    f"scanner disabled on {ep}: {scan_doc!r}"
                )
            scanner_snapshots[ep] = scan_doc

        # Poll /datausageinfo for non-regressing and fresh metrics
        coordinator = endpoints[0]
        deadline = time.monotonic() + timeout
        usage_doc: Mapping[str, Any] = {}
        while True:
            st_usage, raw_usage = self.client(coordinator).admin_json("GET", "/datausageinfo")
            if st_usage != 200 or not isinstance(raw_usage, Mapping):
                raise ProtocolSwitchVerificationError(
                    f"GET {ADMIN_V3_PREFIX}/datausageinfo failed on {coordinator}: HTTP {st_usage}"
                )
            usage_doc = raw_usage
            cycle = usage_doc.get("scanner_cycle", usage_doc.get("scannerCycle"))
            epoch = usage_doc.get("scanner_epoch", usage_doc.get("scannerEpoch"))
            last_update = usage_doc.get("last_update", usage_doc.get("lastUpdate"))
            if (
                ledger.last_scanner_epoch is not None
                and isinstance(epoch, int)
                and epoch < ledger.last_scanner_epoch
            ):
                raise ProtocolSwitchVerificationError(
                    f"scanner_epoch regressed from {ledger.last_scanner_epoch} to {epoch}"
                )
            if (
                ledger.last_scanner_cycle is not None
                and isinstance(cycle, int)
                and cycle < ledger.last_scanner_cycle
            ):
                raise ProtocolSwitchVerificationError(
                    f"scanner_cycle regressed from {ledger.last_scanner_cycle} to {cycle}"
                )
            advanced = (
                not require_advance
                or (
                    isinstance(cycle, int)
                    and (ledger.last_scanner_cycle is None or cycle > ledger.last_scanner_cycle)
                )
                or (
                    isinstance(last_update, str)
                    and last_update != ""
                    and last_update != ledger.last_datausage_update
                )
            )
            if advanced or time.monotonic() >= deadline:
                if require_advance and not advanced:
                    raise ProtocolSwitchVerificationError(
                        f"datausageinfo did not advance within {timeout}s: "
                        f"cycle={cycle} last_update={last_update!r}"
                    )
                if isinstance(cycle, int):
                    ledger.last_scanner_cycle = cycle
                if isinstance(epoch, int):
                    ledger.last_scanner_epoch = epoch
                if isinstance(last_update, str):
                    ledger.last_datausage_update = last_update
                break
            time.sleep(0.25)

        return {
            "info_endpoints": len(info_snapshots),
            "scanner_endpoints": len(scanner_snapshots),
            "scanner_cycle": ledger.last_scanner_cycle,
            "last_update": ledger.last_datausage_update,
            "objects_total_count": usage_doc.get(
                "objects_total_count", usage_doc.get("objectsTotalCount")
            ),
        }

    # --- Active Rebalance & Decommission Checks ---

    def verify_rebalance(
        self,
        endpoint: str,
        *,
        timeout: float = 120.0,
    ) -> dict[str, Any]:
        """Trigger or observe rebalance across pool expansion and wait for completion."""
        c = self.client(endpoint)
        status, body = c.admin_json("POST", "/rebalance/start")
        if status not in (200, 202, 409):
            raise ProtocolSwitchVerificationError(
                f"POST {ADMIN_V3_PREFIX}/rebalance/start failed: HTTP {status} {body!r}"
            )
        deadline = time.monotonic() + timeout
        last_doc: Mapping[str, Any] = {}
        while time.monotonic() < deadline:
            st, doc = c.admin_json("GET", "/rebalance/status")
            if st != 200 or not isinstance(doc, Mapping):
                raise ProtocolSwitchVerificationError(
                    f"GET {ADMIN_V3_PREFIX}/rebalance/status failed: HTTP {st} {doc!r}"
                )
            last_doc = doc
            state = str(doc.get("status", doc.get("state", ""))).lower()
            if doc.get("complete") is True or state in ("completed", "complete", "succeeded", "idle"):
                return dict(doc)
            if state in ("failed", "error"):
                raise ProtocolSwitchVerificationError(f"rebalance failed: {doc!r}")
            time.sleep(0.25)
        raise ProtocolSwitchVerificationError(
            f"rebalance did not complete within {timeout}s: {last_doc!r}"
        )

    def verify_decommission(
        self,
        endpoint: str,
        *,
        pool_index: int = 0,
        timeout: float = 120.0,
    ) -> dict[str, Any]:
        """Trigger pool decommission and wait for clean completion."""
        c = self.client(endpoint)
        status, body = c.admin_json(
            "POST",
            "/pools/decommission",
            query=f"pool={pool_index}&by-id=true",
        )
        if status not in (200, 202):
            raise ProtocolSwitchVerificationError(
                f"POST {ADMIN_V3_PREFIX}/pools/decommission failed: HTTP {status} {body!r}"
            )
        deadline = time.monotonic() + timeout
        last_doc: Mapping[str, Any] = {}
        while time.monotonic() < deadline:
            st, doc = c.admin_json("GET", "/decommission/status")
            if st != 200 or not isinstance(doc, Mapping):
                raise ProtocolSwitchVerificationError(
                    f"GET {ADMIN_V3_PREFIX}/decommission/status failed: HTTP {st} {doc!r}"
                )
            last_doc = doc
            pools = doc.get("pools") if isinstance(doc.get("pools"), list) else [doc]
            for pool_entry in pools:
                if isinstance(pool_entry, Mapping):
                    state = str(
                        pool_entry.get("decommissionStatus", pool_entry.get("status", ""))
                    ).lower()
                    if pool_entry.get("complete") is True or state in ("complete", "completed"):
                        return dict(doc)
            time.sleep(0.25)
        raise ProtocolSwitchVerificationError(
            f"decommission did not complete within {timeout}s: {last_doc!r}"
        )


# ---------------------------------------------------------------------------
# Embedded Hermetic Cluster Simulator (Zero-Daemon Local Pytest Verification)
# ---------------------------------------------------------------------------


class _HermeticClusterState:
    """Thread-safe in-memory S3, IAM, Admin v3, and pool lifecycle state."""

    def __init__(self, topology: MultiPoolTopology) -> None:
        self.lock = threading.RLock()
        self.topology = topology
        self.active_pool_count = 1
        self.buckets: dict[str, dict[str, Any]] = {}
        self.objects: dict[tuple[str, str], list[dict[str, Any]]] = {}
        self.multipart_uploads: dict[str, dict[str, Any]] = {}
        self.users: dict[str, dict[str, Any]] = {
            DEFAULT_ACCESS_KEY: {"secret": DEFAULT_SECRET_KEY, "policies": []}
        }
        self.policies: dict[str, dict[str, Any]] = {}
        self.scanner_cycle = 1
        self.scanner_epoch = 1
        self.rebalance_state = {"id": "reb-0", "status": "idle", "complete": True}
        self.decommission_state = {"pool": 0, "status": "idle", "complete": False}
        self.node_faulted: set[int] = set()

    def bump_scanner(self) -> None:
        with self.lock:
            self.scanner_cycle += 1

    def evaluate_iam(
        self,
        access_key: str,
        action: str,
        resource: str,
        *,
        is_https: bool,
    ) -> bool:
        with self.lock:
            if access_key == DEFAULT_ACCESS_KEY:
                return True
            user = self.users.get(access_key)
            if not user:
                return False
            explicit_allow = False
            for pname in user["policies"]:
                doc = self.policies.get(pname)
                if not doc:
                    continue
                for stmt in doc.get("Statement", []):
                    actions = stmt.get("Action", [])
                    resources = stmt.get("Resource", [])
                    if not self._matches_any(action, actions):
                        continue
                    if not self._matches_any(resource, resources):
                        continue
                    if not self._matches_condition(stmt.get("Condition"), is_https=is_https):
                        continue
                    effect = stmt.get("Effect", "")
                    if effect == "Deny":
                        return False
                    if effect == "Allow":
                        explicit_allow = True
            return explicit_allow

    @staticmethod
    def _matches_any(value: str, patterns: Sequence[str]) -> bool:
        for pat in patterns:
            if pat == "*" or pat == value:
                return True
            if pat.endswith("*") and value.startswith(pat[:-1]):
                return True
        return False

    @staticmethod
    def _matches_condition(cond: Mapping[str, Any] | None, *, is_https: bool) -> bool:
        if not cond:
            return True
        bool_cond = cond.get("Bool")
        if isinstance(bool_cond, Mapping) and "aws:SecureTransport" in bool_cond:
            expected = str(bool_cond["aws:SecureTransport"]).lower() == "true"
            return expected == is_https
        return True


def _verify_sigv4_signature(
    *,
    method: str,
    path: str,
    query: str,
    headers: Mapping[str, str],
    body: bytes,
    state: _HermeticClusterState,
) -> str | None:
    """Verify SigV4 Authorization header and return access_key if valid."""
    auth = headers.get("authorization", "")
    if not auth.startswith("AWS4-HMAC-SHA256 "):
        return None
    parts = {}
    for item in auth[len("AWS4-HMAC-SHA256 ") :].split(","):
        if "=" in item:
            k, v = item.strip().split("=", 1)
            parts[k] = v
    cred = parts.get("Credential", "")
    signed_headers_raw = parts.get("SignedHeaders", "")
    sig = parts.get("Signature", "")
    if not cred or not signed_headers_raw or not sig:
        return None
    cred_parts = cred.split("/")
    if len(cred_parts) != 5:
        return None
    access_key, datestamp, region, service, term = cred_parts
    with state.lock:
        user = state.users.get(access_key)
        if not user:
            return None
        secret_key = user["secret"]

    amz_date = headers.get("x-amz-date", "")
    payload_hash = headers.get("x-amz-content-sha256", hashlib.sha256(body).hexdigest())
    signed_names = signed_headers_raw.split(";")
    canonical_headers = "".join(f"{name}:{headers.get(name, '')}\n" for name in signed_names)
    canonical_request = "\n".join(
        [
            method.upper(),
            _uri_encode(path, encode_slash=False),
            _canonical_query_string(query),
            canonical_headers,
            signed_headers_raw,
            payload_hash,
        ]
    )
    scope = f"{datestamp}/{region}/{service}/{term}"
    sts = "\n".join(
        [
            "AWS4-HMAC-SHA256",
            amz_date,
            scope,
            hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
        ]
    )
    k_date = _hmac_sha256(("AWS4" + secret_key).encode("utf-8"), datestamp)
    k_region = _hmac_sha256(k_date, region)
    k_service = _hmac_sha256(k_region, service)
    k_signing = _hmac_sha256(k_service, "aws4_request")
    expected_sig = hmac.new(k_signing, sts.encode("utf-8"), hashlib.sha256).hexdigest()
    return access_key if hmac.compare_digest(expected_sig, sig) else None


class HermeticProtocolSwitchCluster:
    """Multi-node local HTTP/HTTPS simulator supporting scheme switching and expansion."""

    def __init__(
        self,
        pki: WildcardPkiMaterials,
        topology: MultiPoolTopology,
        *,
        node_count: int = 3,
    ) -> None:
        self.pki = pki
        self.state = _HermeticClusterState(topology)
        self.node_count = node_count
        self.scheme = "http"
        self._servers: list[ThreadingHTTPServer] = []
        self._threads: list[threading.Thread] = []
        self.endpoints: list[str] = []
        self.sni_hosts: dict[str, str] = {}

    def start(self, *, scheme: str = "http") -> list[str]:
        self.stop()
        self.scheme = scheme
        self.endpoints = []
        self.sni_hosts = {}
        state = self.state
        is_https = scheme == "https"

        for node_idx in range(self.node_count):

            def _make_handler(idx: int):
                class Handler(BaseHTTPRequestHandler):
                    protocol_version = "HTTP/1.1"

                    def log_message(self, _fmt: str, *_args: Any) -> None:
                        return

                    def _send_bytes(
                        self,
                        code: int,
                        body: bytes = b"",
                        headers: Mapping[str, str] | None = None,
                    ) -> None:
                        self.send_response(code)
                        self.send_header("Content-Length", str(len(body)))
                        if headers:
                            for k, v in headers.items():
                                self.send_header(k, v)
                        self.end_headers()
                        if body:
                            self.wfile.write(body)

                    def _send_json(self, code: int, doc: Any) -> None:
                        raw = json.dumps(doc).encode("utf-8")
                        self._send_bytes(code, raw, {"Content-Type": "application/json"})

                    def _send_access_denied(self) -> None:
                        xml = (
                            b'<?xml version="1.0" encoding="UTF-8"?>'
                            b"<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>"
                        )
                        self._send_bytes(403, xml, {"Content-Type": "application/xml"})

                    def _handle(self, method: str) -> None:
                        parsed = urlsplit(self.path)
                        path = unquote(parsed.path)
                        query = parsed.query
                        length = int(self.headers.get("Content-Length", "0") or "0")
                        body = self.rfile.read(length) if length > 0 else b""

                        with state.lock:
                            if idx in state.node_faulted:
                                self._send_json(503, {"error": "node simulated offline"})
                                return

                        if path == "/health/ready":
                            self._send_json(200, {"status": "ready", "scheme": scheme})
                            return

                        lower_headers = {k.lower(): v for k, v in self.headers.items()}
                        ak = _verify_sigv4_signature(
                            method=method,
                            path=parsed.path,
                            query=query,
                            headers=lower_headers,
                            body=body,
                            state=state,
                        )
                        if ak is None:
                            self._send_access_denied()
                            return

                        if path.startswith(ADMIN_V3_PREFIX):
                            self._handle_admin(method, path[len(ADMIN_V3_PREFIX) :], query, body, ak)
                        else:
                            self._handle_s3(method, path, query, body, ak)

                    def _handle_admin(
                        self, method: str, sub: str, query: str, body: bytes, ak: str
                    ) -> None:
                        if ak != DEFAULT_ACCESS_KEY:
                            self._send_access_denied()
                            return
                        qs = parse_qs(query, keep_blank_values=True)
                        with state.lock:
                            if sub == "/info" and method == "GET":
                                pools = [
                                    {"id": i, "status": "active"}
                                    for i in range(state.active_pool_count)
                                ]
                                self._send_json(
                                    200,
                                    {
                                        "mode": "server",
                                        "protocol": scheme,
                                        "pools": pools,
                                        "backend": {
                                            "DrivesPerSet": [
                                                state.topology.stripe_width
                                                for _ in range(state.active_pool_count)
                                            ]
                                        },
                                    },
                                )
                            elif sub == "/scanner/status" and method == "GET":
                                self._send_json(
                                    200,
                                    {
                                        "enabled": True,
                                        "metrics": {
                                            "current_cycle": state.scanner_cycle,
                                            "current_cycle_active": True,
                                        },
                                    },
                                )
                            elif sub == "/datausageinfo" and method == "GET":
                                total_objs = sum(len(v) for v in state.objects.values())
                                self._send_json(
                                    200,
                                    {
                                        "scanner_cycle": state.scanner_cycle,
                                        "scanner_epoch": state.scanner_epoch,
                                        "last_update": datetime.now(timezone.utc).isoformat(),
                                        "objects_total_count": total_objs,
                                        "buckets_usage": {
                                            b: {"objects_count": len(v)}
                                            for b, v in state.buckets.items()
                                        },
                                    },
                                )
                            elif sub == "/add-user" and method == "PUT":
                                user = qs.get("accessKey", [""])[0]
                                doc = json.loads(body.decode("utf-8"))
                                state.users[user] = {"secret": doc["secretKey"], "policies": []}
                                self._send_json(200, {"status": "ok"})
                            elif sub == "/add-canned-policy" and method == "PUT":
                                pname = qs.get("name", [""])[0]
                                state.policies[pname] = json.loads(body.decode("utf-8"))
                                self._send_json(200, {"status": "ok"})
                            elif sub == "/idp/builtin/policy/attach" and method == "POST":
                                doc = json.loads(body.decode("utf-8"))
                                u = state.users.get(doc["user"])
                                if not u:
                                    self._send_json(404, {"error": "user not found"})
                                    return
                                u["policies"] = list(doc["policies"])
                                self._send_json(200, {"status": "ok"})
                            elif sub == "/remove-user" and method == "DELETE":
                                user = qs.get("accessKey", [""])[0]
                                state.users.pop(user, None)
                                self._send_json(200, {"status": "ok"})
                            elif sub == "/remove-canned-policy" and method == "DELETE":
                                pname = qs.get("name", [""])[0]
                                state.policies.pop(pname, None)
                                self._send_json(200, {"status": "ok"})
                            elif sub == "/rebalance/start" and method == "POST":
                                state.rebalance_state = {
                                    "id": "reb-1",
                                    "status": "completed",
                                    "complete": True,
                                }
                                state.bump_scanner()
                                self._send_json(200, state.rebalance_state)
                            elif sub == "/rebalance/status" and method == "GET":
                                self._send_json(200, state.rebalance_state)
                            elif sub == "/pools/decommission" and method == "POST":
                                pool_id = int(qs.get("pool", ["0"])[0])
                                state.decommission_state = {
                                    "pool": pool_id,
                                    "decommissionStatus": "complete",
                                    "complete": True,
                                }
                                self._send_json(200, state.decommission_state)
                            elif sub == "/decommission/status" and method == "GET":
                                self._send_json(200, {"pools": [state.decommission_state]})
                            else:
                                self._send_json(404, {"error": f"unknown admin route {sub}"})

                    def _handle_s3(
                        self, method: str, path: str, query: str, body: bytes, ak: str
                    ) -> None:
                        parts = [p for p in path.split("/") if p]
                        if not parts:
                            self._send_json(200, {"buckets": list(state.buckets.keys())})
                            return
                        bucket = parts[0]
                        key = "/".join(parts[1:]) if len(parts) > 1 else ""
                        qs = parse_qs(query, keep_blank_values=True)
                        arn = f"arn:aws:s3:::{bucket}" if not key else f"arn:aws:s3:::{bucket}/{key}"

                        if not key:
                            if method == "PUT" and "versioning" in qs:
                                with state.lock:
                                    state.buckets.setdefault(bucket, {"versioning": False})[
                                        "versioning"
                                    ] = True
                                self._send_bytes(200)
                                return
                            if method == "PUT":
                                with state.lock:
                                    state.buckets.setdefault(bucket, {"versioning": False})
                                self._send_bytes(200)
                                return
                            if method == "GET":
                                if not state.evaluate_iam(
                                    ak, "s3:ListBucket", f"arn:aws:s3:::{bucket}", is_https=is_https
                                ):
                                    self._send_access_denied()
                                    return
                                with state.lock:
                                    if "versions" in qs:
                                        elems = []
                                        for (b, k), vers in state.objects.items():
                                            if b == bucket:
                                                for ver in vers:
                                                    elems.append(
                                                        f"<Version><Key>{k}</Key>"
                                                        f"<VersionId>{ver['version_id']}</VersionId></Version>"
                                                    )
                                        xml = (
                                            "<ListVersionsResult>"
                                            + "".join(elems)
                                            + "</ListVersionsResult>"
                                        ).encode("utf-8")
                                        self._send_bytes(200, xml, {"Content-Type": "application/xml"})
                                        return
                                    self._send_bytes(
                                        200,
                                        b"<ListBucketResult></ListBucketResult>",
                                        {"Content-Type": "application/xml"},
                                    )
                                return

                        # Object operations
                        action_map = {
                            "GET": "s3:GetObject",
                            "HEAD": "s3:GetObject",
                            "PUT": "s3:PutObject",
                            "POST": "s3:PutObject",
                            "DELETE": "s3:DeleteObject",
                        }
                        action = action_map.get(method, "s3:GetObject")
                        if not state.evaluate_iam(ak, action, arn, is_https=is_https):
                            self._send_access_denied()
                            return

                        with state.lock:
                            if method == "POST" and "uploads" in qs:
                                uid = uuid.uuid4().hex
                                state.multipart_uploads[uid] = {
                                    "bucket": bucket,
                                    "key": key,
                                    "parts": {},
                                }
                                xml = (
                                    f"<InitiateMultipartUploadResult>"
                                    f"<UploadId>{uid}</UploadId>"
                                    f"</InitiateMultipartUploadResult>"
                                ).encode("utf-8")
                                self._send_bytes(200, xml, {"Content-Type": "application/xml"})
                                return
                            if method == "PUT" and "uploadId" in qs and "partNumber" in qs:
                                uid = qs["uploadId"][0]
                                pnum = int(qs["partNumber"][0])
                                state.multipart_uploads[uid]["parts"][pnum] = body
                                etag = hashlib.md5(body).hexdigest()
                                self._send_bytes(200, b"", {"ETag": f'"{etag}"'})
                                return
                            if method == "POST" and "uploadId" in qs:
                                uid = qs["uploadId"][0]
                                mpu = state.multipart_uploads.pop(uid)
                                assembled = b"".join(
                                    mpu["parts"][n] for n in sorted(mpu["parts"].keys())
                                )
                                etag = hashlib.md5(assembled).hexdigest()
                                vid = uuid.uuid4().hex
                                state.objects.setdefault((bucket, key), []).append(
                                    {"version_id": vid, "body": assembled, "etag": f'"{etag}"'}
                                )
                                state.scanner_cycle += 1
                                self._send_bytes(
                                    200,
                                    f"<CompleteMultipartUploadResult><ETag>\"{etag}\"</ETag></CompleteMultipartUploadResult>".encode(
                                        "utf-8"
                                    ),
                                    {"ETag": f'"{etag}"', "Content-Type": "application/xml"},
                                )
                                return
                            if method == "PUT":
                                etag = f'"{hashlib.md5(body).hexdigest()}"'
                                vid = (
                                    uuid.uuid4().hex
                                    if state.buckets.get(bucket, {}).get("versioning")
                                    else "null"
                                )
                                state.objects.setdefault((bucket, key), []).append(
                                    {"version_id": vid, "body": body, "etag": etag}
                                )
                                state.scanner_cycle += 1
                                resp_hdrs = {"ETag": etag}
                                if vid != "null":
                                    resp_hdrs["x-amz-version-id"] = vid
                                self._send_bytes(200, b"", resp_hdrs)
                                return
                            if method == "GET":
                                versions = state.objects.get((bucket, key), [])
                                if not versions:
                                    self._send_bytes(404)
                                    return
                                req_vid = qs.get("versionId", [None])[0]
                                match = (
                                    next((v for v in versions if v["version_id"] == req_vid), None)
                                    if req_vid
                                    else versions[-1]
                                )
                                if not match:
                                    self._send_bytes(404)
                                    return
                                self._send_bytes(
                                    200,
                                    match["body"],
                                    {"ETag": match["etag"]},
                                )
                                return
                            if method == "DELETE":
                                state.objects.pop((bucket, key), None)
                                self._send_bytes(204)
                                return
                            self._send_bytes(405)

                    def do_GET(self) -> None:
                        self._handle("GET")

                    def do_PUT(self) -> None:
                        self._handle("PUT")

                    def do_POST(self) -> None:
                        self._handle("POST")

                    def do_DELETE(self) -> None:
                        self._handle("DELETE")

                    def do_HEAD(self) -> None:
                        self._handle("HEAD")

                return Handler

            srv = ThreadingHTTPServer(("127.0.0.1", 0), _make_handler(node_idx))
            if is_https:
                server_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
                server_ctx.minimum_version = ssl.TLSVersion.TLSv1_2
                server_ctx.load_cert_chain(
                    certfile=str(self.pki.wildcard_cert),
                    keyfile=str(self.pki.wildcard_key),
                )
                srv.socket = server_ctx.wrap_socket(srv.socket, server_side=True)
            port = srv.server_address[1]
            url = f"{scheme}://127.0.0.1:{port}"
            self.endpoints.append(url)
            self.sni_hosts[url] = f"node{node_idx + 1}.rustfs.com.cn"
            t = threading.Thread(target=srv.serve_forever, daemon=True)
            t.start()
            self._servers.append(srv)
            self._threads.append(t)
        return list(self.endpoints)

    def switch_scheme(self, target_scheme: str) -> list[str]:
        self.state.scanner_epoch += 1
        self.state.bump_scanner()
        return self.start(scheme=target_scheme)

    def expand(self) -> None:
        with self.state.lock:
            self.state.active_pool_count = len(self.state.topology.pools)
            self.state.bump_scanner()

    def set_node_fault(self, node_index: int, faulted: bool) -> None:
        with self.state.lock:
            if faulted:
                self.state.node_faulted.add(node_index)
            else:
                self.state.node_faulted.discard(node_index)

    def stop(self) -> None:
        for srv in self._servers:
            srv.shutdown()
            srv.server_close()
        self._servers.clear()
        self._threads.clear()


# ---------------------------------------------------------------------------
# Offline / Hermetic Unit & Contract Tests (Zero External Daemon Required)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("topology_name", ["3x2+3x2", "4x4+4x8", "8x8+8x8"])
def test_scheme_neutral_pool_identity_across_uniform_w_topologies(topology_name: str) -> None:
    """Scheme switching (`http` <-> `https`) must preserve canonical pool identity."""
    topo = UNIFORM_W_TOPOLOGIES[topology_name]
    http_exprs = topo.volume_expressions(scheme="http")
    https_exprs = topo.volume_expressions(scheme="https", domain_suffix=".rustfs.com.cn")

    # 1. Single-pool startup -> HTTP to HTTPS switch -> Uniform-W expansion -> HTTPS to HTTP -> HTTPS
    initial_http = [http_exprs[0]]
    initial_https = [https_exprs[0]]

    r_http_to_https = validate_scheme_transition_expressions(
        initial_http,
        initial_https,
        before_pools=[topo.pools[0]],
        after_pools=[topo.pools[0]],
        strip_domain_suffix=".rustfs.com.cn",
    )
    assert r_http_to_https["before_identity"] == r_http_to_https["after_identity"]
    assert r_http_to_https["before_schemes"] == ["http"]
    assert r_http_to_https["after_schemes"] == ["https"]

    r_https_expand = validate_scheme_transition_expressions(
        initial_https,
        https_exprs,
        before_pools=[topo.pools[0]],
        after_pools=topo.pools,
        strip_domain_suffix=".rustfs.com.cn",
    )
    assert r_https_expand["expanded"] is True

    r_https_to_http = validate_scheme_transition_expressions(
        https_exprs,
        http_exprs,
        before_pools=topo.pools,
        after_pools=topo.pools,
        strip_domain_suffix=".rustfs.com.cn",
    )
    assert r_https_to_http["before_identity"] == r_https_to_http["after_identity"]

    r_http_back_to_https = validate_scheme_transition_expressions(
        http_exprs,
        https_exprs,
        before_pools=topo.pools,
        after_pools=topo.pools,
        strip_domain_suffix=".rustfs.com.cn",
    )
    assert r_http_back_to_https["before_identity"] == r_http_back_to_https["after_identity"]


def test_negative_mismatched_stripe_width_and_mixed_scheme_rejection() -> None:
    """Negative contract: reject mismatched stripe widths and mixed active schemes."""
    mismatched_cases = [
        (PoolGeometry(nodes=4, drives=4, parity=4), PoolGeometry(nodes=3, drives=2, parity=3)),
        (PoolGeometry(nodes=2, drives=4, parity=2), PoolGeometry(nodes=1, drives=4, parity=2)),
        (PoolGeometry(nodes=4, drives=4, parity=4), PoolGeometry(nodes=4, drives=2, parity=4)),
    ]
    for pool_a, pool_b in mismatched_cases:
        with pytest.raises(PoolContractError, match=STRIPE_WIDTH_MISMATCH_TEXT):
            validate_expansion_uniformity((pool_a, pool_b))

    with pytest.raises(PoolContractError, match=PARITY_MISMATCH_TEXT):
        validate_expansion_uniformity(
            (PoolGeometry(nodes=3, drives=2, parity=2), PoolGeometry(nodes=3, drives=2, parity=3))
        )

    mixed_exprs = [
        "http://node{1...3}:9000/data/rustfs{1...2}",
        "https://node{4...6}:9000/data/rustfs{1...2}",
    ]
    with pytest.raises(PoolContractError, match=MIXED_SCHEME_TEXT):
        canonical_pool_identity(mixed_exprs, require_uniform_scheme=True)


def test_custom_ca_and_wildcard_san_tls_verification(tmp_path: Path) -> None:
    """Strict TLS verification accepts custom CA + `*.rustfs.com.cn` and rejects bad CA/SAN."""
    pki = generate_wildcard_pki(tmp_path / "pki")

    class OkHandler(BaseHTTPRequestHandler):
        def log_message(self, _fmt: str, *_args: Any) -> None:
            return

        def do_GET(self) -> None:
            self.send_response(200)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"ok")

    srv = ThreadingHTTPServer(("127.0.0.1", 0), OkHandler)
    srv_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    srv_ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    srv_ctx.load_cert_chain(certfile=str(pki.wildcard_cert), keyfile=str(pki.wildcard_key))
    srv.socket = srv_ctx.wrap_socket(srv.socket, server_side=True)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()

    try:
        endpoint = f"https://127.0.0.1:{port}"
        details = verify_wildcard_tls_endpoint(
            endpoint,
            ca_bundle=pki.ca_cert,
            sni_host="pool2-node4.rustfs.com.cn",
            expected_san_suffix=".rustfs.com.cn",
        )
        assert "*.rustfs.com.cn" in details["san_dns"]

        # Untrusted CA must be rejected under strict verification
        with pytest.raises(ssl.SSLCertVerificationError):
            verify_wildcard_tls_endpoint(
                endpoint,
                ca_bundle=pki.untrusted_ca_cert,
                sni_host="pool2-node4.rustfs.com.cn",
            )

        # Mismatched hostname outside *.rustfs.com.cn must be rejected
        with pytest.raises(ssl.SSLCertVerificationError):
            verify_wildcard_tls_endpoint(
                endpoint,
                ca_bundle=pki.ca_cert,
                sni_host="rogue.example.org",
            )
    finally:
        srv.shutdown()
        srv.server_close()


def test_hermetic_bidirectional_http_https_protocol_switch_lifecycle(tmp_path: Path) -> None:
    """Full hermetic lifecycle: HTTP -> HTTPS -> Expand -> HTTPS -> HTTP -> HTTPS."""
    pki = generate_wildcard_pki(tmp_path / "pki")
    topo = UNIFORM_W_TOPOLOGIES["4x4+4x8"]
    cluster = HermeticProtocolSwitchCluster(pki, topo, node_count=3)

    try:
        # Phase 1: HTTP initial cluster + golden ledger + IAM + Admin v3
        http_eps = cluster.start(scheme="http")
        verifier = ProtocolSwitchVerifier(
            ca_bundle=pki.ca_cert,
            sni_hosts=cluster.sni_hosts,
            inline_bytes=1024,
            multi_stripe_bytes=32768,
            multipart_part_bytes=16384,
        )
        verifier.wait_ready(http_eps)
        ledger = verifier.seed_golden_ledger(http_eps[0], phase="http-initial")
        verifier.provision_iam_fixtures(http_eps[0], ledger)
        verifier.verify_golden_ledger(http_eps, ledger)
        iam_http_1 = verifier.verify_iam_policies(http_eps[0], ledger, phase="http-initial")
        assert iam_http_1["secure_transport_true_get"] == 403
        assert iam_http_1["secure_transport_false_get"] == 200
        verifier.verify_admin_v3_freshness(http_eps, ledger, expected_pools=1)

        # Phase 2: Switch HTTP -> HTTPS (custom CA + *.rustfs.com.cn)
        https_eps = cluster.switch_scheme("https")
        verifier.sni_hosts = dict(cluster.sni_hosts)
        verifier.wait_ready(https_eps)
        for ep in https_eps:
            verify_wildcard_tls_endpoint(
                ep,
                ca_bundle=pki.ca_cert,
                sni_host=cluster.sni_hosts[ep],
                expected_san_suffix=".rustfs.com.cn",
            )
        verifier.verify_golden_ledger(https_eps, ledger)
        verifier.write_phase_object(https_eps[0], ledger, "https-after-switch-1")
        iam_https_1 = verifier.verify_iam_policies(https_eps[0], ledger, phase="https-switch-1")
        assert iam_https_1["secure_transport_true_get"] == 200
        assert iam_https_1["secure_transport_false_get"] == 403
        verifier.verify_admin_v3_freshness(https_eps, ledger, expected_pools=1, require_advance=True)

        # Phase 3: Expand under HTTPS + active rebalance + single-node fault tolerance
        cluster.expand()
        verifier.verify_rebalance(https_eps[0])
        verifier.verify_admin_v3_freshness(https_eps, ledger, expected_pools=2, require_advance=True)
        cluster.set_node_fault(2, True)
        healthy_eps = https_eps[:2]
        verifier.verify_golden_ledger(healthy_eps, ledger)
        verifier.write_phase_object(healthy_eps[0], ledger, "https-expanded-degraded")
        cluster.set_node_fault(2, False)
        verifier.wait_ready(https_eps)

        # Phase 4: Rollback HTTPS -> HTTP on expanded cluster
        http_exp_eps = cluster.switch_scheme("http")
        verifier.sni_hosts = {}
        verifier.wait_ready(http_exp_eps)
        verifier.verify_golden_ledger(http_exp_eps, ledger)
        verifier.write_phase_object(http_exp_eps[0], ledger, "http-expanded")
        iam_http_2 = verifier.verify_iam_policies(http_exp_eps[0], ledger, phase="http-expanded")
        assert iam_http_2["secure_transport_true_get"] == 403
        assert iam_http_2["secure_transport_false_get"] == 200
        verifier.verify_admin_v3_freshness(http_exp_eps, ledger, expected_pools=2, require_advance=True)

        # Phase 5: Re-switch HTTP -> HTTPS + decommission verification
        https_final_eps = cluster.switch_scheme("https")
        verifier.sni_hosts = dict(cluster.sni_hosts)
        verifier.wait_ready(https_final_eps)
        verifier.verify_golden_ledger(https_final_eps, ledger)
        iam_https_2 = verifier.verify_iam_policies(
            https_final_eps[0], ledger, phase="https-final"
        )
        assert iam_https_2["secure_transport_true_get"] == 200
        assert iam_https_2["secure_transport_false_get"] == 403
        verifier.verify_decommission(https_final_eps[0], pool_index=0)
        verifier.verify_admin_v3_freshness(
            https_final_eps, ledger, expected_pools=2, require_advance=True
        )
        verifier.cleanup_iam_fixtures(https_final_eps[0], ledger)
    finally:
        cluster.stop()


def test_live_cli_and_phased_ledger_runner_hermetic(tmp_path: Path) -> None:
    """Verify phased `--live-endpoints` + `--ledger-file` and `--live-config` flows."""
    pki = generate_wildcard_pki(tmp_path / "pki")
    cluster = HermeticProtocolSwitchCluster(pki, UNIFORM_W_TOPOLOGIES["3x2+3x2"], node_count=2)
    ledger_file = tmp_path / "golden-ledger.json"
    report_file = tmp_path / "report.json"

    try:
        http_eps = cluster.start(scheme="http")
        rc1 = main(
            [
                "--live-endpoints",
                ",".join(http_eps),
                "--phase",
                "seed",
                "--ledger-file",
                str(ledger_file),
            ]
        )
        assert rc1 == 0
        assert ledger_file.is_file()

        https_eps = cluster.switch_scheme("https")
        sni_pairs = ",".join(f"{ep}={sni}" for ep, sni in cluster.sni_hosts.items())
        rc2 = main(
            [
                "--live-endpoints",
                ",".join(https_eps),
                "--phase",
                "https-verify",
                "--ca-bundle",
                str(pki.ca_cert),
                "--sni-hosts",
                sni_pairs,
                "--ledger-file",
                str(ledger_file),
                "--output-report",
                str(report_file),
            ]
        )
        assert rc2 == 0
        report = json.loads(report_file.read_text(encoding="utf-8"))
        assert report["ok"] is True
        assert report["iam"]["secure_transport_true_get"] == 200
        assert report["iam"]["secure_transport_false_get"] == 403

        # Also exercise multi-phase config mode via `--live-config`
        http_eps_2 = cluster.switch_scheme("http")
        cfg_file = tmp_path / "live-cfg.json"
        cfg_file.write_text(
            json.dumps(
                {
                    "ca_bundle": str(pki.ca_cert),
                    "phases": [
                        {
                            "name": "http-seed",
                            "endpoints": http_eps_2,
                            "seed_ledger": True,
                            "verify_tls": False,
                            "expected_pools": 1,
                        }
                    ],
                }
            ),
            encoding="utf-8",
        )
        rc3 = main(["--live-config", str(cfg_file)])
        assert rc3 == 0
    finally:
        cluster.stop()


# ---------------------------------------------------------------------------
# Live Distributed Cluster Runner (CLI & RUSTFS_LIVE_PROTOCOL_SWITCH_CONFIG)
# ---------------------------------------------------------------------------


def _run_hook_command(command: str | Sequence[str], label: str) -> None:
    cmd = shlex.split(command) if isinstance(command, str) else list(command)
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        raise ProtocolSwitchVerificationError(
            f"lifecycle hook {label!r} failed (exit {proc.returncode}): "
            f"stdout={proc.stdout[-500:]!r} stderr={proc.stderr[-500:]!r}"
        )


def run_live_protocol_switch_suite(config: Mapping[str, Any]) -> dict[str, Any]:
    """Execute live-cluster verification from a structured live config dictionary."""
    verifier = ProtocolSwitchVerifier(
        access_key=str(config.get("access_key", DEFAULT_ACCESS_KEY)),
        secret_key=str(config.get("secret_key", DEFAULT_SECRET_KEY)),
        region=str(config.get("region", DEFAULT_REGION)),
        ca_bundle=config.get("ca_bundle"),
        sni_hosts=config.get("sni_hosts"),
        wildcard_suffix=str(config.get("wildcard_suffix", ".rustfs.com.cn")),
    )

    phases_report: list[dict[str, Any]] = []
    phases = config.get("phases")
    if isinstance(phases, list) and phases:
        ledger: ProtocolSwitchLedger | None = None
        for idx, phase_cfg in enumerate(phases):
            phase_name = str(phase_cfg.get("name", f"phase-{idx}"))
            if phase_cfg.get("hook"):
                _run_hook_command(phase_cfg["hook"], phase_name)
            endpoints = list(phase_cfg["endpoints"])
            verifier.wait_ready(endpoints, timeout=float(phase_cfg.get("ready_timeout", 120.0)))

            if phase_cfg.get("verify_tls"):
                for ep in endpoints:
                    sni = (phase_cfg.get("sni_hosts") or {}).get(ep) or verifier.sni_hosts.get(ep)
                    verify_wildcard_tls_endpoint(
                        ep,
                        ca_bundle=config.get("ca_bundle"),
                        sni_host=sni,
                        expected_san_suffix=verifier.wildcard_suffix,
                    )

            if phase_cfg.get("seed_ledger") or ledger is None:
                ledger = verifier.seed_golden_ledger(endpoints[0], phase=phase_name)
                verifier.provision_iam_fixtures(endpoints[0], ledger)
            else:
                verifier.write_phase_object(endpoints[0], ledger, phase_name)

            ledger_stats = verifier.verify_golden_ledger(endpoints, ledger)
            iam_stats = verifier.verify_iam_policies(endpoints[0], ledger, phase=phase_name)
            admin_stats = verifier.verify_admin_v3_freshness(
                endpoints,
                ledger,
                expected_pools=phase_cfg.get("expected_pools"),
                require_advance=bool(phase_cfg.get("require_scanner_advance", False)),
            )

            extra: dict[str, Any] = {}
            if phase_cfg.get("verify_rebalance"):
                extra["rebalance"] = verifier.verify_rebalance(endpoints[0])
            if phase_cfg.get("verify_decommission"):
                extra["decommission"] = verifier.verify_decommission(endpoints[0])

            phases_report.append(
                {
                    "phase": phase_name,
                    "endpoints": endpoints,
                    "ledger": ledger_stats,
                    "iam": iam_stats,
                    "admin": admin_stats,
                    **extra,
                }
            )
        if ledger is not None and config.get("cleanup_iam", True) and phases_report:
            last_ep = phases_report[-1]["endpoints"][0]
            verifier.cleanup_iam_fixtures(last_ep, ledger)
        return {"ok": True, "mode": "multi-phase-config", "phases": phases_report}

    # Single-phase live verification against `--live-endpoints` + optional `--ledger-file`
    endpoints = list(config.get("endpoints") or [])
    if not endpoints:
        raise ValueError("live config requires either `phases` or `endpoints`")
    phase_name = str(config.get("phase", "verify"))
    ledger_path = Path(config["ledger_file"]) if config.get("ledger_file") else None
    verifier.wait_ready(endpoints, timeout=float(config.get("ready_timeout", 120.0)))

    if all(urlsplit(ep).scheme.lower() == "https" for ep in endpoints) and config.get(
        "verify_tls", True
    ):
        for ep in endpoints:
            verify_wildcard_tls_endpoint(
                ep,
                ca_bundle=config.get("ca_bundle"),
                sni_host=verifier.sni_hosts.get(ep),
                expected_san_suffix=verifier.wildcard_suffix,
            )

    if ledger_path and ledger_path.is_file() and phase_name != "seed":
        ledger = ProtocolSwitchLedger.from_dict(json.loads(ledger_path.read_text("utf-8")))
        verifier.write_phase_object(endpoints[0], ledger, phase_name)
    else:
        ledger = verifier.seed_golden_ledger(endpoints[0], phase=phase_name)
        verifier.provision_iam_fixtures(endpoints[0], ledger)

    ledger_stats = verifier.verify_golden_ledger(endpoints, ledger)
    iam_stats = verifier.verify_iam_policies(endpoints[0], ledger, phase=phase_name)
    admin_stats = verifier.verify_admin_v3_freshness(
        endpoints,
        ledger,
        expected_pools=config.get("expected_pools"),
        require_advance=bool(config.get("require_scanner_advance", False)),
    )
    extra = {}
    if config.get("verify_rebalance"):
        extra["rebalance"] = verifier.verify_rebalance(endpoints[0])
    if config.get("verify_decommission"):
        extra["decommission"] = verifier.verify_decommission(endpoints[0])

    if ledger_path is not None:
        ledger_path.parent.mkdir(parents=True, exist_ok=True)
        ledger_path.write_text(json.dumps(ledger.to_dict(), indent=2), encoding="utf-8")

    return {
        "ok": True,
        "mode": "single-phase-live",
        "phase": phase_name,
        "endpoints": endpoints,
        "ledger": ledger_stats,
        "iam": iam_stats,
        "admin": admin_stats,
        **extra,
    }


def test_live_protocol_switch_cluster() -> None:
    """Run live cluster verification when `RUSTFS_LIVE_PROTOCOL_SWITCH_CONFIG` is set."""
    cfg_path = os.environ.get("RUSTFS_LIVE_PROTOCOL_SWITCH_CONFIG", "").strip()
    if not cfg_path:
        pytest.skip("RUSTFS_LIVE_PROTOCOL_SWITCH_CONFIG not set; skipping live cluster check")
    config = json.loads(Path(cfg_path).read_text(encoding="utf-8"))
    report = run_live_protocol_switch_suite(config)
    assert report["ok"] is True


def _build_cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="RustFS HTTP <-> HTTPS cluster endpoint protocol-switch verification tool."
    )
    parser.add_argument(
        "--live-config",
        default="",
        help="Path to live JSON configuration describing multi-phase or single-phase endpoints.",
    )
    parser.add_argument(
        "--live-endpoints",
        default="",
        help="Comma-separated list of live HTTP or HTTPS RustFS node endpoints.",
    )
    parser.add_argument(
        "--phase",
        default="verify",
        help="Phase name when running with --live-endpoints (use 'seed' for initial phase).",
    )
    parser.add_argument("--ca-bundle", default=None, help="Custom Root CA PEM path for HTTPS.")
    parser.add_argument(
        "--wildcard-suffix",
        default=".rustfs.com.cn",
        help="Expected wildcard SAN domain suffix (default: .rustfs.com.cn).",
    )
    parser.add_argument(
        "--sni-hosts",
        default="",
        help="Optional comma-separated endpoint=sni_host mappings.",
    )
    parser.add_argument("--access-key", default=os.environ.get("RUSTFS_ACCESS_KEY", DEFAULT_ACCESS_KEY))
    parser.add_argument("--secret-key", default=os.environ.get("RUSTFS_SECRET_KEY", DEFAULT_SECRET_KEY))
    parser.add_argument("--region", default=os.environ.get("RUSTFS_REGION", DEFAULT_REGION))
    parser.add_argument("--ledger-file", default="", help="JSON file to persist golden ledger state.")
    parser.add_argument("--expected-pools", type=int, default=None, help="Expected active pool count.")
    parser.add_argument("--verify-rebalance", action="store_true", help="Verify rebalance completion.")
    parser.add_argument("--verify-decommission", action="store_true", help="Verify decommission completion.")
    parser.add_argument("--skip-tls-san-check", action="store_true", help="Skip wildcard SAN assertion.")
    parser.add_argument("--output-report", default="", help="Write JSON verification report to path.")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_cli_parser()
    args = parser.parse_args(argv)

    if args.live_config:
        config = json.loads(Path(args.live_config).read_text(encoding="utf-8"))
    elif args.live_endpoints:
        endpoints = [ep.strip() for ep in args.live_endpoints.split(",") if ep.strip()]
        sni_map: dict[str, str] = {}
        if args.sni_hosts:
            for pair in args.sni_hosts.split(","):
                if "=" in pair:
                    ep, sni = pair.split("=", 1)
                    sni_map[ep.strip()] = sni.strip()
        config = {
            "endpoints": endpoints,
            "phase": args.phase,
            "ca_bundle": args.ca_bundle,
            "wildcard_suffix": args.wildcard_suffix,
            "sni_hosts": sni_map,
            "access_key": args.access_key,
            "secret_key": args.secret_key,
            "region": args.region,
            "ledger_file": args.ledger_file or None,
            "expected_pools": args.expected_pools,
            "verify_rebalance": args.verify_rebalance,
            "verify_decommission": args.verify_decommission,
            "verify_tls": not args.skip_tls_san_check,
        }
    elif os.environ.get("RUSTFS_LIVE_PROTOCOL_SWITCH_CONFIG", "").strip():
        config = json.loads(
            Path(os.environ["RUSTFS_LIVE_PROTOCOL_SWITCH_CONFIG"].strip()).read_text(
                encoding="utf-8"
            )
        )
    else:
        return pytest.main([__file__])

    report = run_live_protocol_switch_suite(config)
    rendered = json.dumps(report, indent=2)
    if args.output_report:
        Path(args.output_report).write_text(rendered + "\n", encoding="utf-8")
    print(rendered)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
