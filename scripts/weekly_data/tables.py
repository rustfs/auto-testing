#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Exercise S3 Tables and replay upstream Iceberg data on a disposable RustFS server."""

import json
import os
from pathlib import Path
import secrets
import sys

if __package__:
    from .local_server import local_endpoint
else:
    from local_server import local_endpoint


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def check_buckets(client, warehouse):
    # Keep one bucket for Iceberg. Delete only the other, still-empty bucket.
    empty = f"{warehouse}-empty"
    created = {}
    for name in (warehouse, empty):
        arn = client.create_table_bucket(name=name)["arn"]
        require(arn.endswith(f":bucket/{name}"), "Unexpected table bucket ARN")
        got = client.get_table_bucket(tableBucketARN=arn)
        require((got["name"], got["arn"]) == (name, arn), "GetTableBucket disagrees with create")
        created[name] = arn

    def listing():
        items = client.list_table_buckets(prefix=warehouse)["tableBuckets"]
        return sorted((item["name"], item["arn"]) for item in items)

    require(listing() == sorted(created.items()), "Incomplete or duplicate bucket listing")
    client.delete_table_bucket(tableBucketARN=created[empty])
    require(listing() == [(warehouse, created[warehouse])], "Incorrect bucket listing after delete")
    return ["CreateTableBucket", "GetTableBucket", "ListTableBuckets", "DeleteTableBucket"]


def signed_catalog(endpoint, warehouse):
    from pyiceberg.catalog import load_catalog

    region = os.environ["AWS_REGION"]
    return load_catalog(
        "rustfs", type="rest", uri=f"{endpoint}/iceberg", warehouse=warehouse, prefix=warehouse,
        **{
            "rest.sigv4-enabled": "true",
            "rest.signing-name": "s3tables",
            "rest.signing-region": region,
            "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
            "s3.endpoint": endpoint,
            "s3.region": region,
            "s3.path-style-access": "true",
            "s3.access-key-id": os.environ["AWS_ACCESS_KEY_ID"],
            "s3.secret-access-key": os.environ["AWS_SECRET_ACCESS_KEY"],
        },
    )


def check_rows(name, actual, expected):
    def ordered(rows):
        return sorted(rows, key=lambda row: row["id"])

    require(ordered(actual) == ordered(expected), f"{name}: scan differs from expected rows")


def reload_v2(catalog, name, schema, commits):
    table = catalog.load_table(name)
    require(table.format_version == 2 and table.schema() == schema, f"{name}: unexpected version or schema")
    snapshots = sorted(table.snapshots(), key=lambda snap: snap.sequence_number)
    require(len(snapshots) == commits, f"{name}: expected {commits} commits")
    parent = None
    for seq, snap in enumerate(snapshots, 1):
        require((snap.sequence_number, snap.parent_snapshot_id) == (seq, parent),
                f"{name}: broken snapshot lineage at commit {seq}")
        parent = snap.snapshot_id
    require(table.current_snapshot() == snapshots[-1], f"{name}: stale current snapshot")
    return table, snapshots


def verification(catalog):
    """Replay the reference table's two appends, replacing its local file:// paths."""
    import pyarrow.parquet as pq
    from pyiceberg.schema import Schema

    root = Path(os.environ["ICEBERG_VERIFICATION_DIR"]) / "reference-tables/v2/simple-append-parquet-data"
    metadata = json.loads((root / "metadata/v3.metadata.json").read_text())
    expected = json.loads((root / "expected/scan.json").read_text())["snapshots"]
    name = "verification.simple_append"
    catalog.create_namespace("verification")
    schema = Schema.model_validate(metadata["schemas"][0])
    table = catalog.create_table(name, schema, properties={"format-version": "2"})
    for data_file in ("a.parquet", "b.parquet"):
        table.append(pq.read_table(root / "data" / data_file))

    # Compare by commit order because each writer assigns fresh snapshot IDs.
    table, snapshots = reload_v2(catalog, name, schema, 2)
    counts = []
    for snapshot, reference in zip(snapshots, expected, strict=True):
        rows = table.scan(snapshot_id=snapshot.snapshot_id).to_arrow().to_pylist()
        wanted = [{"id": int(row["1"]), "data": row["2"], "event_ts": row["3"]} for row in reference["rows"]]
        for row in rows:
            row["event_ts"] = row["event_ts"].isoformat(timespec="microseconds")
        check_rows(name, rows, wanted)
        counts.append(len(rows))
    return {"reference": root.name, "snapshot_rows": counts}


def conformance(catalog, report):
    """Use the upstream generators with the REST catalog in place of local SQLite."""
    root = Path(os.environ["ICEBERG_CONFORMANCE_DIR"]).resolve()
    sys.path.insert(0, str(root))
    from iceberg_conformance.backend.pyiceberg.builders import create_iceberg_schema, generate_sample_data
    from iceberg_conformance.table_spec import load_table_specs

    specs = [s for s in load_table_specs(root / "specs/simple.yaml", minimal=True)
             if s["properties"]["format-version"] == "2"]
    require(len({s["name"] for s in specs}) == len(specs) == 17, "Unexpected minimal v2 case set")
    catalog.create_namespace("simple")
    report["aws-conformance"] = {}
    for spec in specs:
        name = "simple." + spec["name"]
        report["stage"] = name
        print(f"Running {name}", flush=True)
        props = {**spec["properties"], "write.parquet.compression-codec": spec["compression"]["codec"]}
        schema = create_iceberg_schema(spec)
        table = catalog.create_table(name, schema, properties=props)
        expected = []
        for offset in range(0, 1000, 100):
            data = generate_sample_data(spec, num_rows=100, row_offset=offset)
            table.append(data)
            expected.extend(data.to_pylist())
        table, _ = reload_v2(catalog, name, schema, 10)
        rows = table.scan().to_arrow().to_pylist()
        require(len(rows) == 1000, f"{name}: expected 1,000 rows")
        check_rows(name, rows, expected)
        report["aws-conformance"][name] = len(rows)


def main():
    endpoint = local_endpoint(os.environ)
    import boto3

    warehouse = "weekly-" + secrets.token_hex(10)
    report = {"passed": False, "stage": "s3tables"}
    try:
        client = boto3.client("s3tables", endpoint_url=endpoint, region_name=os.environ["AWS_REGION"])
        report["s3tables"] = check_buckets(client, warehouse)
        report["stage"] = "iceberg-verification"
        catalog = signed_catalog(endpoint, warehouse)
        report["iceberg-verification"] = verification(catalog)
        report["stage"] = "aws-conformance"
        conformance(catalog, report)
        report.update(passed=True, stage="complete")
    finally:
        (Path(os.environ["REPORT_DIR"]) / "tables.json").write_text(json.dumps(report, indent=2) + "\n")
    print("Passed S3 Tables bucket lifecycle, two reference snapshots and 17 AWS v2 cases")


if __name__ == "__main__":
    main()
