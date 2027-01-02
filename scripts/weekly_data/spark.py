#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verify Spark SQL writes and fresh scans against the disposable RustFS Iceberg catalog."""

import atexit
from contextlib import chdir
import hashlib
import json
import os
from pathlib import Path
import secrets
from tempfile import TemporaryDirectory
from urllib.request import urlopen


ICEBERG = "1.10.1"
# Maven Central SHA-512 digests for the Spark 4.0 / Scala 2.13 runtime and S3FileIO.
ARTIFACTS = {
    "iceberg-spark-runtime-4.0_2.13": (
        "69ab79b02537e9a865556ded766137ecca33613ef72b6f94659174135614dc09"
        "5556f3df187d54e1d66388e65557e0cc26ba3dab53ac0a3f7163cf7afc7e13e4"
    ),
    "iceberg-aws-bundle": (
        "a649f50fd8508b3e179002ecbc28b3ae3de374c6851ce2ed203fe29d3bbf7794"
        "780075bd8ad8f41655d4f8684ff064f58d32218d329b0937bce034199afb900a"
    ),
}


def iceberg_jars() -> list[Path]:
    """Return the verified Spark runtime and AWS bundle."""
    if location := os.environ.get("SPARK_JARS_DIR"):
        directory = Path(location).resolve()
        directory.mkdir(parents=True, exist_ok=True)
    else:
        cache = TemporaryDirectory(prefix="weekly-iceberg-")
        atexit.register(cache.cleanup)
        directory = Path(cache.name)
    jars = []
    for artifact, digest in ARTIFACTS.items():
        jar = directory / f"{artifact}-{ICEBERG}.jar"
        if not jar.exists():
            url = f"https://repo.maven.apache.org/maven2/org/apache/iceberg/{artifact}/{ICEBERG}/{jar.name}"
            with urlopen(url, timeout=90) as response:
                jar.write_bytes(response.read())
        with jar.open("rb") as source:
            if hashlib.file_digest(source, "sha512").hexdigest() != digest:
                raise ValueError(f"Checksum mismatch for {jar.name}")
        jars.append(jar)
    return jars


def spark_session(endpoint, warehouse, jars):
    from pyspark.sql import SparkSession

    region = os.environ["AWS_REGION"]
    # Both SigV4 clients use the launcher's temporary AWS environment credentials.
    settings = {
        "spark.ui.enabled": "false",
        "spark.driver.host": "127.0.0.1",
        "spark.driver.bindAddress": "127.0.0.1",
        "spark.jars": jars,
        "spark.sql.shuffle.partitions": "2",
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.rustfs": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.rustfs.type": "rest",
        "spark.sql.catalog.rustfs.uri": f"{endpoint}/iceberg",
        "spark.sql.catalog.rustfs.prefix": warehouse,
        "spark.sql.catalog.rustfs.warehouse": warehouse,
        "spark.sql.catalog.rustfs.cache-enabled": "false",
        "spark.sql.catalog.rustfs.rest.auth.type": "sigv4",
        "spark.sql.catalog.rustfs.rest.signing-name": "s3tables",
        "spark.sql.catalog.rustfs.rest.signing-region": region,
        "spark.sql.catalog.rustfs.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        "spark.sql.catalog.rustfs.s3.endpoint": endpoint,
        "spark.sql.catalog.rustfs.s3.path-style-access": "true",
        "spark.sql.catalog.rustfs.client.region": region,
    }
    return SparkSession.builder.master("local[2]").appName("rustfs-weekly").config(map=settings).getOrCreate()


def check_sql(spark, report):
    table = "rustfs.weekly.events"
    report["stage"] = "CREATE NAMESPACE"
    spark.sql("CREATE NAMESPACE rustfs.weekly")

    def verify(operation, statement, expected):
        report["stage"] = operation
        spark.sql(statement)
        spark.sql(f"REFRESH TABLE {table}")
        rows = spark.sql(f"SELECT id, payload FROM {table} ORDER BY id").collect()
        actual = [tuple(row) for row in rows]
        report["rows"][operation] = actual
        if actual != expected:
            raise AssertionError(f"{operation} expected {expected}, received {actual}")

    verify("CTAS", f"""
        CREATE TABLE {table} USING iceberg TBLPROPERTIES ('format-version'='2') AS
        SELECT * FROM VALUES (1L, 'one'), (2L, 'two') AS source(id, payload)
    """, [(1, "one"), (2, "two")])
    verify("MERGE", f"""
        MERGE INTO {table} AS target
        USING (SELECT * FROM VALUES (2L, 'merged'), (3L, 'three') AS changes(id, payload)) AS source
        ON target.id = source.id
        WHEN MATCHED THEN UPDATE SET payload = source.payload
        WHEN NOT MATCHED THEN INSERT (id, payload) VALUES (source.id, source.payload)
    """, [(1, "one"), (2, "merged"), (3, "three")])
    verify("UPDATE", f"UPDATE {table} SET payload = 'updated' WHERE id = 1",
           [(1, "updated"), (2, "merged"), (3, "three")])
    verify("DELETE", f"DELETE FROM {table} WHERE id = 2",
           [(1, "updated"), (3, "three")])


def main():
    import boto3
    from local_server import local_endpoint

    endpoint = local_endpoint(os.environ)

    report_file = Path(os.environ["REPORT_DIR"]).resolve() / "spark.json"
    report = {"passed": False, "iceberg": ICEBERG, "rows": {}, "stage": "CreateTableBucket"}
    warehouse = "spark-" + secrets.token_hex(8)
    try:
        client = boto3.client("s3tables", endpoint_url=endpoint, region_name=os.environ["AWS_REGION"])
        client.create_table_bucket(name=warehouse)
        report["stage"] = "Spark startup"
        os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
        with TemporaryDirectory(prefix="weekly-spark-") as tmp:
            jars = ",".join(jar.as_uri() for jar in iceberg_jars())
            # Isolate Spark's local artifacts and warehouse from the checkout.
            with chdir(tmp):
                spark = spark_session(endpoint, warehouse, jars)
                try:
                    report["spark"] = spark.version
                    check_sql(spark, report)
                finally:
                    spark.stop()
        report.update(passed=True, stage="complete")
    finally:
        report_file.write_text(json.dumps(report, indent=2) + "\n")
    print("Passed Spark CTAS, MERGE, UPDATE and DELETE with exact reads after each commit")


if __name__ == "__main__":
    main()
