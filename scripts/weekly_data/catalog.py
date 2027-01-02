#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Run Apache's RCK and separately probe the AWS Labs native catalog plug-in."""

import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
from urllib.request import urlopen
import xml.etree.ElementTree as ET

if __package__:
    from .local_server import local_endpoint
else:
    from local_server import local_endpoint

# The open-api distribution includes Iceberg Core, its CatalogTests and the
# AWS SDK 2.33.0 runtime. The tests classifier supplies the RCK subclass.
JARS = {
    "org/apache/iceberg/iceberg-open-api/1.10.1/iceberg-open-api-1.10.1.jar":
        "09e6aef58984eaa58bf1e1bc5193ad023e929c6bfd38c82db7b83ffe825af724",
    "org/apache/iceberg/iceberg-open-api/1.10.1/iceberg-open-api-1.10.1-tests.jar":
        "aa3c0675b579f5902fe6904ec9cce2230b7bc5967e03e3b7fe2e3b940f82322e",
    "org/junit/platform/junit-platform-console-standalone/1.13.4/junit-platform-console-standalone-1.13.4.jar":
        "3fdfc37e29744a9a67dd5365e81467e26fbde0b7aa204e6f8bbe79eeaa7ae892",
    "org/assertj/assertj-core/3.27.6/assertj-core-3.27.6.jar":
        "b27872b049abc88e23c853ce5917945dd57d43bd31175d852e3941d2a6fd0231",
    "net/bytebuddy/byte-buddy/1.17.6/byte-buddy-1.17.6.jar":
        "d26382a839cb26d5c62a0b0f04715bcef55a531f96ac6ce40de452a1c0539e70",
    "software/amazon/awssdk/s3tables/2.33.0/s3tables-2.33.0.jar":
        "98ffecb1165c8e6c0183754b6b427b93339c9b2fbdcc97949c66908f95a63d77",
    "software/amazon/s3tables/s3-tables-catalog-for-iceberg/0.1.8/s3-tables-catalog-for-iceberg-0.1.8.jar":
        "474445e4596955e2ffe707406442e5672c8888323bb598ed024f7b33bed8cd21",
}
WAREHOUSE = "weekly-rck"
REQUIRED = [
    "testCreateNamespace", "testDropNamespace", "testCreateNamespaceWithProperties",
    "testListNamespaces", "testDropNonEmptyNamespace", "testBasicCreateTable",
    "testLoadTable", "testLoadMetadataTable", "testRenameTable",
    "testUpdateTableSchema", "testDropTableWithoutPurge",
]
# These four checks also assert the exact English message of an exception.
# Record deviations separately and reject every other failure or missing test.
MESSAGES = {
    "testLoadMissingTable": ("table not found", "Table does not exist: ns.tbl"),
    "testLoadNamespaceMetadata": ("namespace not found", "Namespace does not exist: newdb"),
    "testCreateExistingNamespace": (f"catalog object already exists: namespace {WAREHOUSE}/newdb",
                                    "Namespace already exists"),
    "testBasicCreateTableThatAlreadyExists": (f"catalog object already exists: table {WAREHOUSE}/ns/tbl",
                                              "Table already exists: ns.tbl"),
}


def classpath(tmp):
    directory = Path(os.environ.get("RCK_JARS_DIR", tmp))
    paths = [str(tmp)]
    for artifact, digest in JARS.items():
        path = directory / Path(artifact).name
        if not path.exists():
            with urlopen("https://repo.maven.apache.org/maven2/" + artifact, timeout=180) as response:
                with path.open("wb") as out:
                    shutil.copyfileobj(response, out)
        with path.open("rb") as source:
            if hashlib.file_digest(source, "sha256").hexdigest() != digest:
                raise ValueError(f"Checksum mismatch for {path.name}")
        paths.append(str(path))
    return os.pathsep.join(paths)


def known_difference(name, error):
    if name not in MESSAGES or error.get("type") != "java.lang.AssertionError":
        return False
    actual, expected = MESSAGES[name]
    message = error.get("message", "").strip()
    if name == "testCreateExistingNamespace":
        return message.startswith(
            f'Expecting throwable message:\n  "{actual}"\nto contain:\n  "{expected}"\nbut did not.'
        )
    return message == f'Expecting actual:\n  "{actual}"\nto start with:\n  "{expected}"'


def results(xml, exit_code):
    root = ET.parse(xml).getroot()
    cases = root.findall("testcase")
    if sorted(case.get("name") for case in cases) != sorted(f"{m}()" for m in REQUIRED + list(MESSAGES)):
        raise AssertionError("Incomplete or duplicate RCK results")
    passed, differences, failed = [], [], []
    for case in cases:
        name = case.get("name").removesuffix("()")
        error = case.find("failure")
        if case.find("skipped") is not None or case.find("error") is not None:
            failed.append(name)
        elif error is None:
            passed.append(name)
        elif known_difference(name, error):
            differences.append(name)
        else:
            failed.append(name)
    if exit_code != int(bool(differences or failed)):
        raise RuntimeError(f"Unexpected JUnit exit status {exit_code}")
    return {"passed": sorted(passed), "message_differences": sorted(differences), "failed": sorted(failed)}


def run_checks(endpoint, tmp, report):
    import boto3

    cp = classpath(tmp)
    source = Path(__file__).with_name("WarehouseCatalogTests.java")
    subprocess.run(["javac", "-proc:none", "-cp", cp, "-d", str(tmp), str(source)], check=True)
    client = boto3.client("s3tables", endpoint_url=endpoint)
    arn = client.create_table_bucket(name=WAREHOUSE)["arn"]
    java = ["java", "-cp", cp, "-Dorg.slf4j.simpleLogger.defaultLogLevel=off"]
    try:
        probe_native_catalog(java, endpoint, arn, report)
    finally:
        # A missing native API must never prevent the separate REST tests.
        run_rck(java, endpoint, tmp, report)


def probe_native_catalog(java, endpoint, arn, report):
    probe = subprocess.run(java + ["WarehouseCatalogTests", endpoint, arn],
                           stdout=subprocess.PIPE, text=True, check=True)
    status = probe.stdout.strip()
    if status not in ("supported", "incompatible-http-400", "incompatible-http-403"):
        raise AssertionError("Missing native ListNamespaces result")
    report["aws_catalog_list_namespaces"] = status
    if status != "supported":
        code = status.rsplit("-", 1)[1]
        print(f"::warning::AWS Labs S3 Tables Catalog ListNamespaces returned HTTP {code} after GetTableBucket succeeded")


def run_rck(java, endpoint, tmp, report):
    # Calling JUnit directly bypasses Gradle's property translation. Iceberg
    # consumes the catalog properties unprefixed and uses rck.local for its fixture.
    args = [
        "-Drck.local=false", f"-Duri={endpoint}/iceberg", f"-Dwarehouse={WAREHOUSE}",
        "-Drest.auth.type=sigv4", "-Drest.auth.sigv4.delegate-auth-type=none",
        "-Drest.signing-name=s3tables", "-Drest.signing-region=us-east-1",
        "-Dio-impl=org.apache.iceberg.aws.s3.S3FileIO", f"-Ds3.endpoint={endpoint}",
        "-Ds3.path-style-access=true", "-Drck.requires-namespace-create=true",
        "-Drck.overrides-requested-location=true",
        "org.junit.platform.console.ConsoleLauncher", "execute", "--fail-if-no-tests",
        "--disable-ansi-colors", "--details=summary", "--include-engine=junit-jupiter",
        f"--reports-dir={tmp}",
    ]
    args.extend(f"--select-method=WarehouseCatalogTests#{m}" for m in REQUIRED + list(MESSAGES))
    run = subprocess.run(java + args, stdout=subprocess.PIPE, text=True)
    if not (tmp / "TEST-junit-jupiter.xml").exists():
        print(run.stdout)
    rck = results(tmp / "TEST-junit-jupiter.xml", run.returncode)
    report["rck"] = rck
    for method in rck["message_differences"]:
        print(f"::warning::RCK {method} returned {MESSAGES[method][0]!r}, expected {MESSAGES[method][1]!r}")
    if rck["failed"]:
        print(run.stdout)
        raise AssertionError(f"RCK failures: {rck['failed']}")


def main():
    endpoint = local_endpoint(os.environ)
    report = {"regression_passed": False}
    try:
        with tempfile.TemporaryDirectory() as tmp:
            run_checks(endpoint, Path(tmp), report)
        report["regression_passed"] = True
    finally:
        output = json.dumps(report, indent=2) + "\n"
        (Path(os.environ["REPORT_DIR"]) / "catalog.json").write_text(output)
        print(output)


if __name__ == "__main__":
    main()
