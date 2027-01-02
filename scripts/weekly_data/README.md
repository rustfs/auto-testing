# Weekly S3 Tables and S3 Vectors regressions

[Weekly S3 Tables and S3 Vectors regressions](../../.github/workflows/weekly-tables-vectors.yml)
runs every Saturday at 19:37 UTC (Sunday 03:37 in Shanghai), on manual dispatch,
and on pull requests changing this suite. Scheduled runs start after the
workflow reaches the default branch. The workflow is independent of the
shared functional fleet and the release gates.

All four jobs use one asset ID and SHA-256 digest from this repository's
`nightly` release. A missing, replaced or corrupt asset fails verification.
Each GitHub-hosted runner extracts the package without installing it, starts
a separate loopback server with fresh credentials, and discards the server
and data directory after the command exits. No AWS account is required.
The run summary shows each JSON result. Artifacts retain those results,
the candidate digest and the binary version for 30 days.

## Coverage

| Job | What runs against RustFS |
| --- | --- |
| `tables` | boto3 Create/Get/List/DeleteTableBucket. The [AWS Labs generators](https://github.com/awslabs/conformance-tests-apache-iceberg) supply 17 minimal v2 cases from `simple.yaml`. Each case writes 10 batches of 100 rows through signed PyIceberg REST and checks rows, schema, versions and snapshot ancestry. The [Apache verification fixture](https://github.com/apache/iceberg-verification/tree/main/reference-tables/v2/simple-append-parquet-data) supplies two Java-written Parquet inputs and historical scan expectations. |
| `catalog` | The [Apache REST Compatibility Kit](https://github.com/apache/iceberg/tree/main/open-api) runs 15 inherited `CatalogTests` methods. The subclass supplies an S3 warehouse location. The [AWS Labs S3 Tables Catalog](https://github.com/awslabs/s3-tables-catalog) separately probes native ListNamespaces after a signed SDK GetTableBucket succeeds on the same endpoint. |
| `spark` | Spark 4.0.1 and Iceberg 1.10.1 use signed REST and S3FileIO. A focused SQL workload checks exact rows after CTAS, MERGE, UPDATE and DELETE. This runs Spark locally on the worker and covers a subset of the SQL operations in the [Iceberg Spark project](https://github.com/apache/iceberg/tree/main/spark). |
| `vectors` | [VectorDBBench's S3 Vectors client](https://github.com/zilliztech/VectorDBBench/tree/main/vectordb_bench/backend/clients/s3_vectors) inserts and searches 768 seeded 32-dimensional rows. An [ANN-Benchmarks](https://github.com/erikbern/ann-benchmarks) adapter and recall metric check 64 queries across cosine and L2 with and without filters. Ordered IDs must match both [FAISS](https://github.com/facebookresearch/faiss) flat indexes and [Lance](https://github.com/lance-format/lance) exact scans at recall@10 of 1.0. |

The vector fixture exercises two insert batches and stays below the current
approximate-index threshold. Timings are diagnostic. This workload makes
no large-index recall, throughput or latency guarantee. It checks index
removal with ListIndexes. The runner discards the whole temporary bucket
because index retirement can outlast the visible index.

## Interpreting results

On RustFS v1.1.0, 11 of the 15 selected RCK tests pass. Four Java assertions
expect different English messages for missing or duplicate namespaces and
tables. The report keeps these in `message_differences`, separate from passed
checks. Only the recorded assertion text is classified this way. Missing
results, skips, unexpected errors and new differences fail the run.

The [RustFS support matrix](https://github.com/rustfs/rustfs/blob/main/docs/architecture/s3-tables-support-matrix.md)
limits the native AWS S3 Tables API to table-bucket operations. The plug-in
probe records ListNamespaces HTTP 400 (nightly `54d106b`) or 403 (v1.1.0)
as incompatible and emits a warning. Other errors and failed bucket
lookups fail the job. Success on this single probe does not certify the
entire native catalog. A green regression run can contain these explicit
compatibility warnings.

## Reproduce a job

Use Python 3.12 in a fresh virtual environment per job and JDK 21 for
`catalog` and `spark`. From the repository root, set `RUSTFS_BINARY` to the
local RustFS executable. For the fixture repositories, use the exact
revisions and checkout paths in the workflow.

```bash
suite=tables  # tables, catalog, spark or vectors
export REPORT_DIR="$PWD/reports"
export ICEBERG_CONFORMANCE_DIR="$PWD/upstream/conformance"
export ICEBERG_VERIFICATION_DIR="$PWD/upstream/verification"
export PYTHONPATH="$PWD/upstream/ann-benchmarks"
python -m pip install -r "scripts/weekly_data/requirements-$suite.txt"
if [[ "$suite" == vectors ]]; then
  python -m pip install --no-deps vectordb-bench==2.0.0
fi
python scripts/weekly_data/run.py python "scripts/weekly_data/$suite.py"
```

The launcher uses `127.0.0.1:19119`. Run one job at a time locally.
The Java jobs fetch and verify pinned Maven Central artifacts.
