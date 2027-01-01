"""The Spark session for bronze: local mode, Iceberg, JDBC catalog on the SQLite file (ADR-0009).

The catalog file is shared: DuckDB and PyIceberg can read the same tables. ``GH_CATALOG_TYPE`` picks another catalog:

- ``glue`` (the cloud, ADR-0030): the AWS Glue Data Catalog, table files in S3 through Iceberg's S3FileIO. The
  lakehouse is then an ``s3://`` URI. Spark itself (raw files, streaming checkpoints) reaches S3 through Hadoop's S3A,
  mapped to the ``s3://`` scheme so every path has one spelling. No views (Glue's Iceberg catalog has none).
- ``hadoop``: Iceberg's filesystem catalog, for local experiments only. Not safe on S3, which has no atomic rename.

The jars are downloaded once by Spark (Ivy cache in ~/.ivy2) and are pinned here with PySpark 4.1 (Hadoop 3.4.2).
"""

from __future__ import annotations

import os
import re
import sys
import time
from pathlib import Path

from pyspark.sql import SparkSession

from gh_events.bronze.schema import CATALOG
from gh_events.ingest.storage import is_s3, join

ICEBERG_RUNTIME = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0"
SQLITE_JDBC = "org.xerial:sqlite-jdbc:3.49.1.0"
ICEBERG_AWS = "org.apache.iceberg:iceberg-aws-bundle:1.11.0"  # AWS SDK v2 for Glue and S3FileIO
HADOOP_AWS = "org.apache.hadoop:hadoop-aws:3.4.2"  # S3A; must match PySpark's Hadoop
# hadoop-aws pulls the full AWS SDK bundle (~600 MB); the Iceberg bundle carries most of what S3A uses, plus the
# transfer manager, which it lacks. Same SDK version as inside iceberg-aws-bundle 1.11.0 (2.44.4).
AWS_SDK_FULL_BUNDLE = "software.amazon.awssdk:bundle"
AWS_TRANSFER_MANAGER = "software.amazon.awssdk:s3-transfer-manager:2.44.4"
CATALOG_TYPES = ("jdbc", "hadoop", "glue")
PACKAGES = {
    "jdbc": [ICEBERG_RUNTIME, SQLITE_JDBC],
    "hadoop": [ICEBERG_RUNTIME],
    "glue": [ICEBERG_RUNTIME, ICEBERG_AWS, HADOOP_AWS, AWS_TRANSFER_MANAGER],
}


def catalog_type() -> str:
    """``jdbc`` (local, default), ``glue`` (cloud, ADR-0030) or ``hadoop`` (local experiments), from ``GH_CATALOG_TYPE``."""
    kind = os.environ.get("GH_CATALOG_TYPE", "jdbc")
    if kind not in CATALOG_TYPES:
        raise ValueError(f"GH_CATALOG_TYPE must be one of {CATALOG_TYPES}, not {kind!r}")
    return kind


TASK_MAX_FAILURES = 4  # as on a cluster (spark.task.maxFailures' default)


def with_task_retries(master: str, max_failures: int = TASK_MAX_FAILURES) -> str:
    """``local[N]`` → ``local[N,F]``. Local mode ignores ``spark.task.maxFailures`` and gives each task one attempt, so
    a single transient S3 error (a "Connection reset" mid-read) killed a whole cloud run (Break it, Module 7). The
    ``[threads,maxFailures]`` form is how local mode is told to retry. Other masters pass through unchanged."""
    m = re.fullmatch(r"local\[([^,\]]+)\]", master)
    return f"local[{m.group(1)},{max_failures}]" if m else master


def build_session(
    lakehouse: str | Path,
    master: str = "local[*]",
    driver_memory: str = "16g",
    shuffle_partitions: int | None = None,
    app: str = "gh-bronze",
    local_dir: Path | None = None,
    catalog_v1: bool = False,
) -> SparkSession:
    """``local_dir``: Spark's scratch space for shuffle and spill (default /tmp). A day needs several GB.

    ``catalog_v1``: use (and if needed migrate to) the JDBC catalog's V1 schema, which supports views. dbt's gold
    views need it (ADR-0015), so the orchestrator, which runs dbt too, asks for it. Migrating is one-way: back up
    an existing catalog.db first."""
    # PySpark converts timestamps to Python datetimes in the *process* time zone, not the session's.
    # Pin Python and the JVM to UTC so hours collected from Spark are UTC hours (else CET is off by one).
    os.environ["TZ"] = "UTC"
    time.tzset()
    # Spark's Python workers must run the same interpreter as the driver (else e.g. venv 3.12 vs system 3.13).
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    kind = catalog_type()
    if is_s3(lakehouse) != (kind == "glue"):
        raise ValueError(
            f"catalog {kind!r} with lakehouse {lakehouse!r}: glue needs an s3:// lakehouse, the others a local path"
        )
    if kind == "glue":
        warehouse = str(join(lakehouse, "warehouse"))
    else:
        lakehouse = Path(lakehouse).resolve()  # file:// URIs need an absolute path (a relative one is "Wrong FS")
        lakehouse.mkdir(parents=True, exist_ok=True)
        (lakehouse / "warehouse").mkdir(exist_ok=True)
        warehouse = f"file://{lakehouse / 'warehouse'}"
    builder = (
        SparkSession.builder.master(with_task_retries(master))
        .appName(app)
        .config("spark.jars.packages", ",".join(PACKAGES[kind]))
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.type", kind)
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", warehouse)
        # no table cache: foreachBatch writes through a cloned session, and other engines share this catalog
        .config(f"spark.sql.catalog.{CATALOG}.cache-enabled", "false")
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if kind == "jdbc":
        builder = builder.config(f"spark.sql.catalog.{CATALOG}.uri", f"jdbc:sqlite:{lakehouse / 'catalog.db'}")
    if kind == "glue":
        region = os.environ.get("AWS_REGION", "eu-west-2")
        builder = (
            builder.config("spark.jars.excludes", AWS_SDK_FULL_BUNDLE)
            .config(f"spark.sql.catalog.{CATALOG}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
            .config(f"spark.sql.catalog.{CATALOG}.client.region", region)
            .config("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config("spark.hadoop.fs.s3a.endpoint.region", region)
            # the SDK's default chain: env vars (a laptop after `aws configure export-credentials`) or the task role
            .config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider",
            )
        )
    if catalog_v1 and kind == "jdbc":
        builder = builder.config(f"spark.sql.catalog.{CATALOG}.jdbc.schema-version", "V1")
    if local_dir:
        local_dir.mkdir(parents=True, exist_ok=True)
        builder = builder.config("spark.local.dir", str(local_dir))
    if shuffle_partitions:
        builder = builder.config("spark.sql.shuffle.partitions", str(shuffle_partitions))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
