"""The Spark session for bronze: local mode, Iceberg, JDBC catalog on the SQLite file (ADR-0009).

The catalog file is shared: DuckDB and PyIceberg can read the same tables.
The two jars are downloaded once by Spark (Ivy cache in ~/.ivy2) and are pinned here with PySpark 4.1.
"""

from __future__ import annotations

import os
import sys
import time
from pathlib import Path

from pyspark.sql import SparkSession

from gh_events.bronze.schema import CATALOG

ICEBERG_RUNTIME = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0"
SQLITE_JDBC = "org.xerial:sqlite-jdbc:3.49.1.0"


def build_session(lakehouse: Path, master: str = "local[*]", driver_memory: str = "16g",
                  shuffle_partitions: int | None = None, app: str = "gh-bronze",
                  local_dir: Path | None = None, catalog_v1: bool = False) -> SparkSession:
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
    lakehouse.mkdir(parents=True, exist_ok=True)
    (lakehouse / "warehouse").mkdir(exist_ok=True)
    builder = (
        SparkSession.builder.master(master).appName(app)
        .config("spark.jars.packages", f"{ICEBERG_RUNTIME},{SQLITE_JDBC}")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.type", "jdbc")
        .config(f"spark.sql.catalog.{CATALOG}.uri", f"jdbc:sqlite:{lakehouse / 'catalog.db'}")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", f"file://{lakehouse / 'warehouse'}")
        # no table cache: foreachBatch writes through a cloned session, and other engines share this catalog
        .config(f"spark.sql.catalog.{CATALOG}.cache-enabled", "false")
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if catalog_v1:
        builder = builder.config(f"spark.sql.catalog.{CATALOG}.jdbc.schema-version", "V1")
    if local_dir:
        local_dir.mkdir(parents=True, exist_ok=True)
        builder = builder.config("spark.local.dir", str(local_dir))
    if shuffle_partitions:
        builder = builder.config("spark.sql.shuffle.partitions", str(shuffle_partitions))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
