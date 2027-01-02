"""Download the serving tables the dashboard reads (ADR-0040): for each table, the run its LATEST pointer names.

    python dashboard/fetch_serving.py --bucket <data bucket> [--out dashboard/data]

Reads ``serving/<table>/LATEST`` (one line, ``run=<id>``), then every Parquet file under that run, into
``<out>/<table>/``. The pointer is read first and the run is immutable, so a build never mixes two exports.
A table without a pointer (not exported yet) is skipped with a warning; the pages show it as missing.
Writes ``<out>/_runs.json``: which run each table came from, for the "data as of" stamp.
"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from pathlib import Path

import boto3
from botocore.exceptions import ClientError

TABLES = (
    "mart_q1_ai_monthly",
    "mart_q2_issue_response_monthly",
    "mart_q3_repo_month",
    "health_hourly",
    "health_type_hourly",
)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--bucket", required=True)
    p.add_argument("--out", type=Path, default=Path(__file__).parent / "data")
    args = p.parse_args(argv)

    s3 = boto3.client("s3")
    args.out.mkdir(parents=True, exist_ok=True)
    runs = {}
    for table in TABLES:
        try:
            pointer = s3.get_object(Bucket=args.bucket, Key=f"serving/{table}/LATEST")["Body"].read().decode().strip()
        except ClientError as e:
            if e.response["Error"]["Code"] in ("NoSuchKey", "404"):
                print(f"warning: {table} has no LATEST pointer yet, skipped", file=sys.stderr)
                continue
            raise
        prefix = f"serving/{table}/{pointer}/"
        keys = [
            o["Key"]
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=args.bucket, Prefix=prefix)
            for o in page.get("Contents", [])
            if o["Key"].endswith(".parquet")
        ]
        if not keys:
            print(f"error: {table}: {pointer} has no Parquet files", file=sys.stderr)
            return 1
        dest = args.out / table
        shutil.rmtree(dest, ignore_errors=True)
        dest.mkdir(parents=True)
        for k in keys:
            s3.download_file(args.bucket, k, str(dest / k.rsplit("/", 1)[1]))
        runs[table] = pointer.removeprefix("run=")
        print(f"{table}: {pointer}, {len(keys)} file(s)")
    (args.out / "_runs.json").write_text(json.dumps(runs, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
