"""Build the CI fixture lake (ADR-0037): land the fixture hours, run the real pipeline, then dbt on the result.

    python -m tests.fixtures.gold.build_lake --root data/fixture-lake            # raw + bronze + silver
    python -m tests.fixtures.gold.build_lake --root data/fixture-lake --dbt      # ... then dbt (models, data tests,
                                                                                 # fixture assertions, unit tests)

The raw zone is written the way ingest writes it (raw key + manifest record), so the pipeline sees an ordinary lake;
the download itself is covered by the ingest tests. The root must be new or empty: every run starts clean.
"""

from __future__ import annotations

import argparse
import gzip
import io
import json
import os
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

from gh_events import pipeline
from gh_events.ingest import keys
from gh_events.ingest.ingest import write_record
from gh_events.ingest.models import ManifestRecord, Status
from gh_events.ingest.storage import LocalStorage
from gh_events.ingest.validate import validate_stream
from tests.fixtures.gold.events import HOURS

REPO = Path(__file__).resolve().parents[3]
INGESTED_AT = datetime(2026, 2, 10, 13, tzinfo=UTC)  # fixed, so every build is byte-identical


def land(root: Path) -> None:
    storage = LocalStorage(root)
    for hour, events in HOURS.items():
        body = gzip.compress(("\n".join(json.dumps(e) for e in events) + "\n").encode(), mtime=0)
        path = storage.path(keys.raw_key(hour))
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(body)
        facts = validate_stream(io.BytesIO(body))
        write_record(
            storage,
            ManifestRecord(
                hour=hour,
                status=Status.DONE,
                bytes=facts.bytes,
                line_count=facts.line_count,
                sha256=facts.sha256,
                ingested_at=INGESTED_AT,
                last_checked_at=INGESTED_AT,
            ),
        )


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--root", type=Path, required=True)
    p.add_argument("--dbt", action="store_true", help="also run `dbt build` with the fixture assertions")
    p.add_argument("--driver-memory", default="2g")
    args = p.parse_args(argv)
    root = args.root.resolve()
    if root.exists() and any(root.iterdir()):
        p.error(f"{root} is not empty: the fixture lake is always built from scratch")
    root.mkdir(parents=True, exist_ok=True)
    spark_tmp = root / "spark-tmp"

    land(root)
    rc = pipeline.main(
        [
            "--root",
            str(root),
            "--driver-memory",
            args.driver_memory,
            "--spark-tmp",
            str(spark_tmp),
            "run",
            "--no-maintain",
        ]
    )
    if rc or not args.dbt:
        return rc
    env = {
        **os.environ,
        "GH_DBT_LAKEHOUSE": str(root / "lakehouse"),
        "GH_SPARK_TMP": str(spark_tmp),
        "GH_DBT_DRIVER_MEMORY": args.driver_memory,
        "GH_DBT_SHUFFLE_PARTITIONS": "2",
        "DO_NOT_TRACK": "1",
    }
    dbt = [str(Path(sys.executable).parent / "dbt")]
    common = ["--target", "dev", "--profiles-dir", ".", "--vars", "{fixture: true}"]
    # dbt runs a unit test before its model, and a unit test of an incremental model reads the model's table, which a
    # fresh lake doesn't have yet (prod always does). So: models + data tests first, then the unit tests.
    for step in (["build", "--exclude-resource-type", "unit_test"], ["test", "--resource-type", "unit_test"]):
        rc = subprocess.run(dbt + step + common, cwd=REPO / "dbt", env=env).returncode
        if rc:
            return rc
    return 0


if __name__ == "__main__":
    sys.exit(main())
