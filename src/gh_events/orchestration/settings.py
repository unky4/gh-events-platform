"""Everything the orchestration reads from the environment, in one place.

    GH_EVENTS_ROOT     storage root: raw zone, manifest and lakehouse (same as every CLI)
    GH_ORCH_START      first hour the orchestrator manages (default 2015-01-01T00, ADR-0001)
    GH_ORCH_END        optional last hour: a dev environment with a few days of raw sets it, so the sensor never
                       tries to download the rest of history into it
    GH_DBT_TARGET      dbt profile target (dev | prod); gold is written to the lakehouse under GH_EVENTS_ROOT
    GH_SPARK_MEMORY    Spark driver memory for bronze/silver runs (default 16g)
    GH_BRONZE_SPARK_TMP  Spark scratch space, never the OS disk (default ./data/spark-tmp)
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from gh_events.bronze.cli import DEFAULT_SPARK_TMP
from gh_events.ingest.cli import DEFAULT_ROOT

REPO = Path(__file__).resolve().parents[3]
DBT_DIR = REPO / "dbt"


def _hour(text: str) -> datetime:
    return datetime.strptime(text, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)


@dataclass(frozen=True)
class Settings:
    root: Path
    start: datetime
    end: datetime | None = None
    dbt_target: str = "dev"
    spark_memory: str = "16g"
    spark_tmp: Path = Path(DEFAULT_SPARK_TMP)

    @classmethod
    def from_env(cls) -> Settings:
        env = os.environ
        return cls(
            root=Path(env.get("GH_EVENTS_ROOT", DEFAULT_ROOT)).resolve(),
            start=_hour(env.get("GH_ORCH_START", "2015-01-01T00")),
            end=_hour(env["GH_ORCH_END"]) if env.get("GH_ORCH_END") else None,
            dbt_target=env.get("GH_DBT_TARGET", "dev"),
            spark_memory=env.get("GH_SPARK_MEMORY", "16g"),
            spark_tmp=Path(env.get("GH_BRONZE_SPARK_TMP", REPO / DEFAULT_SPARK_TMP)).resolve(),
        )
