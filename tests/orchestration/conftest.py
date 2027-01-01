"""Orchestration tests: an ephemeral Dagster instance and a small partition range (no dbt, no Spark, no network)."""

from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
import pytest

from gh_events.ingest.ingest import write_record
from gh_events.ingest.models import ManifestRecord, Status
from gh_events.ingest.storage import LocalStorage
from gh_events.orchestration.assets import build_assets, hour_key
from gh_events.orchestration.resources import Lake, NoStorage, SparkSession
from gh_events.orchestration.settings import Settings


def utc(y, m, d, h=0):
    return datetime(y, m, d, h, tzinfo=UTC)


@pytest.fixture
def settings(tmp_path) -> Settings:
    return Settings(
        root=tmp_path / "lake", start=utc(2024, 3, 1), end=utc(2024, 3, 5, 23), spark_tmp=tmp_path / "spark"
    )


@pytest.fixture
def storage(settings) -> LocalStorage:
    return LocalStorage(Path(settings.root))


@pytest.fixture
def instance():
    with dg.instance_for_test() as inst:
        yield inst


@pytest.fixture
def lake_assets(settings):
    return build_assets(settings)


@pytest.fixture
def defs(settings, lake_assets):
    return dg.Definitions(
        assets=lake_assets,
        resources={
            "lake": Lake(root=str(settings.root)),
            "no_storage": NoStorage(),
            "spark": SparkSession(lakehouse=str(settings.root / "lakehouse")),
        },
    )


def record(storage, hour, status=Status.DONE, sha="a" * 64, line_count=10, **kw) -> ManifestRecord:
    return write_record(
        storage,
        ManifestRecord(
            hour=hour,
            status=status,
            sha256=sha if status is Status.DONE else None,
            line_count=line_count if status is Status.DONE else None,
            **kw,
        ),
    )


def report(instance, key, partitions, **metadata):
    for p in partitions:
        instance.report_runless_asset_event(dg.AssetMaterialization(asset_key=key, partition=p, metadata=metadata))


def day_hours(day: str) -> list[str]:
    y, m, d = map(int, day.split("-"))
    return [hour_key(utc(y, m, d, h)) for h in range(24)]
