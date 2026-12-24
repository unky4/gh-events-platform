"""Fixtures: one local Spark session for all bronze tests; per test a fresh namespace and a tiny raw zone.

The Iceberg and SQLite jars must be in the Ivy cache (~/.ivy2), downloaded once by any first Spark run.
"""

from __future__ import annotations

import gzip
import json
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from gh_events.bronze.schema import Bronze, create_tables
from gh_events.bronze.spark import build_session
from gh_events.ingest import keys
from gh_events.ingest.ingest import write_record
from gh_events.ingest.models import ManifestRecord, Status
from gh_events.ingest.storage import LocalStorage
from gh_events.ingest.validate import validate_stream

NOW = datetime(2026, 12, 23, 12, tzinfo=timezone.utc)


def utc(y, m, d, h=0, minute=0, s=0):
    return datetime(y, m, d, h, minute, s, tzinfo=timezone.utc)


def event(i, created_at, **extra):
    e = {
        "id": str(1000 + i), "type": "PushEvent",
        "actor": {"id": i, "login": f"user{i}", "display_login": f"user{i}", "gravatar_id": "",
                  "url": "u", "avatar_url": "a"},
        "repo": {"id": 10 + i, "name": f"o/r{i}", "url": "u"},
        "payload": {"ref": "refs/heads/main", "size": 1},
        "public": True,
        "created_at": created_at.strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    e.update(extra)
    return e


class Lake:
    """A tiny raw zone plus manifest, and the bronze names for this test."""

    def __init__(self, raw_root, lakehouse, namespace):
        self.storage = LocalStorage(raw_root)
        self.bronze = Bronze(raw_root=raw_root, lakehouse=lakehouse, namespace=namespace)
        self.raw: dict[datetime, ManifestRecord] = {}

    def land(self, hour, lines, status=Status.DONE):
        """Write a raw hour file and its manifest record. ``lines``: dicts (events) or raw strings."""
        if status is not Status.DONE:
            rec = ManifestRecord(hour=hour, status=status, last_checked_at=NOW)
        else:
            text = "\n".join(json.dumps(x) if isinstance(x, dict) else x for x in lines) + "\n"
            path = self.storage.path(keys.raw_key(hour))
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(gzip.compress(text.encode()))
            with path.open("rb") as f:
                facts = validate_stream(f)
            rec = ManifestRecord(hour=hour, status=Status.DONE, bytes=facts.bytes, line_count=facts.line_count,
                                 sha256=facts.sha256, ingested_at=NOW, last_checked_at=NOW)
        write_record(self.storage, rec)
        self.raw[hour] = rec
        return rec

    def land_events(self, hour, n, offset=0):
        return self.land(hour, [event(offset + i, hour + timedelta(minutes=i % 60)) for i in range(n)])


@pytest.fixture(scope="session")
def lakehouse(tmp_path_factory):
    return tmp_path_factory.mktemp("lakehouse")


@pytest.fixture(scope="session")
def spark(lakehouse):
    session = build_session(lakehouse, master="local[2]", driver_memory="2g", shuffle_partitions=2, app="gh-bronze-tests")
    yield session
    session.stop()


@pytest.fixture
def lake(spark, lakehouse, tmp_path):
    lk = Lake(tmp_path, lakehouse, namespace="t_" + uuid.uuid4().hex[:10])
    create_tables(spark, lk.bronze)
    return lk


def rows(spark, table, where="true", order="1"):
    return spark.sql(f"SELECT * FROM {table} WHERE {where} ORDER BY {order}").collect()
