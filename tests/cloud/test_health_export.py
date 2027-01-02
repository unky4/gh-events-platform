"""The health export on a local lake (ADR-0040): volume kept in dq, health_hourly published behind LATEST."""

from datetime import UTC, date, datetime, timedelta

from gh_events.cloud import export_health
from gh_events.cloud_window import CloudWindow
from gh_events.dq.health import VOLUME_TABLE
from gh_events.ingest.models import ManifestRecord, Status
from gh_events.ingest.storage import open_storage

NOW = datetime(2026, 12, 30, 2, 30, tzinfo=UTC)


def test_health_is_exported_and_rerunning_it_replaces_not_appends(spark, tmp_path):
    window = CloudWindow(date(2025, 12, 1), date(2025, 12, 1), live_days=1)
    hour = datetime(2026, 12, 29, 10, tzinfo=UTC)
    records = {hour: ManifestRecord(hour, Status.DONE, line_count=5000, bytes=1, ingested_at=hour + timedelta(hours=1))}
    storage = open_storage(tmp_path)

    for run in ("20261230T023000-aaaaaa", "20261231T023000-bbbbbb"):
        exported = export_health(spark, storage, str(tmp_path), run, window, records, NOW)

    assert exported == ["health_hourly"]  # no gold in this lake: health_type_hourly is skipped, not failed
    assert storage.read_bytes("serving/health_hourly/LATEST") == b"run=20261231T023000-bbbbbb\n"
    # Spark, not pyarrow: pyarrow isn't a declared dependency of every CI shard
    rows = spark.read.parquet(str(tmp_path / "serving" / "health_hourly" / "run=20261231T023000-bbbbbb")).collect()
    expected_hours = 24 + 26  # 2025-12-01, then 2026-12-29 00:00 … 2026-12-30 01:00
    assert len(rows) == expected_hours
    row = [r.asDict() for r in rows if r["hour"] == hour.replace(tzinfo=None)][0]
    assert (row["raw_status"], row["raw_lines"], row["lag_minutes"], row["trusted"]) == ("done", 5000, 0.0, False)
    assert spark.table(VOLUME_TABLE).count() == expected_hours  # replaced on the rerun, not doubled
