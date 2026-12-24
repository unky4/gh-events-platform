import os
from datetime import timedelta

from gh_events.bronze import maintenance, write
from gh_events.ingest.models import Status

from .conftest import NOW, rows, utc

D = utc(2026, 12, 22).date()
HOURS = [utc(2026, 12, 22, h) for h in range(24)] + [utc(2026, 12, 23, h) for h in range(3)]


def live(spark, lake, hours):
    """Like the live path: one run per hour → one small file per hour."""
    for h in hours:
        lake.land_events(h, 2, offset=h.hour * 10 + h.day * 1000)
        write.build(spark, lake.bronze)


def test_settled_rule_missing_hour_counts_unfinished_window_does_not():
    raw = {}
    from gh_events.ingest.models import ManifestRecord
    for h in HOURS:
        raw[h] = ManifestRecord(hour=h, status=Status.DONE)
    raw[utc(2026, 12, 22, 7)] = ManifestRecord(hour=utc(2026, 12, 22, 7), status=Status.MISSING)
    assert maintenance.is_settled(D, raw, NOW)
    raw[utc(2026, 12, 23, 2)] = ManifestRecord(hour=utc(2026, 12, 23, 2), status=Status.FAILED)  # inside +2 h
    assert not maintenance.is_settled(D, raw, NOW)
    assert maintenance.is_settled(D, raw, NOW + timedelta(days=8))  # fallback


def test_settled_day_with_small_files_is_compacted(spark, lake):
    live(spark, lake, HOURS[:6])
    assert maintenance.small_file_days(spark, lake.bronze)[D] == 6
    before = sorted(r.id for r in rows(spark, lake.bronze.events))
    settled = {h: lake.raw.get(h) or lake.land(h, [], status=Status.MISSING) for h in HOURS}
    assert maintenance.compact(spark, lake.bronze, settled, NOW) == [D]
    assert D not in maintenance.small_file_days(spark, lake.bronze)
    assert sorted(r.id for r in rows(spark, lake.bronze.events)) == before


def test_unsettled_day_is_left_alone(spark, lake):
    live(spark, lake, HOURS[:3])
    assert maintenance.compact(spark, lake.bronze, lake.raw, NOW) == []  # hours 03..23 unknown
    assert maintenance.small_file_days(spark, lake.bronze)[D] == 3


def test_expire_and_orphans(spark, lake):
    live(spark, lake, HOURS[:3])
    events = lake.bronze.events
    data = lake.bronze.lakehouse / "warehouse" / lake.bronze.namespace / "events" / "data"
    old, young = data / "orphan-old.parquet", data / "orphan-young.parquet"
    for p in (old, young):
        p.write_bytes(b"x")
    four_days_ago = (NOW - timedelta(days=4)).timestamp()
    os.utime(old, (four_days_ago, four_days_ago))
    removed = maintenance.remove_orphans(spark, lake.bronze, events, NOW)
    assert [os.path.basename(p) for p in removed] == ["orphan-old.parquet"] and young.exists()

    maintenance.expire_snapshots(spark, lake.bronze, events, NOW + timedelta(days=30))
    assert spark.sql(f"SELECT count(*) AS n FROM {events}.snapshots").collect()[0]["n"] == 1
    assert len(rows(spark, events)) == 6
