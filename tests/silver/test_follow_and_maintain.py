"""Silver following bronze (``silver.follow``) and silver maintenance."""

from __future__ import annotations

import os
from datetime import date, timedelta

from gh_events.bronze import write
from gh_events.ingest.models import Status
from gh_events.ingest.run import utc_now
from gh_events.silver import build, follow, maintenance

from .conftest import push_v1, utc

D = date(2024, 3, 14)
D22, D23, N00, N01 = utc(2024, 3, 14, 22), utc(2024, 3, 14, 23), utc(2024, 3, 15, 0), utc(2024, 3, 15, 1)


def land_in_order(sl, hours_events):
    """Land raw hours with increasing mtimes: the bronze stream takes files oldest first."""
    t = 1_700_000_000
    for i, (hour, events) in enumerate(hours_events):
        sl.lake.land(hour, events)
        path = sl.lake.storage.path(write.keys.raw_key(hour))
        os.utime(path, (t + i, t + i))


def follower(sl):
    f = follow.Follower(sl.spark, sl.silver, sl.contract, sl.lake.raw)
    built = []
    real = build.run_day

    def spy(spark, silver, contract, day):
        built.append((day, sorted(h for h in f.present)))
        return real(spark, silver, contract, day)

    return f, built, spy


def test_input_hours_and_completeness_ignore_hours_the_source_never_published():
    assert follow.input_hours(D)[0] == utc(2024, 3, 13, 23) and follow.input_hours(D)[-1] == N00
    assert follow.days_touched([N00]) == {date(2024, 3, 14), date(2024, 3, 15)}  # D+1 00 of D, 00 of D+1
    assert follow.days_touched([D23]) == {date(2024, 3, 14), date(2024, 3, 15)}  # 23 of D, D-1 23 of D+1


def test_day_is_built_once_its_last_input_hour_is_in_bronze_and_matches_a_plain_build(sl, monkeypatch):
    land_in_order(
        sl,
        [
            (D22, [push_v1(1, D22)]),
            (D23, [push_v1(2, D23)]),
            (
                N00,
                [push_v1(3, N00), push_v1(4, D23 + timedelta(minutes=59))],
            ),  # a stray event of day D in the next file
            (N01, [push_v1(5, N01)]),
        ],
    )
    sl.lake.land(utc(2024, 3, 14, 3), [], status=Status.MISSING)  # a source gap doesn't hold the day back
    f, built, spy = follower(sl)
    monkeypatch.setattr(build, "run_day", spy)
    f.start()
    write.build(sl.spark, sl.lake.bronze, max_files_per_batch=1, on_batch=f.on_batch)

    days = [d for d, _ in built]
    assert days == [D, date(2024, 3, 15)]
    assert N00 in built[0][1] and N01 not in built[0][1]  # D waited for D+1 00, not longer
    assert sorted(r.event_id for r in sl.rows("events", f"to_date(created_at) = DATE '{D}'")) == [1001, 1002, 1004]
    assert build.plan(sl.spark, sl.silver) == []  # nothing left for the final pass

    # a re-run of the same raw files rebuilds bronze, but silver input is unchanged: no silver day rebuilt
    f2, built2, spy2 = follower(sl)
    monkeypatch.setattr(build, "run_day", spy2)
    f2.start()
    write.rebuild(sl.spark, sl.lake.bronze, [D22, D23, N00, N01])
    f2.on_batch([D22, D23, N00, N01])
    assert built2 == []


def test_a_failing_silver_day_never_stops_bronze_and_the_final_pass_heals_it(sl, monkeypatch):
    land_in_order(sl, [(D23, [push_v1(1, D23)]), (N00, [push_v1(2, N00)])])
    f = follow.Follower(sl.spark, sl.silver, sl.contract, sl.lake.raw)
    real = build.run_day

    def boom(*a):
        raise RuntimeError("disk full")

    monkeypatch.setattr(build, "run_day", boom)
    f.start()
    write.build(sl.spark, sl.lake.bronze, max_files_per_batch=1, on_batch=f.on_batch)
    assert f.failed >= 1 and f.built == 0
    assert len(sl.spark.table(sl.lake.bronze.events).collect()) == 2  # bronze finished

    monkeypatch.setattr(build, "run_day", real)
    assert build.plan(sl.spark, sl.silver) == [D, date(2024, 3, 15)]
    build.build(sl.spark, sl.silver, sl.contract)
    assert build.plan(sl.spark, sl.silver) == []


def test_maintenance_expires_snapshots_removes_orphans_and_compacts_the_log_tables(sl):
    land_in_order(sl, [(D23, [push_v1(1, D23)]), (N00, [push_v1(2, N00)])])
    sl.bronze()
    for _ in range(3):
        build.run_day(sl.spark, sl.silver, sl.contract, D)  # 3 rebuilds: 3 snapshots, 3 small run-log files
    assert maintenance.small_files(sl.spark, sl.silver.table("runs")) == 3  # one file per append, not one per core
    events = sl.silver.table("events")
    data = sl.silver.lakehouse / "warehouse" / sl.silver.namespace / "events" / "data"
    orphan = data / "orphan-from-killed-run.parquet"
    orphan.write_bytes(b"x")
    four_days_ago = (utc_now() - timedelta(days=4)).timestamp()
    os.utime(orphan, (four_days_ago, four_days_ago))  # older than the 3-day guard
    now = utc_now()  # Iceberg refuses an orphan cut-off later than real time minus 24 h

    dry = maintenance.maintain(sl.spark, sl.silver, sl.contract, now, dry_run=True)
    assert dry["orphans"] == 1 and orphan.exists()

    maintenance.MIN_SMALL_FILES, old = 3, maintenance.MIN_SMALL_FILES
    try:
        report = maintenance.maintain(sl.spark, sl.silver, sl.contract, now, retention=timedelta(0))
    finally:
        maintenance.MIN_SMALL_FILES = old
    assert report["orphans"] == 1 and not orphan.exists()
    assert maintenance.small_files(sl.spark, sl.silver.table("audit")) <= 1
    assert "runs" in report["compacted"]
    assert sl.spark.sql(f"SELECT count(*) AS n FROM {sl.silver.table('runs')}.files").first()["n"] == 1
    assert sl.spark.sql(f"SELECT count(*) AS n FROM {events}.snapshots").first()["n"] == 1
    assert [r.event_id for r in sl.rows("events")] == [1001]  # data unchanged
    assert D not in build.plan(sl.spark, sl.silver)  # still up to date


def test_tables_delete_old_metadata_files_at_commit(sl):
    props = dict(sl.spark.sql(f"SHOW TBLPROPERTIES {sl.silver.table('events')}").collect())
    assert props["write.metadata.delete-after-commit.enabled"] == "true"
