import os
from datetime import timedelta

import pyarrow as pa

from gh_events.bronze import maintenance
from gh_events.bronze.schema import EVENTS_ARROW
from gh_events.bronze.write import build_day
from gh_events.ingest.models import Status

from .conftest import NOW, utc

D = utc(2026, 12, 22).date()
HOURS = [utc(2026, 12, 22, h) for h in range(24)] + [utc(2026, 12, 23, h) for h in range(3)]


def live(lake, tables, hours):
    """Like the live path: one commit per hour → one small file per hour."""
    for h in hours:
        lake.land_events(h, 2, offset=h.hour * 10 + h.day * 1000)
        build_day(*tables, lake.raw, [h], lake.raw_path, NOW)


def count(table):
    table.refresh()
    return table.scan().to_arrow().num_rows


def test_settled_day_is_compacted_into_one_file(lake, tables):
    live(lake, tables, HOURS)
    events = tables[0]
    assert maintenance.small_file_days(events)[D] == 24
    rows_before = count(events)
    assert maintenance.compact(events, lake.raw, NOW) == [D]
    assert D not in maintenance.small_file_days(events)
    assert count(events) == rows_before


def test_missing_hour_does_not_block_but_unfinished_lateness_window_does(lake, tables):
    live(lake, tables, [h for h in HOURS if h != utc(2026, 12, 22, 7)])
    lake.land(utc(2026, 12, 22, 7), [], status=Status.MISSING)
    assert maintenance.is_settled(D, lake.raw, NOW)
    lake.land(utc(2026, 12, 23, 2), [], status=Status.FAILED)  # inside D+1 00:00 + 2 h
    assert not maintenance.is_settled(D, lake.raw, NOW)
    assert maintenance.compact(tables[0], lake.raw, NOW) == []
    assert maintenance.is_settled(D, lake.raw, NOW + timedelta(days=8))  # fallback


def test_compaction_aborts_instead_of_losing_a_concurrent_write(lake, tables):
    live(lake, tables, HOURS[:3])
    events = tables[0]
    compactor_view = events.catalog.load_table(events.name())
    late = pa.Table.from_pylist([dict(id="LATE", type="PushEvent", created_at=utc(2026, 12, 22, 5),
                                      _source_hour=utc(2026, 12, 22, 5))], schema=EVENTS_ARROW)
    events.append(late)  # live lands hour 05 after the compactor loaded the table

    assert maintenance.compact_day(compactor_view, D) is False
    ids = events.catalog.load_table(events.name()).scan().to_arrow().column("id").to_pylist()
    assert "LATE" in ids and len(ids) == 7


def test_expire_keeps_the_current_snapshot(lake, tables):
    live(lake, tables, HOURS[:3])
    events = tables[0]
    assert len(events.snapshots()) > 1
    maintenance.expire_snapshots(events, NOW + timedelta(days=30))
    assert len(events.snapshots()) == 1 and count(events) == 6


def test_orphans_older_than_the_min_age_are_removed_and_referenced_files_kept(lake, tables):
    live(lake, tables, HOURS[:2])
    events = tables[0]
    data = maintenance._local(events.location()) / "data"
    old, young = data / "orphan-old.parquet", data / "orphan-young.parquet"
    for p in (old, young):
        p.write_bytes(b"x")
    four_days_ago = (NOW - timedelta(days=4)).timestamp()
    os.utime(old, (four_days_ago, four_days_ago))
    os.utime(young, (NOW.timestamp(), NOW.timestamp()))
    for f in data.rglob("*.parquet"):  # make real files old too: they must survive because they're referenced
        if f not in (old, young):
            os.utime(f, (four_days_ago, four_days_ago))

    removed = maintenance.remove_orphans(events, NOW)
    assert removed == [old] and young.exists()
    assert count(events) == 4
