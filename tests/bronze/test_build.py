from datetime import timedelta

import duckdb

from gh_events.bronze import reconcile
from gh_events.bronze.ledger import Ledger
from gh_events.bronze.write import build_day
from gh_events.ingest.models import Status

from .conftest import NOW, event, utc

DAY = [utc(2024, 3, 14, h) for h in range(3)]


def build(lake, tables, hours, batch_bytes=10**12):
    events, quarantine = tables
    return build_day(events, quarantine, lake.raw, hours, lake.raw_path, NOW, batch_bytes=batch_bytes)


def rows(table, where="true"):
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'; INSTALL iceberg; LOAD iceberg")
    table.refresh()
    if table.current_snapshot() is None:
        return []
    return con.sql(f"SELECT * FROM iceberg_scan('{table.metadata_location}') WHERE {where} ORDER BY 1").fetchall()


def test_build_day_writes_rows_quarantine_and_ledger_facts(lake, tables):
    for h in DAY:
        lake.land_events(h, 5, offset=h.hour * 100)
    lake.land(utc(2024, 3, 14, 3), [event(900, utc(2024, 3, 14, 3)), "garbage"])
    result = build(lake, tables, DAY + [utc(2024, 3, 14, 3)])
    assert len(rows(tables[0])) == 16 and len(rows(tables[1])) == 1
    assert {r.hour: (r.row_count, r.quarantined_count) for r in result.written}[utc(2024, 3, 14, 3)] == (1, 1)
    assert not result.failed


def test_rebuilding_the_same_hours_changes_nothing(lake, tables):
    for h in DAY:
        lake.land_events(h, 5, offset=h.hour * 100)
    build(lake, tables, DAY)
    before = rows(tables[0])
    build(lake, tables, DAY)  # re-run: replace by _source_hour
    after = rows(tables[0])
    assert len(after) == len(before) == 15
    assert [r[0] for r in after] == [r[0] for r in before]  # same events, no duplicates


def test_size_batched_appends_still_land_as_one_day(lake, tables):
    for h in DAY:
        lake.land_events(h, 50, offset=h.hour * 100)
    build(lake, tables, DAY, batch_bytes=1)  # force one append per hour inside the single commit
    assert len(rows(tables[0])) == 150
    files = tables[0].inspect.files().num_rows
    assert files == 3  # one per append


def test_stray_event_goes_to_the_previous_day_and_survives_its_rebuild(lake, tables):
    next_hour = utc(2024, 3, 15, 0)
    lake.land_events(DAY[0], 2)
    lake.land(next_hour, [event(500, utc(2024, 3, 14, 23, 59, 58)), event(501, utc(2024, 3, 15, 0, 5))])
    build(lake, tables, [DAY[0]])
    build(lake, tables, [next_hour])
    parts = {p["partition"]["created_day"].isoformat(): p["record_count"]
             for p in tables[0].inspect.partitions().to_pylist()}
    assert parts == {"2024-03-14": 3, "2024-03-15": 1}
    build(lake, tables, [DAY[0]])  # re-running day 14 must not wipe the stray row from file 15T00
    assert [r[0] for r in rows(tables[0], "created_at < '2024-03-15'")] == ["1000", "1001", "1500"]


def test_reconcile_builds_new_rebuilds_changed_and_flags_vanished(lake, tables):
    for h in DAY:
        lake.land_events(h, 3, offset=h.hour * 100)
    ledger = Ledger(lake.root)
    ledger.record(build(lake, tables, DAY).written)
    assert reconcile.plan(lake.raw, ledger.all()).todo == []  # nothing to do on a re-run

    lake.land(DAY[1], [event(7, DAY[1])])  # republished with different content → new sha
    lake.land(DAY[2], [], status=Status.MISSING)  # raw says the hour is gone
    new = utc(2024, 3, 14, 4)
    lake.land_events(new, 2)
    plan = reconcile.plan(lake.raw, ledger.all())
    assert plan.build == [new] and plan.rebuild == [DAY[1]]
    assert [h for h, _ in plan.flagged] == [DAY[2]]

    for hours in plan.by_day().values():
        ledger.record(build(lake, tables, hours).written)
    assert len(rows(tables[0], f"_source_hour = TIMESTAMPTZ '{DAY[1].isoformat()}'")) == 1  # replaced
    assert len(rows(tables[0], f"_source_hour = TIMESTAMPTZ '{DAY[2].isoformat()}'")) == 3  # kept, only flagged


def test_a_bad_hour_fails_alone_and_the_rest_of_the_day_lands(lake, tables):
    for h in DAY:
        lake.land_events(h, 3, offset=h.hour * 100)
    lake.raw[DAY[1]] = lake.raw[DAY[1]].evolve(line_count=99)  # manifest disagrees with the file
    result = build(lake, tables, DAY)
    assert list(result.failed) == [DAY[1]]
    assert sorted(r.hour for r in result.written) == [DAY[0], DAY[2]]
    assert len(rows(tables[0])) == 6


def test_ledger_rebuilds_from_the_table(lake, tables):
    for h in DAY:
        lake.land_events(h, 4, offset=h.hour * 100)
    lake.land(utc(2024, 3, 14, 3), [event(900, utc(2024, 3, 14, 3), extra_key=1), "garbage"])
    ledger = Ledger(lake.root)
    ledger.record(build(lake, tables, DAY + [utc(2024, 3, 14, 3)]).written)
    before = {h: (r.sha256, r.row_count, r.quarantined_count, r.rescued_count) for h, r in ledger.all().items()}
    assert ledger.rebuild(*tables, NOW + timedelta(hours=1)) == 4
    after = {h: (r.sha256, r.row_count, r.quarantined_count, r.rescued_count) for h, r in ledger.all().items()}
    assert after == before
