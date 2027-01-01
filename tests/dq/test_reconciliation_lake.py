"""The reconciliation on a tiny real lake: raw → bronze → silver, then damage it and see what the recount says."""

import uuid
from datetime import UTC, datetime, timedelta

import pytest

from gh_events.bronze import write
from gh_events.dq import reconciliation as rec
from gh_events.ingest.models import Status
from tests.bronze.conftest import event
from tests.silver.conftest import DAY, H


@pytest.fixture
def table(spark):
    return f"local.dq_{uuid.uuid4().hex[:10]}.reconciliation_hourly"


def built(sl):
    sl.lake.land_events(H, 5)
    sl.lake.land(
        H + timedelta(hours=1), [event(50 + i, H + timedelta(hours=1, minutes=i)) for i in range(4)] + ["not json"]
    )
    sl.lake.land(H + timedelta(hours=2), [], status=Status.MISSING)
    sl.bronze([H, H + timedelta(hours=1)])
    assert sl.run()["outcome"] == "published"
    return sl


def recount(sl, table):
    return rec.run(sl.spark, sl.silver, dict(sl.lake.raw), [DAY], table=table)


def status(sl, table, hour):
    row = sl.spark.sql(f"SELECT * FROM {table} WHERE hour = timestamp'{hour:%Y-%m-%d %H:00:00}'").first()
    return row.status, row


def test_a_clean_lake_adds_up(sl, table):
    built(sl)
    r = recount(sl, table)
    assert r.checked == 24 and not r.problems and not r.repair_days
    s, row = status(sl, table, H + timedelta(hours=1))
    assert s == "ok" and (row.raw_lines, row.bronze_rows, row.bronze_quarantined, row.silver_rows) == (5, 4, 1, 4)
    assert status(sl, table, H + timedelta(hours=2))[0] == "missing_at_source"
    assert status(sl, table, H + timedelta(hours=5))[0] == "pending"  # never landed: nothing to check yet


def test_rerun_replaces_the_days_rows(sl, table):
    built(sl)
    recount(sl, table)
    recount(sl, table)
    assert sl.spark.table(table).count() == 24


def test_deleted_silver_rows_mismatch_then_untrusted_if_the_rebuild_does_not_fix_it(sl, table):
    built(sl)
    sl.spark.sql(f"DELETE FROM {sl.silver.table('events')} WHERE event_id = 1001")
    r = recount(sl, table)
    assert r.repair_days == [DAY.isoformat()]
    assert status(sl, table, H)[0] == "mismatch"

    r = recount(sl, table)  # nobody rebuilt the day
    assert status(sl, table, H)[0] == "untrusted_after_rebuild" and r.newly_untrusted and not r.repair_days

    sl.spark.sql(f"DELETE FROM {sl.silver.table('events')} WHERE true")  # the real repair: rebuild silver
    sl.run()
    recount(sl, table)
    s, row = status(sl, table, H)
    assert s == "ok" and row.rebuild_attempts == 0


def test_deleted_bronze_rows_fail_r1(sl, table):
    built(sl)
    sl.spark.sql(f"DELETE FROM {sl.lake.bronze.events} WHERE id = '1001'")
    recount(sl, table)
    s, row = status(sl, table, H)
    assert s == "mismatch" and "R1" in row.detail


def test_republished_raw_hour_is_stale_until_rebuilt(sl, table):
    built(sl)
    sl.lake.land_events(H, 6)  # new content, new SHA-256
    recount(sl, table)
    assert status(sl, table, H)[0] == "stale"
    write.rebuild(sl.spark, sl.lake.bronze, [H])
    sl.run()
    recount(sl, table)
    assert status(sl, table, H)[0] == "ok"


def test_gold_built_from_an_older_silver_day_is_reported(sl, spark):
    built(sl)
    gold = f"local.g_{uuid.uuid4().hex[:8]}.int_event_type_daily"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {gold.rsplit('.', 1)[0]}")
    spark.sql(
        f"CREATE TABLE {gold} (day DATE, event_type STRING, n_events BIGINT, bronze_input_hash STRING) USING iceberg"
    )
    assert rec.gold_stale_days(spark, sl.silver, gold, [DAY]) == [DAY]  # gold never built that day
    h = spark.sql(f"SELECT min(_bronze_input_hash) FROM {sl.silver.table('events')}").first()[0]
    spark.sql(f"INSERT INTO {gold} VALUES (DATE'{DAY}', 'PushEvent', 9, '{h}')")
    assert rec.gold_stale_days(spark, sl.silver, gold, [DAY]) == []


def test_cross_day_duplicate_ids_are_counted(sl, spark):
    built(sl)
    t = sl.silver.table("events")
    spark.sql(
        f"INSERT INTO {t} SELECT event_id, event_type, created_at + INTERVAL 1 DAY, actor_id, actor_login, "
        f"repo_id, repo_name, org_id, org_login, is_public, _source_hour, _source_line, _source_sha256, "
        f"_bronze_input_hash FROM {t} WHERE event_id = 1001"
    )
    assert rec.cross_day_duplicates(spark, sl.silver) == (1, [1001])


def test_a_day_recount_after_a_full_sweep_replaces_rows_in_place(sl, table):
    """Break it (M6): a full sweep writes one file; a later day recount must not need to delete whole files."""
    built(sl)
    rec.run(sl.spark, sl.silver, dict(sl.lake.raw), None, table=table)  # full sweep: the 3 known hours, one file
    sl.spark.sql(f"DELETE FROM {sl.silver.table('events')} WHERE event_id = 1001")
    recount(sl, table)  # used to fail: "Cannot delete file where some, but not all, rows match filter"
    assert sl.spark.table(table).count() == 24  # the 3 rows updated in place, the day's other 21 hours added
    assert status(sl, table, H)[0] == "mismatch"
    assert status(sl, table, H + timedelta(hours=1))[0] == "ok"  # only the hour that lost a row is flagged


def test_a_manual_delete_is_found_from_the_commit_history(sl, table):
    """Break it (M6): a DELETE outside the pipeline leaves no Dagster event; Iceberg's commit history still names
    the day it touched."""
    built(sl)
    recount(sl, table)
    since = datetime.now(UTC)
    assert rec.changed_days_from_commits(sl.spark, sl.silver, since) == set()
    sl.spark.sql(f"DELETE FROM {sl.silver.table('events')} WHERE event_id = 1001")
    assert rec.changed_days_from_commits(sl.spark, sl.silver, since) == {DAY}
