import json
from datetime import timezone

import pytest
from pyspark.sql import SparkSession

from gh_events.bronze import write
from gh_events.ingest.models import Status

from .conftest import NOW, event, rows, utc

H = utc(2024, 3, 14, 5)
DAY = [utc(2024, 3, 14, h) for h in range(3)]


def build(spark, lake, **kw):
    write.build(spark, lake.bronze, **kw)


def snapshots(spark, table):
    return spark.sql(f"SELECT count(*) AS n FROM {table}.snapshots").collect()[0]["n"]


# --- parsing rules (ADR-0008) ---------------------------------------------------------------------------

def test_envelope_is_typed_payload_kept_as_json_and_lineage_added(spark, lake):
    lake.land(H, [event(1, utc(2024, 3, 14, 5, 7))])
    build(spark, lake)
    r = rows(spark, lake.bronze.events)[0]
    assert (r.id, r.type, r.public) == ("1001", "PushEvent", True)
    assert r.created_at.replace(tzinfo=timezone.utc) == utc(2024, 3, 14, 5, 7)
    assert r.actor.id == 1 and r.actor.login == "user1" and r.repo.name == "o/r1"
    assert r.org is None
    assert json.loads(r.payload) == {"ref": "refs/heads/main", "size": 1}
    assert r._rescued is None
    assert r._source_hour.replace(tzinfo=timezone.utc) == H and r._source_sha256 == lake.raw[H].sha256


def test_2015_actor_without_display_login_is_null(spark, lake):
    e = event(1, utc(2015, 1, 1))
    del e["actor"]["display_login"]
    lake.land(utc(2015, 1, 1), [e])
    build(spark, lake)
    r = rows(spark, lake.bronze.events)[0]
    assert r.actor.display_login is None and r.actor.login == "user1"


def test_unknown_keys_are_rescued_not_dropped(spark, lake):
    e = event(1, H, actor_type="bot")
    e["repo"]["visibility"] = "public"
    lake.land(H, [e, event(2, H)])
    build(spark, lake)
    rescued = [r._rescued for r in rows(spark, lake.bronze.events)]
    assert json.loads(rescued[0]) == {"top": {"actor_type": "bot"}, "repo": {"visibility": "public"}}
    assert rescued[1] is None


def test_bad_lines_are_quarantined_with_a_reason(spark, lake):
    no_time = event(3, H)
    del no_time["created_at"]
    bad_actor = event(4, H)
    bad_actor["actor"]["id"] = "not-a-number"
    bad_time = event(6, H)
    bad_time["created_at"] = "yesterday"
    null_org = event(5, H, org=None)
    lake.land(H, [event(1, H), "{not json", no_time, bad_actor, null_org, bad_time])
    build(spark, lake)
    reasons = sorted(r.reason for r in rows(spark, lake.bronze.quarantine))
    assert reasons == ["invalid JSON", "missing created_at", "uncastable created_at", "uncastable value"]
    assert [r.id for r in rows(spark, lake.bronze.events)] == ["1001", "1005"]  # a JSON-null org is just NULL
    assert "{not json" in [r.line for r in rows(spark, lake.bronze.quarantine)]


# --- finding new files, idempotency (ADR-0009) -------------------------------------------------------------

def test_streaming_processes_only_new_files(spark, lake):
    for h in DAY[:2]:
        lake.land_events(h, 3, offset=h.hour * 100)
    build(spark, lake)
    assert len(rows(spark, lake.bronze.events)) == 6
    s = snapshots(spark, lake.bronze.events)
    build(spark, lake)  # nothing new: no commit
    assert snapshots(spark, lake.bronze.events) == s
    lake.land_events(DAY[2], 4, offset=200)
    build(spark, lake)
    summary = spark.sql(f"SELECT summary FROM {lake.bronze.events}.snapshots ORDER BY committed_at DESC LIMIT 1").collect()[0][0]
    assert summary.get("deleted-data-files", "0") == "0"  # a new hour rewrites no existing file (runtime filtering)
    assert len(rows(spark, lake.bronze.events)) == 10
    assert len(rows(spark, lake.bronze.events, f"_source_hour = TIMESTAMP '{DAY[2]:%Y-%m-%d %H:%M:%S}'")) == 4


def test_retried_batch_replaces_instead_of_duplicating(spark, lake):
    for h in DAY:
        lake.land_events(h, 3, offset=h.hour * 100)
    build(spark, lake)
    before = [r.id for r in rows(spark, lake.bronze.events, order="id")]
    write.rebuild(spark, lake.bronze, DAY)  # same hours again, like a batch retried after a crash
    assert [r.id for r in rows(spark, lake.bronze.events, order="id")] == before


def test_line_count_mismatch_fails_the_batch_and_writes_nothing(spark, lake):
    rec = lake.land_events(H, 3)
    from gh_events.ingest.ingest import write_record
    write_record(lake.storage, rec.evolve(line_count=99))
    with pytest.raises(write.BatchFailed, match="raw manifest says 99"):
        build(spark, lake)
    assert rows(spark, lake.bronze.events) == []


def test_file_without_a_done_manifest_record_fails_the_batch(spark, lake):
    lake.land_events(H, 2)
    lake.land(H, [], status=Status.CORRUPT)  # record now says corrupt, file still there
    with pytest.raises(write.BatchFailed, match="manifest says corrupt"):
        build(spark, lake)


def test_stray_event_goes_to_previous_day_and_survives_that_days_rebuild(spark, lake):
    nxt = utc(2024, 3, 15, 0)
    lake.land_events(DAY[0], 2)
    lake.land(nxt, [event(500, utc(2024, 3, 14, 23, 59, 58)), event(501, utc(2024, 3, 15, 0, 5))])
    build(spark, lake)
    parts = {r["d"].isoformat(): r["n"] for r in spark.sql(
        f"SELECT partition.created_at_day AS d, record_count AS n FROM {lake.bronze.events}.partitions").collect()}
    assert parts == {"2024-03-14": 3, "2024-03-15": 1}
    write.rebuild(spark, lake.bronze, [DAY[0]])  # must not wipe the stray row that came from file 15T00
    assert [r.id for r in rows(spark, lake.bronze.events, "created_at < TIMESTAMP '2024-03-15 00:00:00'", "id")] == \
        ["1000", "1001", "1500"]


def test_rebuild_picks_up_a_republished_hour(spark, lake):
    for h in DAY:
        lake.land_events(h, 3, offset=h.hour * 100)
    build(spark, lake)
    lake.land(DAY[1], [event(7, DAY[1])])  # republished: different content, same path → new SHA
    build(spark, lake)  # the checkpoint has seen this path: nothing happens (documented in ADR-0009)
    where = f"_source_hour = TIMESTAMP '{DAY[1]:%Y-%m-%d %H:%M:%S}'"
    assert len(rows(spark, lake.bronze.events, where)) == 3
    write.rebuild(spark, lake.bronze, [DAY[1]])
    got = rows(spark, lake.bronze.events, where)
    assert [r.id for r in got] == ["1007"] and got[0]._source_sha256 == lake.raw[DAY[1]].sha256
    assert len(rows(spark, lake.bronze.events)) == 7  # other hours untouched


def test_concurrent_commit_on_main_fails_the_publish_and_a_rerun_recovers(spark, lake, monkeypatch):
    for h in DAY:
        lake.land_events(h, 2, offset=h.hour * 100)
    build(spark, lake)
    table = lake.bronze.events
    real_sql, fired = SparkSession.sql, []

    def compaction_sneaks_in(self, query, *a, **k):  # commits to main between branch write and fast-forward
        if "system.fast_forward" in query and table.split(".", 1)[1] in query and not fired:
            fired.append(1)
            real_sql(self, f"CALL local.system.rewrite_data_files(table => '{table.split('.', 1)[1]}', "
                           "options => map('rewrite-all', 'true'))").collect()
        return real_sql(self, query, *a, **k)

    monkeypatch.setattr(SparkSession, "sql", compaction_sneaks_in)
    with pytest.raises(write.BatchFailed, match="main changed while this batch was writing"):
        write.rebuild(spark, lake.bronze, [DAY[0]])
    monkeypatch.undo()
    assert spark.sql(f"SELECT operation FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1").first()[0] == "replace"
    assert len(rows(spark, table)) == 6  # readers still see the old, complete data

    write.rebuild(spark, lake.bronze, [DAY[0]])
    assert len(rows(spark, table)) == 6
    assert [r.name for r in spark.sql(f"SELECT name FROM {table}.refs").collect()] == ["main"]
