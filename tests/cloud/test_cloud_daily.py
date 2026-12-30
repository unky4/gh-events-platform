"""The lake-daily task's decisions (ADR-0031): which gold range, freshness, serving clean-up."""

import json
from datetime import date, datetime, timedelta, timezone

from gh_events.cloud import dbt_args, old_serving_runs, plan_gold, stale_raw

NOW = datetime(2026, 12, 30, 2, 30, tzinfo=timezone.utc)
HISTORY = timedelta(days=7)


def test_gold_never_built_is_a_plain_build():
    assert plan_gold(None, set(), NOW, HISTORY) == {"mode": "build"}


def test_changed_days_become_one_inclusive_range():
    plan = plan_gold(NOW - timedelta(days=1), {date(2026, 12, 27), date(2026, 12, 29)}, NOW, HISTORY)
    assert plan == {"mode": "range", "start": "2026-12-27", "end": "2026-12-29"}
    assert json.loads(dbt_args(plan)[dbt_args(plan).index("--vars") + 1]) == {"start_day": "2026-12-27",
                                                                            "end_day": "2026-12-29"}


def test_nothing_changed_falls_back_to_the_lookback():
    plan = plan_gold(NOW - timedelta(days=1), set(), NOW, HISTORY)
    assert plan == {"mode": "lookback"} and "--vars" not in dbt_args(plan)


def test_gold_older_than_the_commit_history_is_rebuilt_in_full():
    # snapshots older than the retention are expired: the changes since then can no longer be read
    plan = plan_gold(NOW - timedelta(days=8), {date(2026, 12, 29)}, NOW, HISTORY)
    assert plan == {"mode": "full_refresh"} and "--full-refresh" in dbt_args(plan)


def test_unit_tests_never_run_in_the_cloud():
    assert "resource_type:unit_test" in dbt_args({"mode": "build"})


def test_freshness():
    assert stale_raw(datetime(2026, 12, 30, 0, tzinfo=timezone.utc), NOW) is None  # published ~01:00, 1.5 h ago
    assert "old" in stale_raw(datetime(2026, 12, 29, 20, tzinfo=timezone.utc), NOW)
    assert stale_raw(None, NOW) == "no raw hour has been ingested yet"


def test_only_the_newest_serving_runs_are_kept():
    keys = [f"serving/t/run={r}/part-0.parquet" for r in ("20261226", "20261227", "20261228", "20261229")]
    keys += ["serving/t/LATEST", "serving/other/run=20261201/x.parquet"]
    assert old_serving_runs(keys, "t") == ["serving/t/run=20261226/part-0.parquet"]
