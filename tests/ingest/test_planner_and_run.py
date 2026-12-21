from datetime import timedelta

import pytest

from gh_events.ingest import keys, planner
from gh_events.ingest.ingest import read_record
from gh_events.ingest.models import Status
from gh_events.ingest.run import CircuitBreaker, CircuitOpenError, run_hours

from .conftest import FakeFetch, Reply, make_gz, utc

NOW = utc(2025, 1, 1, 12)


def test_hours_between_is_inclusive():
    hours = list(planner.hours_between(utc(2024, 3, 14, 22), utc(2024, 3, 15, 1)))
    assert [h.hour for h in hours] == [22, 23, 0, 1]


def test_latest_expected_hour():
    assert planner.latest_expected_hour(utc(2024, 3, 14, 16, 4)) == utc(2024, 3, 14, 14)
    assert planner.latest_expected_hour(utc(2024, 3, 14, 16, 5)) == utc(2024, 3, 14, 15)


def day_script(day_hours, missing=()):
    return FakeFetch(
        {keys.source_url(h): [Reply(404, error="HTTP 404") if h in missing else Reply(body=make_gz())] for h in day_hours}
    )


def test_backfill_then_rerun_downloads_nothing(storage):
    hours = list(planner.hours_between(utc(2020, 6, 10, 0), utc(2020, 6, 10, 23)))
    gap = utc(2020, 6, 10, 15)
    fetch = day_script(hours, missing={gap})
    summary = run_hours(planner.plan_backfill(storage, hours[0], hours[-1], NOW), storage, clock=lambda: NOW, fetch=fetch)
    assert summary == {"done": 23, "missing": 1}

    fetch.calls.clear()
    assert planner.plan_backfill(storage, hours[0], hours[-1], NOW) == []  # missing is re-checked only weekly
    assert planner.plan_backfill(storage, hours[0], hours[-1], NOW + timedelta(days=7)) == [gap]


def test_reconcile_marks_deleted_files_lost_and_replans_them(storage):
    hours = list(planner.hours_between(utc(2024, 1, 1, 0), utc(2024, 1, 1, 2)))
    run_hours(hours, storage, clock=lambda: NOW, fetch=day_script(hours))
    storage.path(keys.raw_key(hours[1])).unlink()

    assert planner.plan_backfill(storage, hours[0], hours[-1], NOW) == [hours[1]]
    assert read_record(storage, hours[1]).status is Status.LOST


def test_circuit_breaker_stops_a_run_of_404s(storage):
    hours = list(planner.hours_between(utc(2024, 1, 1, 0), utc(2024, 1, 3, 0)))  # 49 hours, all 404
    fetch = FakeFetch()  # default reply: 404
    with pytest.raises(CircuitOpenError):
        run_hours(hours, storage, workers=2, clock=lambda: NOW, fetch=fetch, breaker=CircuitBreaker(threshold=24))
    assert len(fetch.calls) < len(hours)  # stopped early


def test_breaker_resets_on_success():
    from gh_events.ingest.models import ManifestRecord

    b = CircuitBreaker(threshold=3)
    for status in [Status.MISSING, Status.MISSING, Status.DONE, Status.MISSING, Status.MISSING]:
        b.observe(ManifestRecord(hour=utc(2024, 1, 1), status=status))
