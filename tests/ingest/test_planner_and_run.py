from datetime import timedelta

import pytest

from gh_events.ingest import keys, planner, policy
from gh_events.ingest.ingest import read_record
from gh_events.ingest.models import ManifestRecord, Status
from gh_events.ingest.run import CircuitBreaker, CircuitOpenError, missing_ranges, run_hours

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
        {
            keys.source_url(h): [Reply(404, error="HTTP 404") if h in missing else Reply(body=make_gz())]
            for h in day_hours
        }
    )


def test_backfill_then_rerun_downloads_nothing(storage):
    hours = list(planner.hours_between(utc(2020, 6, 10, 0), utc(2020, 6, 10, 23)))
    gap = utc(2020, 6, 10, 15)
    fetch = day_script(hours, missing={gap})
    summary = run_hours(
        planner.plan_backfill(storage, hours[0], hours[-1], NOW), storage, clock=lambda: NOW, fetch=fetch
    )
    assert summary == {"done": 23, "missing": 1}

    fetch.calls.clear()
    assert planner.plan_backfill(storage, hours[0], hours[-1], NOW) == []  # missing is re-checked only weekly
    assert planner.plan_backfill(storage, hours[0], hours[-1], NOW + timedelta(days=7)) == [gap]


@pytest.mark.local_only
def test_reconcile_marks_deleted_files_lost_and_replans_them(storage):
    hours = list(planner.hours_between(utc(2024, 1, 1, 0), utc(2024, 1, 1, 2)))
    run_hours(hours, storage, clock=lambda: NOW, fetch=day_script(hours))
    storage.path(keys.raw_key(hours[1])).unlink()

    assert planner.plan_backfill(storage, hours[0], hours[-1], NOW) == [hours[1]]
    assert read_record(storage, hours[1]).status is Status.LOST


def test_circuit_breaker_stops_a_run_of_404s_when_the_canary_fails_too(storage):
    hours = list(planner.hours_between(utc(2024, 1, 1, 0), utc(2024, 1, 3, 0)))  # 49 hours, all 404
    fetch = FakeFetch()  # default reply: 404
    probed = []
    breaker = CircuitBreaker(threshold=24, probe=lambda url: probed.append(url) or 404)  # our bug: nothing exists
    with pytest.raises(CircuitOpenError, match="canary"):
        run_hours(hours, storage, workers=2, clock=lambda: NOW, fetch=fetch, breaker=breaker)
    assert len(fetch.calls) < len(hours)  # stopped early
    assert probed == [keys.source_url(policy.CANARY_HOUR)]  # no done hour yet → fallback canary


def test_canary_failing_without_an_http_answer_also_stops(storage):
    b = CircuitBreaker(threshold=2, probe=lambda url: None)  # network down
    b.observe(ManifestRecord(hour=utc(2024, 1, 1, 0), status=Status.MISSING))
    with pytest.raises(CircuitOpenError):
        b.observe(ManifestRecord(hour=utc(2024, 1, 1, 1), status=Status.MISSING))


def test_real_source_gap_passes_when_the_canary_answers_200(storage):
    """The 2020-08-21T09 → 2020-08-23T15 case: 55 missing hours between done hours."""
    hours = list(planner.hours_between(utc(2020, 8, 21, 0), utc(2020, 8, 23, 23)))
    gap = set(planner.hours_between(utc(2020, 8, 21, 9), utc(2020, 8, 23, 15)))
    fetch = FakeFetch(script={keys.source_url(h): [Reply(body=make_gz())] for h in hours if h not in gap})
    probed = []
    breaker = CircuitBreaker(threshold=24, probe=lambda url: probed.append(url) or 200)

    # One worker: the breaker counts consecutive misses in completion order. With two workers, a slow upload of the
    # last done hour (real on S3) can finish after the first 404s and reset the count, so the probes land at
    # different points. Harmless in production, but this test pins the exact count.
    summary = run_hours(hours, storage, workers=1, clock=lambda: NOW, fetch=fetch, breaker=breaker)

    assert summary[str(Status.MISSING)] == 55
    assert summary[str(Status.DONE)] == len(hours) - 55
    assert breaker.canary_passes == 2  # probed at 24 and 48 consecutive missing hours
    assert set(probed) == {keys.source_url(utc(2020, 8, 21, 8))}  # newest done hour seen before the gap


def test_gap_ranges_are_logged(storage, caplog):
    hours = list(planner.hours_between(utc(2020, 6, 10, 10), utc(2020, 6, 10, 23)))
    gap = set(planner.hours_between(utc(2020, 6, 10, 12), utc(2020, 6, 10, 21)))
    fetch = FakeFetch(script={keys.source_url(h): [Reply(body=make_gz())] for h in hours if h not in gap})
    with caplog.at_level("INFO"):
        run_hours(hours, storage, clock=lambda: NOW, fetch=fetch, breaker=CircuitBreaker(probe=lambda u: 200))
    assert "source gap: 2020-06-10T12 → 2020-06-10T21 (10 hours)" in caplog.text


def test_missing_ranges_groups_consecutive_hours_out_of_order():
    a, b, c, d = utc(2024, 1, 1, 3), utc(2024, 1, 1, 1), utc(2024, 1, 1, 2), utc(2024, 1, 2, 0)
    assert missing_ranges([a, d, b, c]) == [(b, a, 3), (d, d, 1)]
    assert missing_ranges([]) == []


def test_breaker_resets_on_success():
    b = CircuitBreaker(threshold=3)
    for status in [Status.MISSING, Status.MISSING, Status.DONE, Status.MISSING, Status.MISSING]:
        b.observe(ManifestRecord(hour=utc(2024, 1, 1), status=status))
