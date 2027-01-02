"""The dashboard's health rows (ADR-0040): which hours, volume verdicts kept, manifest facts per hour."""

from datetime import UTC, date, datetime, timedelta

from gh_events.dq.health import cloud_hours, health_rows, volume_rows
from gh_events.ingest.models import ManifestRecord, Status

H = timedelta(hours=1)
NOW = datetime(2026, 12, 30, 2, 30, tzinfo=UTC)


def test_cloud_hours_cover_the_healthy_months_then_the_live_window_up_to_the_last_ended_hour():
    hours = cloud_hours(date(2025, 12, 1), date(2025, 12, 2), date(2026, 12, 29), NOW)
    assert hours[0] == datetime(2025, 12, 1, tzinfo=UTC)
    assert datetime(2025, 12, 2, 23, tzinfo=UTC) in hours and datetime(2025, 12, 3, tzinfo=UTC) not in hours
    assert hours[-1] == datetime(2026, 12, 30, 1, tzinfo=UTC)  # 01:00 ended at 02:00; 02:00 is still running
    assert len(hours) == 48 + 24 + 2 and len(set(hours)) == len(hours)


def test_overlapping_windows_list_each_hour_once():
    hours = cloud_hours(date(2026, 12, 1), date(2026, 12, 29), date(2026, 12, 28), NOW)
    assert len(hours) == len(set(hours)) == 29 * 24 + 2


def _done(hour, lines, landed=None):
    return ManifestRecord(hour, Status.DONE, line_count=lines, bytes=lines * 100, ingested_at=landed)


def test_volume_is_judged_against_the_same_hour_of_the_four_previous_weeks():
    hour = datetime(2026, 12, 29, 10, tzinfo=UTC)
    records = {hour - k * 7 * 24 * H: _done(hour - k * 7 * 24 * H, 1000) for k in range(1, 5)}
    records[hour] = _done(hour, 50)  # 5% of usual
    (row,) = volume_rows([hour], records, NOW)
    assert row[:4] == (hour.replace(tzinfo=None), "warn", 50, 1000.0)
    records[hour] = _done(hour, 900)
    assert volume_rows([hour], records, NOW)[0][1] == "ok"


def test_no_baseline_is_skipped_not_passed():
    hour = datetime(2026, 12, 29, 10, tzinfo=UTC)
    assert volume_rows([hour], {hour: _done(hour, 900)}, NOW)[0][1] == "skipped"


def test_health_rows_carry_status_lag_trust_and_window():
    live, missing, untried = (datetime(2026, 12, 29, h, tzinfo=UTC) for h in (3, 4, 5))
    old = datetime(2026, 2, 10, 3, tzinfo=UTC)
    records = {
        live: _done(live, 5000, landed=live + H + timedelta(minutes=7)),
        missing: ManifestRecord(missing, Status.MISSING),
        old: _done(old, 200_000, landed=datetime(2026, 12, 30, tzinfo=UTC)),
    }
    rows = health_rows(
        [old, live, missing, untried], records, {live: ("ok", 4800.0)}, date(2026, 2, 28), date(2026, 10, 31), NOW
    )
    by_hour = {r[0]: r for r in rows}
    r = by_hour[live.replace(tzinfo=None)]
    assert (r[2], r[3], r[6], r[7], r[8], r[9], r[10]) == ("done", 5000, 7.0, "ok", 4800.0, False, True)
    assert by_hour[missing.replace(tzinfo=None)][2:4] == ("missing", None)
    assert by_hour[untried.replace(tzinfo=None)][2] == "absent"  # 05:00 should have landed by 09:00
    o = by_hour[old.replace(tzinfo=None)]
    assert o[9] is True and o[10] is False and o[7] == "skipped"  # trusted, healthy window, no verdict given


def test_an_unrecorded_recent_hour_is_pending_not_absent():
    hour = datetime(2026, 12, 30, 1, tzinfo=UTC)  # ended 02:00, now 02:30: GH Archive may not have published it
    (row,) = health_rows([hour], {}, {}, date(2026, 2, 28), date(2026, 12, 1), NOW)
    assert row[2] == "pending"
