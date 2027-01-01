"""The cloud window (ADR-0001, ADR-0033, ADR-0035): what the ingest may pull and what retention keeps."""

from datetime import UTC, date, datetime

import pytest

from gh_events.cloud_window import CloudWindow, OutsideCloudWindow

NOW = datetime(2026, 12, 30, 7, tzinfo=UTC)


def utc(*a):
    return datetime(*a, tzinfo=UTC)


@pytest.fixture
def window(monkeypatch):
    monkeypatch.setenv("GH_CLOUD_HEALTHY_MONTHS", "2026-01..2026-02")
    monkeypatch.setenv("GH_CLOUD_LIVE_DAYS", "60")
    return CloudWindow.from_env()


def test_healthy_months_bounds(window):
    assert (window.healthy_start, window.healthy_end) == (date(2026, 1, 1), date(2026, 2, 28))


def test_the_default_is_december_2025_to_february_2026(monkeypatch):
    monkeypatch.delenv("GH_CLOUD_HEALTHY_MONTHS", raising=False)
    assert (CloudWindow.from_env().healthy_start, CloudWindow.from_env().healthy_end) == (
        date(2025, 12, 1),
        date(2026, 2, 28),
    )


def test_one_month_and_december_month_end_wraps_the_year(monkeypatch):
    monkeypatch.setenv("GH_CLOUD_HEALTHY_MONTHS", "2025-12")
    w = CloudWindow.from_env()
    assert (w.healthy_start, w.healthy_end) == (date(2025, 12, 1), date(2025, 12, 31))


def test_a_reversed_range_is_refused(monkeypatch):
    monkeypatch.setenv("GH_CLOUD_HEALTHY_MONTHS", "2026-02..2026-01")
    with pytest.raises(ValueError):
        CloudWindow.from_env()


def test_backfill_of_the_healthy_months_and_of_recent_days_is_allowed(window):
    window.check_backfill(utc(2026, 1, 1, 0), utc(2026, 1, 31, 23), NOW)
    window.check_backfill(utc(2026, 1, 1, 0), utc(2026, 2, 28, 23), NOW)
    window.check_backfill(utc(2026, 11, 20, 0), utc(2026, 12, 29, 23), NOW)


@pytest.mark.parametrize(
    "start, end",
    [
        (utc(2015, 1, 1, 0), utc(2026, 12, 29, 23)),  # the 4.8 TB mistake
        (utc(2026, 2, 15, 0), utc(2026, 3, 15, 0)),  # spills out of the healthy months
        (utc(2026, 6, 1, 0), utc(2026, 6, 2, 0)),  # between the two windows
    ],
)
def test_backfill_outside_the_windows_is_refused(window, start, end):
    with pytest.raises(OutsideCloudWindow):
        window.check_backfill(start, end, NOW)


def test_live_since_is_clamped_to_the_live_window(window):
    assert window.clamp_since(utc(2015, 1, 1, 0), NOW) == utc(2026, 10, 31, 0)
    assert window.clamp_since(utc(2026, 12, 1, 0), NOW) == utc(2026, 12, 1, 0)


def test_retention_keeps_the_healthy_months_and_the_live_window(window):
    cutoff = window.retention_cutoff(NOW)
    assert cutoff == date(2026, 10, 31)
    assert (
        window.allowed(date(2026, 1, 10), NOW)
        and window.allowed(date(2026, 2, 28), NOW)
        and window.allowed(date(2026, 11, 1), NOW)
    )
    assert not window.allowed(date(2026, 6, 1), NOW) and not window.allowed(date(2026, 3, 1), NOW)
