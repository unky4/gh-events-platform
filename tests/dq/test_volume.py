"""Volume rules (ADR-0022): same hour-of-week baseline, thresholds from the backtest, warn only."""

from datetime import UTC, datetime, timedelta

from gh_events.dq import volume
from gh_events.dq.cli import hours_of_day

H = datetime(2024, 3, 14, 5, tzinfo=UTC)
D = H.date()


def counts(table):
    return lambda h: table.get(h)


def test_hour_compares_with_the_same_hour_of_week_not_the_previous_hour():
    usual = {H - k * volume.WEEK: 1000 for k in range(1, 5)}
    night = {**usual, H - timedelta(hours=1): 100_000, H: 600}  # 60% of usual: a normal quiet hour
    assert volume.hourly(H, counts(night)).status == "ok"
    assert volume.hourly(H, counts({**usual, H: 90})).status == "warn"  # below 10%
    assert volume.hourly(H, counts({**usual, H: 10_500})).status == "warn"  # above 10× (Break it, M6)
    assert volume.hourly(H, counts({**usual, H: 9_000})).status == "ok"


def test_no_baseline_is_skipped_not_passed():
    two_weeks = {H - volume.WEEK: 1000, H - 2 * volume.WEEK: 1000, H: 1}
    v = volume.hourly(H, counts(two_weeks))
    assert v.status == "skipped" and "baseline" in v.message
    assert volume.hourly(H, counts({H - k * volume.WEEK: 1000 for k in (1, 2, 4)} | {H: 1})).status == "warn"


def test_median_ignores_one_odd_week():
    table = {
        H - volume.WEEK: 1000,
        H - 2 * volume.WEEK: 1000,
        H - 3 * volume.WEEK: 1000,
        H - 4 * volume.WEEK: 50_000,
        H: 150,
    }
    assert volume.hourly(H, counts(table)).usual == 1000


def test_daily_bounds_both_ways():
    usual = {D - k * volume.WEEK: 1000 for k in range(1, 5)}
    assert volume.daily(D, lambda d: {**usual, D: 2100}.get(d)).status == "warn"  # a 2× spike
    assert volume.daily(D, lambda d: {**usual, D: 450}.get(d)).status == "warn"
    assert volume.daily(D, lambda d: {**usual, D: 700}.get(d)).status == "ok"


def test_day_total_needs_most_hours():
    hours = hours_of_day(D)
    assert volume.day_total(D, counts({h: 10 for h in hours[:20]}), hours_of_day) == 200
    assert volume.day_total(D, counts({h: 10 for h in hours[:19]}), hours_of_day) is None


def test_long_term_alerts_on_entering_and_leaving_only():
    year_ago = {D - timedelta(days=364 + k): 1000 for k in range(-20, 21)}
    low = lambda d: {**year_ago, D: 400, D - timedelta(days=1): 400}.get(d)
    entering = lambda d: {**year_ago, D: 400, D - timedelta(days=1): 900}.get(d)
    leaving = lambda d: {**year_ago, D: 900, D - timedelta(days=1): 400}.get(d)
    prev = D - timedelta(days=1)
    assert volume.long_term_change(volume.long_term(D, entering), volume.long_term(prev, entering)) == "entered"
    assert volume.long_term_change(volume.long_term(D, low), volume.long_term(prev, low)) is None  # still low
    assert volume.long_term_change(volume.long_term(D, leaving), volume.long_term(prev, leaving)) == "left"
