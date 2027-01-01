"""Volume anomaly rules (ADR-0022). All of them only warn: a quiet hour is a fact about GitHub, not our bug.

"Usual" is the median of the same hour-of-week (for days: the same weekday) over the previous 4 weeks, because
GitHub's volume has strong daily and weekly cycles (quietest hour 0.61× the busiest, Sunday 0.67× Wednesday).
With fewer than 3 of the 4 baseline values there is no baseline: the check is *skipped*, never counted as a pass.

Thresholds come from a backtest on every hour of 2015–2025 (manifest line counts):

    hourly    below 10% or above 10× of usual           ~16 alerts/yr (the upper side adds ~0.3: Break it, M6)
    daily     below 50% or above 2× of usual            ~4 days/yr
    long-term day below 50% of the median day in the 4 weeks around the same date a year earlier   ~2 days/yr

The inputs are the manifest's ``line_count`` per hour (raw = bronze rows + quarantine exactly, R1), so the rules
need no Spark and run as soon as an hour lands.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from statistics import median

from gh_events.ingest.models import Status

WEEK = timedelta(days=7)
HOURLY_LOW, HOURLY_HIGH = 0.10, 10.0
DAILY_LOW, DAILY_HIGH = 0.5, 2.0
LONG_TERM_LOW = 0.5
BASELINE_WEEKS, BASELINE_MIN = 4, 3
LONG_TERM_SPAN, LONG_TERM_MIN = 14, 21  # days either side of D-364 (29 days, same weekday alignment), values needed
DAY_MIN_HOURS = 20  # a day total with fewer landed hours isn't comparable (gaps are a completeness matter)

CountOf = Callable[[datetime], "int | None"]  # line count of a landed hour, None if not landed (missing, pending)


@dataclass(frozen=True)
class Verdict:
    check: str
    status: str  # ok | warn | skipped
    value: int | None
    usual: float | None
    message: str

    @property
    def ratio(self) -> float | None:
        return self.value / self.usual if self.value is not None and self.usual else None


def baseline(values: list[int | None], minimum: int = BASELINE_MIN) -> float | None:
    present = [v for v in values if v is not None]
    return float(median(present)) if len(present) >= minimum else None


def _verdict(check: str, value: int | None, usual: float | None, low: float, high: float | None) -> Verdict:
    if value is None:
        return Verdict(check, "skipped", None, usual, "no value (not landed)")
    if usual is None:
        return Verdict(check, "skipped", value, None, "no baseline (fewer than 3 comparable values)")
    if usual == 0:
        return Verdict(check, "skipped", value, usual, "baseline is 0")
    ratio = value / usual
    bad = ratio < low or (high is not None and ratio > high)
    bounds = f"below {low:.0%}" + (f" or above {high:.0f}×" if high is not None else "")
    return Verdict(
        check, "warn" if bad else "ok", value, usual, f"{value:,} vs usual {usual:,.0f} ({ratio:.1%}; warn {bounds})"
    )


def hourly(hour: datetime, count_of: CountOf) -> Verdict:
    usual = baseline([count_of(hour - k * WEEK) for k in range(1, BASELINE_WEEKS + 1)])
    return _verdict("volume_hourly", count_of(hour), usual, HOURLY_LOW, HOURLY_HIGH)


def day_total(day: date, count_of: CountOf, hours_of_day: Callable[[date], list[datetime]]) -> int | None:
    counts = [count_of(h) for h in hours_of_day(day)]
    present = [c for c in counts if c is not None]
    return sum(present) if len(present) >= DAY_MIN_HOURS else None


def daily(day: date, total_of: Callable[[date], int | None]) -> Verdict:
    usual = baseline([total_of(day - k * WEEK) for k in range(1, BASELINE_WEEKS + 1)])
    return _verdict("volume_daily", total_of(day), usual, DAILY_LOW, DAILY_HIGH)


def long_term(day: date, total_of: Callable[[date], int | None]) -> Verdict:
    anchor = day - timedelta(days=364)
    usual = baseline(
        [total_of(anchor + timedelta(days=k)) for k in range(-LONG_TERM_SPAN, LONG_TERM_SPAN + 1)],
        minimum=LONG_TERM_MIN,
    )
    return _verdict("volume_long_term", total_of(day), usual, LONG_TERM_LOW, None)


def long_term_change(today: Verdict, yesterday: Verdict) -> str | None:
    """'entered' / 'left' when the long-term state changes; None otherwise. Alerts fire on changes only: a slow
    decline lasts months (the 2026 slide), and one alert per day of it is noise."""
    if today.status == "warn" and yesterday.status != "warn":
        return "entered"
    if today.status == "ok" and yesterday.status == "warn":
        return "left"
    return None


def manifest_counts(read_record) -> CountOf:
    """``read_record(hour)`` → ManifestRecord | None, memoised: the rules re-read the same hours."""
    cache: dict[datetime, int | None] = {}

    def count_of(hour: datetime) -> int | None:
        if hour not in cache:
            r = read_record(hour)
            cache[hour] = r.line_count if r is not None and r.status is Status.DONE else None
        return cache[hour]

    return count_of
