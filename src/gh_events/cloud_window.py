"""What the cloud may hold (ADR-0001, ADR-0033, ADR-0035): the healthy months plus a rolling live window. Pure functions.

- **Ingest guard:** a backfill outside these windows is refused (pulling 2015–2026 by mistake is 4.8 TB, ~$115/month);
  the live ingest's ``--since`` is clamped to the live window, so an old setting can't drag history in.
- **Retention:** bronze and silver days older than the live window are deleted, except the healthy months. Gold and raw
  are kept (small aggregates; raw on Glacier Instant Retrieval).

Configuration: ``GH_CLOUD_HEALTHY_MONTHS`` (``YYYY-MM`` or ``YYYY-MM..YYYY-MM``, default 2025-12..2026-02: ADR-0035,
so at least one month, December 2025, has its 30-day response window inside the cloud and the trusted range) and ``GH_CLOUD_LIVE_DAYS`` (default 60).
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone


class OutsideCloudWindow(ValueError):
    """A requested range the cloud must not hold."""


@dataclass(frozen=True)
class CloudWindow:
    healthy_start: date  # first day of the first healthy month
    healthy_end: date  # last day of the last healthy month
    live_days: int

    @classmethod
    def from_env(cls) -> CloudWindow:
        first, _, last = os.environ.get("GH_CLOUD_HEALTHY_MONTHS", "2025-12..2026-02").partition("..")
        y0, m0 = (int(x) for x in first.split("-"))
        y1, m1 = (int(x) for x in (last or first).split("-"))
        start = date(y0, m0, 1)
        end = date(y1 + (m1 == 12), m1 % 12 + 1, 1) - timedelta(days=1)
        if end < start:
            raise ValueError(f"GH_CLOUD_HEALTHY_MONTHS: {first} is after {last}")
        return cls(start, end, int(os.environ.get("GH_CLOUD_LIVE_DAYS", "60")))

    def live_start(self, now: datetime) -> date:
        return (now.astimezone(timezone.utc) - timedelta(days=self.live_days)).date()

    def in_healthy(self, d: date) -> bool:
        return self.healthy_start <= d <= self.healthy_end

    def allowed(self, d: date, now: datetime) -> bool:
        return self.in_healthy(d) or d >= self.live_start(now)

    def check_backfill(self, start: datetime, end: datetime, now: datetime) -> None:
        """Both ends inside one window (the healthy months, or the live window)."""
        s, e = start.date(), end.date()
        if self.in_healthy(s) and self.in_healthy(e):
            return
        if s >= self.live_start(now):
            return
        raise OutsideCloudWindow(
            f"{s} … {e} is outside the cloud window: the healthy months {self.healthy_start:%Y-%m}…{self.healthy_end:%Y-%m} or the last "
            f"{self.live_days} days (from {self.live_start(now)}). History stays local (ADR-0001).")

    def clamp_since(self, since: datetime, now: datetime) -> datetime:
        start = datetime.combine(self.live_start(now), datetime.min.time(), tzinfo=timezone.utc)
        return max(since, start)

    def retention_cutoff(self, now: datetime) -> date:
        """Bronze/silver days before this are deleted, unless they are in the healthy months."""
        return self.live_start(now)
