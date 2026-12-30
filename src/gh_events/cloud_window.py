"""What the cloud may hold (ADR-0001, ADR-0033): the healthy month plus a rolling live window. Pure functions.

- **Ingest guard:** a backfill outside these windows is refused (pulling 2015–2026 by mistake is 4.8 TB, ~$115/month);
  the live ingest's ``--since`` is clamped to the live window, so an old setting can't drag history in.
- **Retention:** bronze and silver days older than the live window are deleted, except the healthy month. Gold and raw
  are kept (small aggregates; raw on Glacier Instant Retrieval).

Configuration: ``GH_CLOUD_HEALTHY_MONTH`` (``YYYY-MM``, default 2026-01: ADR-0001's "Jan or Feb 2026") and
``GH_CLOUD_LIVE_DAYS`` (default 60).
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone


class OutsideCloudWindow(ValueError):
    """A requested range the cloud must not hold."""


@dataclass(frozen=True)
class CloudWindow:
    healthy_start: date  # first day of the healthy month
    healthy_end: date  # last day of the healthy month
    live_days: int

    @classmethod
    def from_env(cls) -> CloudWindow:
        y, m = (int(x) for x in os.environ.get("GH_CLOUD_HEALTHY_MONTH", "2026-01").split("-"))
        start = date(y, m, 1)
        end = (date(y + (m == 12), m % 12 + 1, 1)) - timedelta(days=1)
        return cls(start, end, int(os.environ.get("GH_CLOUD_LIVE_DAYS", "60")))

    def live_start(self, now: datetime) -> date:
        return (now.astimezone(timezone.utc) - timedelta(days=self.live_days)).date()

    def in_healthy_month(self, d: date) -> bool:
        return self.healthy_start <= d <= self.healthy_end

    def allowed(self, d: date, now: datetime) -> bool:
        return self.in_healthy_month(d) or d >= self.live_start(now)

    def check_backfill(self, start: datetime, end: datetime, now: datetime) -> None:
        """Both ends inside one window (the healthy month, or the live window)."""
        s, e = start.date(), end.date()
        if self.in_healthy_month(s) and self.in_healthy_month(e):
            return
        if s >= self.live_start(now):
            return
        raise OutsideCloudWindow(
            f"{s} … {e} is outside the cloud window: the healthy month {self.healthy_start:%Y-%m} or the last "
            f"{self.live_days} days (from {self.live_start(now)}). History stays local (ADR-0001).")

    def clamp_since(self, since: datetime, now: datetime) -> datetime:
        start = datetime.combine(self.live_start(now), datetime.min.time(), tzinfo=timezone.utc)
        return max(since, start)

    def retention_cutoff(self, now: datetime) -> date:
        """Bronze/silver days before this are deleted, unless they are in the healthy month."""
        return self.live_start(now)
