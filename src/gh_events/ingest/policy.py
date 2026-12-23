"""Retry and error policy (ADR-0003): what a download result means, and when to try an hour again."""

from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone
from enum import Enum

from gh_events.ingest.http import FetchResult
from gh_events.ingest.models import ManifestRecord, Status

PUBLISH_DELAY = timedelta(hours=1, minutes=5)  # hour H appears at ~H+1:05 (Module 0, 13 samples)
GRACE_PERIOD = timedelta(hours=6)  # a 404 within this long after the expected publish time means "late"
MAX_ATTEMPTS = 5  # per hour, per run
MISSING_RECHECK = timedelta(days=7)
BACKOFF_BASE = 1.0  # seconds
BACKOFF_CAP = 60.0
STALE_TEMP_AGE = timedelta(hours=2)  # temp files untouched this long were abandoned by a killed run
CIRCUIT_BREAKER_THRESHOLD = 24  # consecutive hours past grace that return 404 → probe a canary (ADR-0004)
CANARY_HOUR = datetime(2015, 1, 1, 0, tzinfo=timezone.utc)  # known to exist; used if the run has no done hour yet

TRANSIENT_STATUSES = {408, 425, 429}


class Outcome(Enum):
    DOWNLOADED = "downloaded"  # 200 with a complete body; still needs validation
    RETRY = "retry"  # transient: try again in this run after a backoff
    NOT_YET_AVAILABLE = "not_yet_available"
    MISSING = "missing"
    GIVE_UP = "give_up"  # a permanent, unexpected answer (e.g. 403): no retries this run


def expected_publish_time(hour: datetime) -> datetime:
    return hour + PUBLISH_DELAY


def classify(result: FetchResult, hour: datetime, now: datetime) -> Outcome:
    """Map a fetch result to an outcome. ``now`` is passed in so the grace rule is testable."""
    if result.status is None:
        return Outcome.RETRY  # no HTTP answer: timeout, reset, DNS
    if result.status == 200:
        return Outcome.RETRY if result.error else Outcome.DOWNLOADED  # body broke off mid-stream
    if result.status == 404:
        if now < expected_publish_time(hour) + GRACE_PERIOD:
            return Outcome.NOT_YET_AVAILABLE
        return Outcome.MISSING
    if result.status >= 500 or result.status in TRANSIENT_STATUSES:
        return Outcome.RETRY
    return Outcome.GIVE_UP


def backoff_delay(attempt: int, retry_after: float | None = None, rng: random.Random | None = None) -> float:
    """Seconds to wait after failed ``attempt`` (1-based): exponential backoff with full jitter.

    Full jitter = a random wait between 0 and the exponential ceiling, so parallel workers that failed
    together do not retry together. A server's Retry-After is respected as a minimum.
    """
    ceiling = min(BACKOFF_CAP, BACKOFF_BASE * 2 ** (attempt - 1))
    delay = (rng or random).uniform(0, ceiling)
    if retry_after is not None:
        delay = max(delay, min(retry_after, BACKOFF_CAP))
    return delay


def is_due(record: ManifestRecord | None, now: datetime) -> bool:
    """Should this run try the hour?"""
    if record is None:
        return True
    match record.status:
        case Status.DONE | Status.CORRUPT:
            return False  # corrupt needs a human, not a loop
        case Status.MISSING:
            last = record.last_checked_at
            return last is None or now - last >= MISSING_RECHECK
        case _:
            return True  # failed, not_yet_available, lost
