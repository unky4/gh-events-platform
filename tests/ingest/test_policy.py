import random
from datetime import timedelta

import pytest

from gh_events.ingest import policy
from gh_events.ingest.http import FetchResult
from gh_events.ingest.models import ManifestRecord, Status
from gh_events.ingest.policy import Outcome, classify

from .conftest import utc

HOUR = utc(2024, 3, 14, 14)  # published ~15:05; grace ends 21:05


@pytest.mark.parametrize(
    "result, outcome",
    [
        (FetchResult(status=200), Outcome.DOWNLOADED),
        (FetchResult(status=200, error="body interrupted"), Outcome.RETRY),
        (FetchResult(status=None, error="timeout"), Outcome.RETRY),
        (FetchResult(status=503), Outcome.RETRY),
        (FetchResult(status=500), Outcome.RETRY),
        (FetchResult(status=429), Outcome.RETRY),
        (FetchResult(status=403), Outcome.GIVE_UP),
    ],
)
def test_classify_non_404(result, outcome):
    assert classify(result, HOUR, utc(2025, 1, 1)) is outcome


@pytest.mark.parametrize(
    "now, outcome",
    [
        (utc(2024, 3, 14, 15, 2), Outcome.NOT_YET_AVAILABLE),  # before the expected publish time
        (utc(2024, 3, 14, 21, 4), Outcome.NOT_YET_AVAILABLE),  # just inside the 6 h grace period
        (utc(2024, 3, 14, 21, 5), Outcome.MISSING),  # grace over
        (utc(2025, 1, 1), Outcome.MISSING),  # backfill of an old hour
    ],
)
def test_404_depends_on_how_old_the_hour_is(now, outcome):
    assert classify(FetchResult(status=404), HOUR, now) is outcome


def test_backoff_is_jittered_within_an_exponential_ceiling():
    rng = random.Random(0)
    for attempt, ceiling in [(1, 1), (2, 2), (3, 4), (4, 8), (10, policy.BACKOFF_CAP)]:
        delays = [policy.backoff_delay(attempt, rng=rng) for _ in range(200)]
        assert all(0 <= d <= ceiling for d in delays)
        assert len(set(delays)) > 1  # jitter: not all the same


def test_backoff_respects_retry_after():
    assert policy.backoff_delay(1, retry_after=30, rng=random.Random(0)) >= 30


def rec(status, **kw):
    return ManifestRecord(hour=HOUR, status=status, **kw)


@pytest.mark.parametrize(
    "record, due",
    [
        (None, True),
        (rec(Status.DONE), False),
        (rec(Status.CORRUPT), False),
        (rec(Status.FAILED), True),
        (rec(Status.NOT_YET_AVAILABLE), True),
        (rec(Status.LOST), True),
        (rec(Status.MISSING, last_checked_at=utc(2025, 1, 1) - timedelta(days=6)), False),
        (rec(Status.MISSING, last_checked_at=utc(2025, 1, 1) - timedelta(days=7)), True),
    ],
)
def test_is_due(record, due):
    assert policy.is_due(record, utc(2025, 1, 1)) is due
