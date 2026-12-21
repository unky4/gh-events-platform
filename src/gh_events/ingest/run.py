"""Run ingest_hour over planned hours with a bounded worker pool and a circuit breaker (ADR-0003)."""

from __future__ import annotations

import logging
from collections import Counter
from collections.abc import Callable, Sequence
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from datetime import datetime, timezone

from gh_events.ingest import policy
from gh_events.ingest.ingest import Fetch, ingest_hour
from gh_events.ingest.http import fetch_to_file
from gh_events.ingest.models import ManifestRecord, Status
from gh_events.ingest.storage import Storage

log = logging.getLogger(__name__)

Clock = Callable[[], datetime]


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class CircuitOpenError(RuntimeError):
    """Too many consecutive old hours returned 404: probably our bug, not a day-long gap."""


class CircuitBreaker:
    def __init__(self, threshold: int = policy.CIRCUIT_BREAKER_THRESHOLD):
        self.threshold = threshold
        self.consecutive_missing = 0

    def observe(self, record: ManifestRecord) -> None:
        if record.status is Status.MISSING:
            self.consecutive_missing += 1
            if self.consecutive_missing >= self.threshold:
                raise CircuitOpenError(
                    f"{self.consecutive_missing} consecutive hours past the grace period returned 404 "
                    f"(last: {record.hour.isoformat()}). Check the URL format before trusting these."
                )
        elif record.status is Status.DONE:
            self.consecutive_missing = 0


def run_hours(
    hours: Sequence[datetime],
    storage: Storage,
    workers: int = 2,
    clock: Clock = utc_now,
    fetch: Fetch = fetch_to_file,
    breaker: CircuitBreaker | None = None,
    **ingest_kwargs,
) -> Counter:
    """Ingest ``hours`` with at most ``workers`` downloads in flight. Returns a count per status.

    Hours are submitted lazily (never more than ``workers`` queued), so stopping on a tripped circuit
    breaker leaves nothing half-scheduled. ``now`` is read when each hour starts, not when the run starts.
    """
    breaker = breaker or CircuitBreaker()
    summary: Counter = Counter()
    todo = iter(hours)

    def job(hour: datetime) -> ManifestRecord:
        return ingest_hour(hour, clock(), storage, fetch=fetch, **ingest_kwargs)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        running: set[Future] = set()

        def fill() -> None:
            while len(running) < workers:
                hour = next(todo, None)
                if hour is None:
                    return
                running.add(pool.submit(job, hour))

        fill()
        while running:
            finished, running = wait(running, return_when=FIRST_COMPLETED)
            for future in finished:
                record = future.result()
                summary[str(record.status)] += 1
                log.info("%s → %s", record.hour.isoformat(), record.status)
                breaker.observe(record)  # raises CircuitOpenError; in-flight hours still finish safely
            fill()
    return summary
