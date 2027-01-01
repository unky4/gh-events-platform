"""Run ingest_hour over planned hours with a bounded worker pool and a circuit breaker (ADR-0003, ADR-0004)."""

from __future__ import annotations

import logging
from collections import Counter
from collections.abc import Callable, Iterable, Sequence
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from datetime import UTC, datetime, timedelta

from gh_events.ingest import keys, policy
from gh_events.ingest.http import fetch_to_file, head_status
from gh_events.ingest.ingest import Fetch, ingest_hour
from gh_events.ingest.models import ManifestRecord, Status
from gh_events.ingest.storage import Storage

log = logging.getLogger(__name__)

Clock = Callable[[], datetime]
Probe = Callable[[str], "int | None"]  # URL -> HTTP status of a HEAD request, None if no answer

HOUR = timedelta(hours=1)


def utc_now() -> datetime:
    return datetime.now(UTC)


class CircuitOpenError(RuntimeError):
    """Many consecutive old hours returned 404 and a known-good hour did not answer 200: probably our bug."""


class CircuitBreaker:
    """Counts consecutive ``missing`` hours. At the threshold it asks: is the source missing these hours,
    or are we asking wrong? It probes a canary hour that is known to exist (the newest ``done`` hour this
    run has seen, else ``policy.CANARY_HOUR``). A 200 means URL format and network work, so the gap is
    real: warn, reset and carry on. Anything else stops the run (ADR-0004).
    """

    def __init__(self, threshold: int = policy.CIRCUIT_BREAKER_THRESHOLD, probe: Probe | None = None):
        self.threshold = threshold
        self.probe = probe  # None → head_status, looked up at call time
        self.consecutive_missing = 0
        self.last_done: datetime | None = None
        self.canary_passes = 0

    def observe(self, record: ManifestRecord) -> None:
        if record.status is Status.DONE:
            self.consecutive_missing = 0
            if self.last_done is None or record.hour > self.last_done:
                self.last_done = record.hour
            return
        if record.status is not Status.MISSING:
            return
        self.consecutive_missing += 1
        if self.consecutive_missing < self.threshold:
            return
        canary = self.last_done or policy.CANARY_HOUR
        url = keys.source_url(canary)
        status = (self.probe or head_status)(url)
        if status == 200:
            self.canary_passes += 1
            log.warning(
                "%d consecutive missing hours (last: %s), but canary %s answered 200: "
                "treating it as a real source gap and continuing",
                self.consecutive_missing,
                record.hour.isoformat(),
                url,
            )
            self.consecutive_missing = 0
            return
        raise CircuitOpenError(
            f"{self.consecutive_missing} consecutive hours past the grace period returned 404 "
            f"(last: {record.hour.isoformat()}) and canary {url} answered {status}. "
            "Check the URL format and network before trusting these."
        )


def missing_ranges(hours: Iterable[datetime]) -> list[tuple[datetime, datetime, int]]:
    """Group hours into runs of consecutive hours: (first, last, length), oldest first."""
    ranges: list[tuple[datetime, datetime, int]] = []
    for h in sorted(set(hours)):
        if ranges and h - ranges[-1][1] == HOUR:
            first, _, n = ranges[-1]
            ranges[-1] = (first, h, n + 1)
        else:
            ranges.append((h, h, 1))
    return ranges


def log_gaps(hours: Iterable[datetime]) -> None:
    for first, last, n in missing_ranges(hours):
        log.info(
            "source gap: %s → %s (%d hour%s)", f"{first:%Y-%m-%dT%H}", f"{last:%Y-%m-%dT%H}", n, "" if n == 1 else "s"
        )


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
    missing: list[datetime] = []
    todo = iter(hours)

    def job(hour: datetime) -> ManifestRecord:
        return ingest_hour(hour, clock(), storage, fetch=fetch, **ingest_kwargs)

    try:
        _drive(hours=todo, job=job, workers=workers, breaker=breaker, summary=summary, missing=missing)
    finally:
        log_gaps(missing)  # also on a tripped breaker, so the stop point is visible
    return summary


def _drive(hours, job, workers: int, breaker: CircuitBreaker, summary: Counter, missing: list[datetime]) -> None:
    todo = hours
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
                if record.status is Status.MISSING:
                    missing.append(record.hour)
                breaker.observe(record)  # may raise CircuitOpenError; in-flight hours still finish safely
            fill()
