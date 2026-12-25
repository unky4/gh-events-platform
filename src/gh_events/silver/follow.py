"""Build silver days while bronze is being built, as soon as each day's bronze input is complete.

A silver day D reads bronze rows with ``created_at`` on D. Those rows come from the raw hours D 00 … D 23, plus the
neighbours that can hold stray events: D-1 23 and D+1 00 (ADR-0008). So D is **complete** when every one of those
hours that is ``done`` in the raw manifest is in bronze. Hours the source never published (``missing``) or that
failed can't be in bronze, so they don't hold a day back. They also can't add rows later without a new raw file,
and a new raw file changes the day's input hash, so ``silver.build.plan`` rebuilds that day.

The follower is a bronze ``on_batch`` hook: after each bronze batch it marks the batch's hours as present and builds
the days that just became complete (and are stale). One process, one Spark session: the steps take turns instead
of competing for the same disk and the SQLite catalog. A silver failure is logged and left for the final
``silver.build.build`` pass (stale days are rebuilt there); it never stops bronze.
"""

from __future__ import annotations

import logging
from datetime import date, datetime, time, timedelta, timezone

from pyspark.sql import SparkSession

from gh_events.ingest.models import ManifestRecord, Status
from gh_events.silver import build
from gh_events.silver.contract import Contract
from gh_events.silver.schema import Silver

log = logging.getLogger(__name__)

HOUR = timedelta(hours=1)


def input_hours(day: date) -> list[datetime]:
    """The raw hours whose files can hold events of ``day``: D-1 23 through D+1 00."""
    start = datetime.combine(day, time(0), tzinfo=timezone.utc) - HOUR
    return [start + i * HOUR for i in range(26)]


def days_touched(hours: list[datetime]) -> set[date]:
    """Days whose input includes any of these hours."""
    return {(h + d).date() for h in hours for d in (-HOUR, timedelta(0), HOUR)}


def _utc(h: datetime) -> datetime:
    return h.replace(tzinfo=timezone.utc) if h.tzinfo is None else h.astimezone(timezone.utc)


class Follower:
    def __init__(self, spark: SparkSession, silver: Silver, contract: Contract, raw: dict[datetime, ManifestRecord]):
        self.spark, self.silver, self.contract = spark, silver, contract
        self.done = {_utc(h) for h, r in raw.items() if r.status is Status.DONE}
        self.present: set[datetime] = set()
        self.waiting: set[date] = set()  # touched days not complete yet
        self.built = self.failed = 0

    def start(self) -> None:
        """Note what bronze already holds and build the stale days among those that are complete."""
        self.present = {_utc(r[0]) for r in self.spark.sql(
            f"SELECT DISTINCT _source_hour FROM {self.silver.bronze.events}").collect()}
        stale = build.plan(self.spark, self.silver)
        log.info("follower: bronze holds %d hour(s); %d silver day(s) stale", len(self.present), len(stale))
        self.waiting |= set(stale)
        self._build_ready(check_stale=False)

    def complete(self, day: date) -> bool:
        return all(h in self.present for h in input_hours(day) if h in self.done)

    def on_batch(self, hours: list[datetime]) -> None:
        hours = [_utc(h) for h in hours]
        self.present |= set(hours)
        self.waiting |= days_touched(hours)
        self._build_ready()

    def _build_ready(self, check_stale: bool = True) -> None:
        for day in sorted(d for d in self.waiting if self.complete(d)):
            self.waiting.discard(day)
            if check_stale and not build.plan(self.spark, self.silver, day, day):
                continue  # bronze re-processed the same raw files: same input hash, silver is up to date
            try:
                build.run_day(self.spark, self.silver, self.contract, day)
                self.built += 1
            except Exception as e:  # noqa: BLE001 - never stop bronze; the final build pass retries stale days
                self.failed += 1
                log.error("follower: silver %s failed, left for the final pass: %s", day, str(e).splitlines()[0])
