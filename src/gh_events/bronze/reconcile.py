"""Which hours should bronze (re)build? Compare raw with bronze, hour by hour (ADR-0008).

No watermark: a watermark misses gaps, republished files and hours that land out of order.

| Raw manifest           | Bronze ledger        | Action  |
|------------------------|----------------------|---------|
| done, sha X            | absent               | build   |
| done, sha X            | built from sha X     | nothing |
| done, sha Y            | built from sha X     | rebuild |
| missing/lost/corrupt…  | present              | flag (keep bronze; a human decides) |
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime

from gh_events.bronze.ledger import LedgerRow
from gh_events.ingest.models import ManifestRecord, Status


@dataclass
class Plan:
    build: list[datetime] = field(default_factory=list)  # new hours
    rebuild: list[datetime] = field(default_factory=list)  # raw changed (sha differs)
    flagged: list[tuple[datetime, str]] = field(default_factory=list)  # bronze has it, raw is not done

    @property
    def todo(self) -> list[datetime]:
        return sorted(self.build + self.rebuild)

    def by_day(self) -> dict[date, list[datetime]]:
        """Group by the *file* hour's day: one commit per day (ADR-0007)."""
        days: dict[date, list[datetime]] = defaultdict(list)
        for h in self.todo:
            days[h.date()].append(h)
        return dict(sorted(days.items()))


def plan(raw: dict[datetime, ManifestRecord], bronze: dict[datetime, LedgerRow],
         start: datetime | None = None, end: datetime | None = None) -> Plan:
    def in_window(h: datetime) -> bool:
        return (start is None or h >= start) and (end is None or h <= end)

    p = Plan()
    for hour, record in sorted(raw.items()):
        if not in_window(hour):
            continue
        have = bronze.get(hour)
        if record.status is Status.DONE:
            if have is None:
                p.build.append(hour)
            elif have.sha256 != record.sha256:
                p.rebuild.append(hour)
        elif have is not None:
            p.flagged.append((hour, f"raw is {record.status} but bronze has {have.row_count} rows"))
    for hour, have in bronze.items():  # bronze rows for an hour raw has no record of at all
        if in_window(hour) and hour not in raw:
            p.flagged.append((hour, f"no raw manifest record but bronze has {have.row_count} rows"))
    p.flagged.sort()
    return p
