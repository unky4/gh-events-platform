"""The manifest record: one per hour, the ingester's memory of what happened (ADR-0003)."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, replace
from datetime import datetime
from enum import StrEnum


class Status(StrEnum):
    DONE = "done"  # file is in the raw zone and passed validation
    FAILED = "failed"  # transient errors on every attempt this run; retried next run
    NOT_YET_AVAILABLE = "not_yet_available"  # 404 inside the grace period; retried next run
    MISSING = "missing"  # 404 past the grace period; re-checked weekly
    CORRUPT = "corrupt"  # a file at the final key fails validation; kept, needs a human
    LOST = "lost"  # record said done but the file is gone; re-downloaded next run


_TIME_FIELDS = ("hour", "ingested_at", "last_checked_at")


@dataclass(frozen=True)
class ManifestRecord:
    hour: datetime
    status: Status
    last_error: str | None = None
    attempts: int = 0  # cumulative download attempts over all runs
    bytes: int | None = None
    line_count: int | None = None
    sha256: str | None = None
    ingested_at: datetime | None = None
    last_checked_at: datetime | None = None

    def evolve(self, **changes) -> ManifestRecord:
        return replace(self, **changes)

    def to_json(self) -> bytes:
        data = asdict(self)
        for name in _TIME_FIELDS:
            if data[name] is not None:
                data[name] = data[name].isoformat()
        data["status"] = str(self.status)
        return (json.dumps(data, indent=2, sort_keys=True) + "\n").encode()

    @classmethod
    def from_json(cls, raw: bytes) -> ManifestRecord:
        data = json.loads(raw)
        for name in _TIME_FIELDS:
            if data.get(name) is not None:
                data[name] = datetime.fromisoformat(data[name])
        data["status"] = Status(data["status"])
        return cls(**data)
