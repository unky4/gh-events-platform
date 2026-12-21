"""Where things live: source URLs, raw-zone keys and manifest keys (ADR-0002, ADR-0003).

An *hour* is a timezone-aware UTC ``datetime`` at the start of the hour,
e.g. ``datetime(2024, 3, 14, 5, tzinfo=timezone.utc)``.

Every function here must be computed from the hour alone (no clock, no state), so that a
re-run of the same hour always targets the same key.
"""

from __future__ import annotations

from datetime import datetime, timezone

SOURCE_BASE_URL = "https://data.gharchive.org"
SOURCE_NAME = "gharchive"


def to_hour(value: datetime) -> datetime:
    """Normalise ``value`` to a UTC hour, or raise ``ValueError``.

    - Naive datetimes are rejected: guessing a timezone would silently pick the wrong hour.
    - Aware datetimes in other timezones are converted to UTC (05:00+02:00 is 03:00 UTC).
    - Anything that is not the exact start of an hour (05:30) is rejected.
    """
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"hour must be timezone-aware, got naive {value!r}")
    hour = value.astimezone(timezone.utc)
    if (hour.minute, hour.second, hour.microsecond) != (0, 0, 0):
        raise ValueError(f"hour must be the start of an hour, got {value.isoformat()}")
    return hour


def source_file_name(hour: datetime) -> str:
    """GH Archive's own file name for ``hour``, e.g. ``2024-03-14-5.json.gz``.

    Note: GH Archive does NOT zero-pad the hour.
    """
    h = to_hour(hour)
    return f"{h:%Y-%m-%d}-{h.hour}.json.gz"


def source_url(hour: datetime) -> str:
    """Download URL, e.g. ``https://data.gharchive.org/2024-03-14-5.json.gz``."""
    return f"{SOURCE_BASE_URL}/{source_file_name(hour)}"


def _partition(hour: datetime) -> str:
    """Hive-style partition path, zero-padded so prefix listings sort in time order."""
    h = to_hour(hour)
    return f"date={h:%Y-%m-%d}/hour={h:%H}"


def raw_key(hour: datetime) -> str:
    """Raw-zone key, relative to the storage root (ADR-0002).

    e.g. ``raw/gharchive/date=2024-03-14/hour=05/2024-03-14-5.json.gz``
    """
    return f"raw/{SOURCE_NAME}/{_partition(hour)}/{source_file_name(hour)}"


def manifest_key(hour: datetime) -> str:
    """Manifest-record key, relative to the storage root (ADR-0003).

    e.g. ``manifest/gharchive/date=2024-03-14/hour=05.json``
    """
    return f"manifest/{SOURCE_NAME}/{_partition(hour)}.json"


def quarantine_key(hour: datetime, at: datetime) -> str:
    """Where a corrupt raw file is moved for inspection; timestamped so repeats never collide.

    e.g. ``quarantine/gharchive/date=2024-03-14/hour=05/20261221T112300Z-2024-03-14-5.json.gz``
    """
    stamp = at.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"quarantine/{SOURCE_NAME}/{_partition(hour)}/{stamp}-{source_file_name(hour)}"
