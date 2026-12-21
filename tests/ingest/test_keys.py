"""Tests for keys.py: the layout decided in ADR-0002 and ADR-0003."""

from datetime import datetime, timedelta, timezone

import pytest

from gh_events.ingest import keys


def utc(y, m, d, h):
    return datetime(y, m, d, h, tzinfo=timezone.utc)


@pytest.mark.parametrize(
    "hour, expected",
    [
        (utc(2024, 3, 14, 5), "2024-03-14-5.json.gz"),
        (utc(2024, 3, 14, 15), "2024-03-14-15.json.gz"),
        (utc(2015, 1, 1, 0), "2015-01-01-0.json.gz"),
    ],
)
def test_source_file_name_is_not_zero_padded(hour, expected):
    assert keys.source_file_name(hour) == expected


def test_source_url():
    assert keys.source_url(utc(2024, 3, 14, 5)) == "https://data.gharchive.org/2024-03-14-5.json.gz"


@pytest.mark.parametrize(
    "hour, expected",
    [
        (utc(2024, 3, 14, 5), "raw/gharchive/date=2024-03-14/hour=05/2024-03-14-5.json.gz"),
        (utc(2024, 3, 14, 23), "raw/gharchive/date=2024-03-14/hour=23/2024-03-14-23.json.gz"),
        (utc(2015, 1, 1, 0), "raw/gharchive/date=2015-01-01/hour=00/2015-01-01-0.json.gz"),
    ],
)
def test_raw_key(hour, expected):
    assert keys.raw_key(hour) == expected


def test_manifest_key():
    assert keys.manifest_key(utc(2024, 3, 14, 5)) == "manifest/gharchive/date=2024-03-14/hour=05.json"


def test_raw_keys_for_one_day_sort_in_hour_order():
    day = [keys.raw_key(utc(2024, 3, 14, h)) for h in range(24)]
    assert sorted(day) == day


def test_other_timezones_are_converted_to_utc():
    plus_two = timezone(timedelta(hours=2))
    assert keys.raw_key(datetime(2024, 3, 14, 7, tzinfo=plus_two)) == keys.raw_key(utc(2024, 3, 14, 5))


@pytest.mark.parametrize(
    "bad",
    [
        datetime(2024, 3, 14, 5),  # naive: which timezone?
        datetime(2024, 3, 14, 5, 30, tzinfo=timezone.utc),  # not the start of an hour
    ],
)
def test_ambiguous_hours_are_rejected(bad):
    with pytest.raises(ValueError):
        keys.raw_key(bad)
