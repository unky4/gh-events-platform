"""Reconciliation (ADR-0018), alerts and per-attempt timeouts (ADR-0020). No Spark: the raw part only."""

import time

import pytest

from gh_events.ingest.models import Status
from gh_events.orchestration import alerts
from gh_events.orchestration.assets import RAW, hour_key
from gh_events.orchestration.reconcile import complete_bronze_days, reconcile
from gh_events.orchestration.resources import AttemptTimeout, Lake, attempt_timeout
from gh_events.orchestration.sensors import fold_recheck

from .conftest import record, report, utc


def test_reconcile_reports_terminal_hours_and_flags_ones_that_are_no_longer(instance, storage, settings):
    record(storage, utc(2024, 3, 3, 0), Status.DONE)
    record(storage, utc(2024, 3, 3, 1), Status.MISSING)
    record(storage, utc(2024, 3, 3, 2), Status.LOST)  # someone found the file gone
    record(storage, utc(2024, 3, 3, 3), Status.NOT_YET_AVAILABLE)
    report(instance, RAW, [hour_key(utc(2024, 3, 3, 2))], status="done")  # Dagster still thinks it's landed
    result = reconcile(instance, Lake(root=str(settings.root)))
    assert result == {"raw_reported": 2, "raw_not_terminal": 1, "bronze_reported": 0, "silver_reported": 0}
    assert instance.get_materialized_partitions(RAW) >= {hour_key(utc(2024, 3, 3, h)) for h in (0, 1)}
    recheck: set[str] = set()
    fold_recheck(instance, None, recheck)
    assert recheck == {hour_key(utc(2024, 3, 3, 1)), hour_key(utc(2024, 3, 3, 2))}  # missing + lost: look again
    n_events = len(instance.fetch_observations(RAW, limit=100).records)
    reconcile(instance, Lake(root=str(settings.root)))
    assert len(instance.fetch_observations(RAW, limit=100).records) == n_events  # idempotent: no duplicate events
    record(storage, utc(2024, 3, 3, 2), Status.DONE, sha="b" * 64)  # re-downloaded
    report(instance, RAW, [hour_key(utc(2024, 3, 3, 2))], status="done")
    fold_recheck(instance, None, recheck := set())
    assert recheck == {hour_key(utc(2024, 3, 3, 1))}


def test_complete_bronze_days_needs_every_hour_terminal_and_in_bronze(storage):
    recs = {utc(2024, 3, 3, h): record(storage, utc(2024, 3, 3, h), Status.DONE, sha=str(h)) for h in range(24)}
    recs[utc(2024, 3, 3, 5)] = record(storage, utc(2024, 3, 3, 5), Status.MISSING)
    in_bronze = {h: r.sha256 for h, r in recs.items() if r.status is Status.DONE}
    assert {d.isoformat() for d in complete_bronze_days(recs, in_bronze)} == {"2024-03-03"}
    in_bronze[utc(2024, 3, 3, 9)] = "republished"  # bronze holds an older version of hour 09
    assert complete_bronze_days(recs, in_bronze) == set()


def test_alert_is_logged_even_when_email_fails(tmp_path):
    bad = alerts.Smtp(host="127.0.0.1", port=1, user="u", password="p", to=["x@example.invalid"])
    assert alerts.alert(tmp_path, "run failed: raw_job", "details", smtp=bad) is False
    text = (tmp_path / "logs" / "alerts.log").read_text()
    assert "[gh-events] run failed: raw_job" in text and "email NOT sent" in text


def test_alert_without_smtp_config_only_logs(tmp_path, monkeypatch):
    for k in ("GH_ALERT_SMTP_HOST", "GH_ALERT_SMTP_USER", "GH_ALERT_SMTP_PASSWORD", "GH_ALERT_EMAIL_TO"):
        monkeypatch.delenv(k, raising=False)
    assert alerts.alert(tmp_path, "stale: raw_hour", "body") is False
    assert "stale: raw_hour" in (tmp_path / "logs" / "alerts.log").read_text()


def test_attempt_timeout_cancels_and_becomes_transient():
    cancelled = []

    def cancel():
        cancelled.append(True)

    with pytest.raises(AttemptTimeout):
        with attempt_timeout(0.1, cancel, "silver 2024-03-03"):
            while not cancelled:  # stands in for a Spark job that errors once cancelled
                time.sleep(0.01)
            raise RuntimeError("job cancelled")
    with attempt_timeout(5, cancel, "fast"):
        pass  # finishing in time: no cancel, no error
    assert cancelled == [True]
