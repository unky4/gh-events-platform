"""raw_hour's error classes (ADR-0020) and the raw sensor's planning (ADR-0019). No network: ingestion is faked."""

from datetime import timedelta

import dagster as dg
import pytest

from gh_events.ingest.models import Status
from gh_events.orchestration import assets
from gh_events.orchestration.assets import RAW, Transient, hour_key
from gh_events.orchestration.resources import Lake
from gh_events.orchestration.sensors import plan_raw

from .conftest import record, report, utc

H = utc(2024, 3, 3, 7)
KEY = hour_key(H)


@pytest.fixture
def fake_ingest(monkeypatch, storage):
    """ingest_hour that writes the record a test scripts; the canary probe answers what the test says."""
    state = {"status": Status.DONE, "canary": 200}

    def ingest(hour, now, store, **kw):
        return record(store, hour, state["status"], last_error="scripted")

    monkeypatch.setattr(assets, "ingest_hour", ingest)
    monkeypatch.setattr(assets, "head_status", lambda url: state["canary"])
    return state


def run_raw_all(lake_assets, settings, instance, key=KEY):
    raw_hour = lake_assets[0]
    ctx = dg.build_asset_context(partition_key=key, instance=instance)
    return list(raw_hour(ctx, lake=Lake(root=str(settings.root))))


def run_raw(lake_assets, settings, instance):
    """The outputs only (the volume check results are tested in tests/dq)."""
    return [o for o in run_raw_all(lake_assets, settings, instance) if isinstance(o, dg.Output)]


def test_landed_hour_materialises_with_its_status(fake_ingest, lake_assets, settings, instance):
    out = run_raw(lake_assets, settings, instance)
    assert len(out) == 1 and out[0].metadata["status"].value == "done"


def test_not_yet_published_is_not_a_failure_and_materialises_nothing(fake_ingest, lake_assets, settings, instance):
    fake_ingest["status"] = Status.NOT_YET_AVAILABLE
    assert run_raw(lake_assets, settings, instance) == []


def test_corrupt_file_fails_without_retry(fake_ingest, lake_assets, settings, instance):
    fake_ingest["status"] = Status.CORRUPT
    with pytest.raises(dg.Failure) as e:
        run_raw(lake_assets, settings, instance)
    assert e.value.allow_retries is False


def test_transient_failure_is_retryable(fake_ingest, lake_assets, settings, instance):
    fake_ingest["status"] = Status.FAILED
    with pytest.raises(Transient):
        run_raw(lake_assets, settings, instance)


def test_missing_needs_a_healthy_canary(fake_ingest, lake_assets, settings, instance):
    fake_ingest["status"], fake_ingest["canary"] = Status.MISSING, 503
    with pytest.raises(Transient, match="canary"):  # probably our bug, not a gap: don't record it
        run_raw(lake_assets, settings, instance)
    fake_ingest["canary"] = 200
    assert run_raw(lake_assets, settings, instance)[0].metadata["status"].value == "missing"


def test_weekly_recheck_that_finds_nothing_new_does_not_rematerialise(fake_ingest, lake_assets, settings, instance,
                                                                      storage):
    fake_ingest["status"] = Status.MISSING
    record(storage, H, Status.MISSING)
    report(instance, RAW, [KEY], status="missing")
    assert run_raw(lake_assets, settings, instance) == []  # else its days would rebuild every week for nothing


# --- sensor planning ---------------------------------------------------------------------------------------

NOW = utc(2024, 3, 3, 12)  # latest expected hour: 10:00 (published at ~11:05)


def keys_until(hour):
    k, out = utc(2024, 3, 3, 0), []
    while k <= hour:
        out.append(hour_key(k))
        k += timedelta(hours=1)
    return out


def test_sensor_requests_unrecorded_due_hours_oldest_first(instance, storage):
    report(instance, RAW, [hour_key(utc(2024, 3, 3, h)) for h in (0, 1, 2)], status="done")
    record(storage, utc(2024, 3, 3, 4), Status.CORRUPT)  # needs a human: never requested in a loop
    record(storage, utc(2024, 3, 3, 5), Status.DONE)  # done outside Dagster: reconcile's job, not a download
    chosen, _ = plan_raw(instance, storage, keys_until(utc(2024, 3, 3, 23)), NOW, recheck=set(),
                         in_flight={hour_key(utc(2024, 3, 3, 6))})
    assert chosen == [hour_key(utc(2024, 3, 3, h)) for h in (3, 7, 8, 9, 10)]  # 11+ not published yet


def test_sensor_rechecks_missing_hours_weekly_and_caps_requests(instance, storage):
    old, recent = utc(2024, 2, 1, 0), utc(2024, 2, 1, 1)
    record(storage, old, Status.MISSING, last_checked_at=NOW - timedelta(days=8))
    record(storage, recent, Status.MISSING, last_checked_at=NOW - timedelta(days=1))
    report(instance, RAW, [hour_key(old), hour_key(recent)], status="missing")
    report(instance, RAW, keys_until(utc(2024, 3, 3, 10)), status="done")
    chosen, _ = plan_raw(instance, storage, keys_until(utc(2024, 3, 3, 10)), NOW,
                         recheck={hour_key(old), hour_key(recent)}, in_flight=set())
    assert chosen == [hour_key(old)]
    report(instance, RAW, [], status="done")
    many, _ = plan_raw(instance, storage, [hour_key(utc(2024, 1, 1) + timedelta(hours=i)) for i in range(100)], NOW,
                       recheck=set(), in_flight=set(), limit=48)
    assert len(many) == 48 and many[0] == hour_key(utc(2024, 1, 1))
