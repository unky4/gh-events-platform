"""ADR-0022 in Dagster: raw_hour's volume check, and the repair sensor's run requests. No Spark."""

import json
from datetime import timedelta

import dagster as dg

from gh_events.ingest.models import Status
from gh_events.orchestration.assets import RAW
from gh_events.orchestration.dq import DQ, changed_days
from gh_events.orchestration.definitions import build_defs

from .conftest import record, report, utc
from .test_raw_and_sensor import H, fake_ingest, run_raw_all  # noqa: F401  (fixture)


WEEK = timedelta(days=7)


def checks(out):
    return {c.check_name: c for c in out if isinstance(c, dg.AssetCheckResult)}


def test_quiet_hour_warns_and_logs_but_still_materialises(fake_ingest, lake_assets, settings, instance, storage):
    for k in range(1, 5):  # usual: 1000 events at this hour of the week
        record(storage, H - k * WEEK, line_count=1000)
    out = run_raw_all(lake_assets, settings, instance)  # fake ingest lands 10 lines
    c = checks(out)["volume_hourly"]
    assert any(isinstance(o, dg.Output) for o in out)
    assert c.passed is False and c.severity == dg.AssetCheckSeverity.WARN
    assert "WARN volume: hour" in (settings.root / "logs" / "alerts.log").read_text()


def test_normal_hour_passes_and_not_published_is_skipped(fake_ingest, lake_assets, settings, instance, storage):
    for k in range(1, 5):
        record(storage, H - k * WEEK, line_count=12)
    assert checks(run_raw_all(lake_assets, settings, instance))["volume_hourly"].passed
    fake_ingest["status"] = Status.NOT_YET_AVAILABLE
    c = checks(run_raw_all(lake_assets, settings, instance, key="2024-03-03-08:00"))["volume_hourly"]
    assert c.passed and c.metadata["status"].value == "skipped"


def test_repair_sensor_asks_for_one_forced_rebuild_per_day(settings, instance):
    defs = build_defs(settings)
    instance.report_runless_asset_event(dg.AssetMaterialization(
        asset_key=DQ, metadata={"repair_days": json.dumps(["2024-03-02", "2024-03-04"])}))
    sensor = defs.get_sensor_def("dq_repairs")
    ctx = dg.build_sensor_context(instance=instance, definitions=defs)
    requests = sensor.evaluate_tick(ctx).run_requests
    assert sorted(r.partition_key for r in requests) == ["2024-03-02", "2024-03-04"]
    assert all(r.run_config["ops"]["silver_day"]["config"]["force"] for r in requests)
    assert sensor.evaluate_tick(dg.build_sensor_context(instance=instance, definitions=defs,
                                                         cursor=ctx.cursor)).run_requests == []  # once


def test_changed_days_come_from_the_event_log(instance):
    report(instance, RAW, ["2024-03-03-07:00"])
    report(instance, dg.AssetKey("bronze_day"), ["2024-03-01"])
    assert changed_days(instance, 0) == {utc(2024, 3, 3).date(), utc(2024, 3, 1).date()}
