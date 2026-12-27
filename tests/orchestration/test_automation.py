"""ADR-0019's graph: partition mappings and when automation builds a day (dependency-driven, never partial)."""

import dagster as dg

from gh_events.orchestration.assets import BRONZE, RAW, SILVER, SILVER_KEYS

from .conftest import day_hours, report, utc


def _requested(result, key):
    return sorted(result.get_requested_partitions(key))


def test_bronze_day_maps_to_its_24_hours_and_silver_to_three_bronze_days(defs):
    graph = defs.resolve_asset_graph()
    up = graph.get_parent_partition_keys_for_child
    hours = up("2024-03-03", RAW, BRONZE).partitions_subset.get_partition_keys()
    assert sorted(hours) == day_hours("2024-03-03")
    days = up("2024-03-03", BRONZE, SILVER).partitions_subset.get_partition_keys()
    assert sorted(days) == ["2024-03-02", "2024-03-03", "2024-03-04"]  # raw hours D-1 23 … D+1 00 (ADR-0008)
    first = up("2024-03-01", BRONZE, SILVER).partitions_subset.get_partition_keys()
    assert sorted(first) == ["2024-03-01", "2024-03-02"]  # no day before the start: not a blocker


def test_a_day_waits_for_all_24_hours_then_builds_once(defs, instance):
    now = utc(2024, 3, 10)
    r0 = dg.evaluate_automation_conditions(defs, instance, evaluation_time=now)
    report(instance, RAW, day_hours("2024-03-03")[:23], status="done")
    r1 = dg.evaluate_automation_conditions(defs, instance, evaluation_time=now, cursor=r0.cursor)
    assert _requested(r1, BRONZE) == []  # hour 23 not terminal yet: no partial day
    report(instance, RAW, day_hours("2024-03-03")[23:], status="missing")  # missing at source counts as terminal
    r2 = dg.evaluate_automation_conditions(defs, instance, evaluation_time=now, cursor=r1.cursor)
    assert _requested(r2, BRONZE) == ["2024-03-03"]
    r3 = dg.evaluate_automation_conditions(defs, instance, evaluation_time=now, cursor=r2.cursor)
    assert _requested(r3, BRONZE) == []  # requested once, not on every tick


def test_silver_waits_for_neighbouring_bronze_days(defs, instance):
    now = utc(2024, 3, 10)
    r0 = dg.evaluate_automation_conditions(defs, instance, evaluation_time=now)
    report(instance, BRONZE, ["2024-03-02", "2024-03-03"])
    r1 = dg.evaluate_automation_conditions(defs, instance, evaluation_time=now, cursor=r0.cursor)
    assert "2024-03-03" not in _requested(r1, SILVER)  # bronze 03-04 (holds D+1 00) not built yet
    report(instance, BRONZE, ["2024-03-04"])
    r2 = dg.evaluate_automation_conditions(defs, instance, evaluation_time=now, cursor=r1.cursor)
    assert "2024-03-03" in _requested(r2, SILVER)
    assert all(_requested(r2, k) == _requested(r2, SILVER) for k in SILVER_KEYS)  # one step, all tables


def test_adopting_existing_state_triggers_no_rebuild(defs, instance):
    """ADR-0018: reconcile reports raw, then bronze, then silver; automation must not rebuild what is reported."""
    now = utc(2024, 3, 10)
    r0 = dg.evaluate_automation_conditions(defs, instance, evaluation_time=now)
    days = ["2024-03-01", "2024-03-02", "2024-03-03", "2024-03-04", "2024-03-05"]
    for d in days:
        report(instance, RAW, day_hours(d), status="done")
    report(instance, BRONZE, days)
    for key in SILVER_KEYS:
        report(instance, key, days)
    r1 = dg.evaluate_automation_conditions(defs, instance, evaluation_time=now, cursor=r0.cursor)
    assert _requested(r1, BRONZE) == [] and _requested(r1, SILVER) == []


def test_adopted_hours_whose_day_was_never_built_are_built_once(defs, instance):
    """Raw recorded before automation ever ran (adopt), bronze never built: the day must still be picked up."""
    now = utc(2024, 3, 10)
    report(instance, RAW, day_hours("2024-03-02"), status="done")
    r0 = dg.evaluate_automation_conditions(defs, instance, evaluation_time=now)
    assert _requested(r0, BRONZE) == ["2024-03-02"]
    r1 = dg.evaluate_automation_conditions(defs, instance, evaluation_time=now, cursor=r0.cursor)
    assert _requested(r1, BRONZE) == []  # not again while it is missing (e.g. its run failed)
