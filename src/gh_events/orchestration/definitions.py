"""The Dagster code location: ``dagster dev -m gh_events.orchestration.definitions`` (via ``orchestrate.sh``).

Run-level time limits (``dagster/max_runtime``, enforced by run monitoring) are the per-attempt budget times the
4 attempts plus the 35 min of backoff between them (ADR-0020): a safety net behind the per-attempt timeouts.
"""

from __future__ import annotations

import dagster as dg

from gh_events.orchestration.assets import DAY_ATTEMPT_SECONDS, build_assets, partitions
from gh_events.orchestration.dq import build_dq
from gh_events.orchestration.gold import DBT_ATTEMPT_SECONDS, build_gold
from gh_events.orchestration.reconcile import build_reconcile_job
from gh_events.orchestration.resources import Lake, NoStorage, SparkSession
from gh_events.orchestration.sensors import build_sensors
from gh_events.orchestration.settings import Settings

BACKOFF_TOTAL = (5 + 10 + 20) * 60
RAW_ATTEMPT_SECONDS = 20 * 60


def run_limit(attempt_seconds: int) -> dict[str, str]:
    return {"dagster/max_runtime": str(4 * attempt_seconds + BACKOFF_TOTAL)}


def build_defs(settings: Settings) -> dg.Definitions:
    hourly, daily = partitions(settings)
    raw_hour, bronze_day, silver_day = build_assets(settings)
    lake = Lake(root=str(settings.root))
    resources = {
        "lake": lake,
        "spark": SparkSession(
            lakehouse=str(settings.root / "lakehouse"),
            driver_memory=settings.spark_memory,
            local_dir=str(settings.spark_tmp),
        ),
        "no_storage": NoStorage(),
    }
    assets: list = [raw_hour, bronze_day, silver_day]
    automation = [
        dg.AutomationConditionSensorDefinition(
            "lakehouse_automation",
            target=[bronze_day, silver_day],
            run_tags=run_limit(DAY_ATTEMPT_SECONDS),
            default_status=dg.DefaultSensorStatus.RUNNING,
            description="Builds bronze/silver days once all their upstream partitions are materialised (ADR-0019).",
        )
    ]

    gold = build_gold(settings)
    if gold is not None:
        gold_assets, dbt = gold
        assets.append(gold_assets)
        resources["dbt"] = dbt
        automation.append(
            dg.AutomationConditionSensorDefinition(
                "gold_automation",
                target=dg.AssetSelection.assets(gold_assets),
                run_tags=run_limit(DBT_ATTEMPT_SECONDS),
                default_status=dg.DefaultSensorStatus.RUNNING,
                description="Runs dbt after silver days change.",
            )
        )

    raw_job = dg.define_asset_job(
        "raw_job", selection=[raw_hour], partitions_def=hourly, tags=run_limit(RAW_ATTEMPT_SECONDS)
    )
    # Backfills (ADR-0019): days through bronze and silver at lower priority than live runs, which come from the
    # automation sensors at the default priority 0; then gold once over the range.
    lakehouse_days = dg.define_asset_job(
        "lakehouse_days",
        selection=dg.AssetSelection.assets(bronze_day, silver_day),
        partitions_def=daily,
        tags={**run_limit(DAY_ATTEMPT_SECONDS), "dagster/priority": "-1"},
        description="Backfill: orchestrate.sh <env> backfill FROM TO",
    )
    jobs = [raw_job, lakehouse_days]
    dq_asset, dq_job, dq_schedules, dq_repairs = build_dq(settings, daily, lakehouse_days)
    assets.append(dq_asset)
    jobs.append(dq_job)
    if gold is not None:
        jobs.append(
            dg.define_asset_job(
                "gold_job",
                selection=dg.AssetSelection.assets(gold_assets),
                tags=run_limit(DBT_ATTEMPT_SECONDS),
                description="dbt over a day range after a backfill: orchestrate.sh <env> gold FROM TO",
            )
        )
    reconcile_job = build_reconcile_job(hourly, daily)
    reconcile_schedule = dg.ScheduleDefinition(
        job=reconcile_job,
        cron_schedule="30 * * * *",
        default_status=dg.DefaultScheduleStatus.RUNNING,
        description="Hourly: mirror runs made outside Dagster (CLIs) into Dagster's view (ADR-0018).",
    )

    return dg.Definitions(
        assets=assets,
        jobs=[*jobs, reconcile_job],
        schedules=[reconcile_schedule, *dq_schedules],
        sensors=[*build_sensors(settings, hourly, raw_job, lake), *automation, dq_repairs],
        resources=resources,
    )


defs = build_defs(Settings.from_env())
