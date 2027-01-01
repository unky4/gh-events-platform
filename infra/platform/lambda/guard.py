"""The guard Lambda (ADR-0031, ADR-0033). Two jobs, one narrow role (gh-killswitch):

- **Kill switch:** invoked through SNS (the $7 budget alert or the log-flood alarm). Disables both schedules and stops
  every running task. Restart is manual: look first, then `terraform apply` with schedules_enabled = true.
- **Sweeper:** invoked every 15 minutes. ECS has no task timeout; the in-container `timeout` is the first line, and
  this stops any task that has run longer than its limit anyway (a hung `timeout`, a stuck image pull).
"""

import json
import os
from datetime import UTC, datetime, timedelta

import boto3

SCHEDULES = os.environ["SCHEDULES"].split(",")
CLUSTER = os.environ["CLUSTER"]
LIMITS = json.loads(os.environ["LIMITS_MINUTES"])  # task family -> minutes, already including a grace period
UPDATE_KEYS = (
    "ScheduleExpression",
    "ScheduleExpressionTimezone",
    "Target",
    "FlexibleTimeWindow",
    "Description",
    "GroupName",
    "StartDate",
    "EndDate",
    "KmsKeyArn",
    "ActionAfterCompletion",
)

scheduler = boto3.client("scheduler")
ecs = boto3.client("ecs")


def handler(event, context):
    if event.get("Records"):  # SNS
        return kill([r.get("Sns", {}).get("Subject") for r in event["Records"]])
    return sweep()


def kill(subjects):
    disabled = []
    for name in SCHEDULES:
        s = scheduler.get_schedule(Name=name)
        if s["State"] == "DISABLED":
            continue
        # UpdateSchedule replaces the whole schedule: send everything back, with State changed
        scheduler.update_schedule(Name=name, State="DISABLED", **{k: s[k] for k in UPDATE_KEYS if s.get(k) is not None})
        disabled.append(name)
    stopped = _stop(lambda task: True, "gh-events kill switch")
    result = {"action": "kill", "trigger": subjects, "disabled": disabled, "stopped": stopped}
    print(json.dumps(result))
    return result


def sweep():
    now = datetime.now(UTC)

    def too_old(task):
        family = task["taskDefinitionArn"].rsplit("/", 1)[1].split(":")[0]
        started = task.get("startedAt") or task.get("createdAt")
        return family in LIMITS and now - started > timedelta(minutes=LIMITS[family])

    stopped = _stop(too_old, "gh-events sweeper: ran past its timeout")
    result = {"action": "sweep", "stopped": stopped}
    print(json.dumps(result))
    return result


def _stop(predicate, reason):
    arns = [
        a
        for page in ecs.get_paginator("list_tasks").paginate(cluster=CLUSTER, desiredStatus="RUNNING")
        for a in page["taskArns"]
    ]
    stopped = []
    for i in range(0, len(arns), 100):
        for task in ecs.describe_tasks(cluster=CLUSTER, tasks=arns[i : i + 100])["tasks"]:
            if predicate(task):
                ecs.stop_task(cluster=CLUSTER, task=task["taskArn"], reason=reason)
                stopped.append(task["taskArn"].rsplit("/", 1)[1])
    return stopped
