"""Fixtures for silver: raw → bronze → silver on tiny hand-made events, one builder per payload version.

The payloads copy the real shapes profiled in Module 3 (8 sample hours, 2015 → 2026), trimmed to the keys that
matter: the keys the contract extracts, the keys its shape rules look at, and one or two extra keys.
"""

from __future__ import annotations

import uuid
from datetime import date, timedelta

import pytest

from gh_events.bronze import write
from gh_events.silver.build import run_day
from gh_events.silver.contract import load
from gh_events.silver.schema import Silver, create_tables
from tests.bronze.conftest import Lake, event, lake, utc  # noqa: F401  (`lake` is a fixture)

DAY = date(2024, 3, 14)
H = utc(2024, 3, 14, 5)


def iso(t):
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def user(i, kind="User"):
    return {"id": i, "login": f"user{i}", "type": kind, "site_admin": False}


def push_v1(i, t, messages=("fix",)):
    commits = [
        {
            "sha": f"{i}c{n}",
            "author": {"email": "a@example.com", "name": "A"},
            "message": m,
            "distinct": True,
            "url": "u",
        }
        for n, m in enumerate(messages)
    ]
    return event(
        i,
        t,
        type="PushEvent",
        payload={
            "repository_id": 10 + i,
            "push_id": 9000 + i,
            "size": len(commits),
            "distinct_size": len(commits),
            "ref": "refs/heads/main",
            "head": f"{i}h",
            "before": f"{i}b",
            "commits": commits,
        },
    )


def push_v2(i, t):
    return event(
        i,
        t,
        type="PushEvent",
        payload={
            "repository_id": 10 + i,
            "push_id": 9000 + i,
            "ref": "refs/heads/main",
            "head": f"{i}h",
            "before": f"{i}b",
        },
    )


def pr_v1(i, t, action="closed", merged=True, **pr):
    pull = {
        "id": 500 + i,
        "number": i,
        "state": "closed",
        "title": "Add thing",
        "body": "Generated with Claude Code",
        "user": user(i),
        "created_at": iso(t - timedelta(hours=3)),
        "closed_at": iso(t),
        "merged_at": iso(t) if merged else None,
        "merged": merged,
        "draft": False,
        "additions": 3,
        "deletions": 1,
        "changed_files": 1,
        "author_association": "MEMBER",
        "head": {"ref": "claude/feature", "sha": "h1", "repo": {"id": 1}},
        "base": {"ref": "main", "sha": "b1"},
    }
    pull.update(pr)
    return event(i, t, type="PullRequestEvent", payload={"action": action, "number": i, "pull_request": pull})


def pr_v2(i, t, action="merged"):
    pull = {
        "url": "u",
        "id": 500 + i,
        "number": i,
        "head": {"ref": "codex/x", "sha": "h2", "repo": {"id": 1}},
        "base": {"ref": "main", "sha": "b2", "repo": {"id": 1}},
    }
    return event(i, t, type="PullRequestEvent", payload={"action": action, "number": i, "pull_request": pull})


def _issue(i, t, association=True, is_pr=False):
    issue = {
        "id": 700 + i,
        "number": i,
        "state": "open",
        "title": "bug",
        "user": user(100 + i),
        "created_at": iso(t - timedelta(days=1)),
        "closed_at": None,
        "labels": [],
    }
    if association:
        issue["author_association"] = "NONE"
    if is_pr:
        issue["pull_request"] = {"url": "u"}
    return issue


def issues_event(i, t, action="opened", association=True):
    return event(i, t, type="IssuesEvent", payload={"action": action, "issue": _issue(i, t, association)})


def comment_event(i, t, association=True, is_pr=False, bot=False):
    comment = {"id": 800 + i, "user": user(200 + i, "Bot" if bot else "User"), "created_at": iso(t), "body": "hi"}
    if association:
        comment["author_association"] = "CONTRIBUTOR"
    return event(
        i,
        t,
        type="IssueCommentEvent",
        payload={"action": "created", "issue": _issue(i, t, association, is_pr), "comment": comment},
    )


def create_event(i, t, ref="claude/fix-bug"):
    return event(
        i,
        t,
        type="CreateEvent",
        payload={"ref": ref, "ref_type": "branch", "master_branch": "main", "description": None, "pusher_type": "user"},
    )


class SilverLake:
    def __init__(self, spark, lake: Lake, namespace: str):
        self.spark, self.lake = spark, lake
        self.silver = Silver(lakehouse=lake.bronze.lakehouse, bronze=lake.bronze, namespace=namespace)
        self.contract = load()

    def bronze(self, hours=None):
        """Build bronze for every landed hour (``rebuild`` so re-landed hours are picked up too)."""
        write.rebuild(self.spark, self.lake.bronze, sorted(hours or self.lake.raw))

    def run(self, day=DAY):
        return run_day(self.spark, self.silver, self.contract, day)

    def rows(self, table, where="true", order="event_id"):
        return self.spark.sql(f"SELECT * FROM {self.silver.table(table)} WHERE {where} ORDER BY {order}").collect()

    def audit(self, check=None):
        latest = self.spark.sql(f"SELECT max_by(run_id, finished_at) FROM {self.silver.table('runs')}").first()[0]
        where = f"run_id = '{latest}'" + (f" AND check_name = '{check}'" if check else "")
        return self.spark.sql(f"SELECT * FROM {self.silver.table('audit')} WHERE {where} ORDER BY key").collect()


@pytest.fixture
def sl(spark, lake):
    s = SilverLake(spark, lake, namespace="s_" + uuid.uuid4().hex[:10])
    create_tables(spark, s.silver, s.contract)
    return s
