"""The CI fixture lake (ADR-0037): four raw hours of hand-made events, each one there for a reason.

Synthetic accounts and repos only. Payloads carry just the keys silver reads (``src/gh_events/silver/contract.toml``),
in both shapes GitHub has used: the full payloads until ~Sep 2025 (v1) and the trimmed ones from Oct 2025 (v2).
``dbt/tests/fixture/`` asserts the expected results of every case below; change both together.

Hours and what they exercise:
- 2024-03-14 10:00, v1 shapes: AI trailer in a commit, AI text in a PR body, a Bot-typed PR author, a bot reply
  before a human reply (Q2 "any" vs "human"), an exact duplicate line (silver dedup).
- 2025-12-31 23:00 and 2026-01-01 00:00, v2 shapes: an issue opened before midnight and answered after it (day,
  month and year boundary), an issue never answered, AI branch names, the claude[bot] actor, a January issue.
- 2026-02-10 12:00, v2 shapes: a renamed repo and a renamed actor (SCD2 versions). Its comment sets Q2's horizon to
  2026-02-10, so December 2025 is published and January 2026 is right-censored (needs data to 2026-03-02).
"""

from __future__ import annotations

from datetime import UTC, datetime

# --- accounts and repos (ids are small on purpose: nothing here is a real GitHub id) ------------------------------
ALICE, BOB, CAROL, DAVE, ERIN, FRANK = 101, 102, 103, 104, 105, 106
DEPENDABOT, HELPER_BOT, CLAUDE_BOT = 900, 901, 902
WIDGETS, TOOLS = 9001, 9002  # WIDGETS is renamed acme/widgets → acme/gadgets on 2026-02-10
ISSUE_MAR, ISSUE_DEC_ANSWERED, ISSUE_DEC_UNANSWERED, ISSUE_JAN = 70001, 70002, 70003, 70004

LOGINS = {
    ALICE: "alice",
    BOB: "bob",
    CAROL: "carol",
    DAVE: "dave",
    ERIN: "erin",
    FRANK: "frank",
    DEPENDABOT: "dependabot[bot]",
    HELPER_BOT: "helper-bot[bot]",
    CLAUDE_BOT: "claude[bot]",
}
BOTS = {DEPENDABOT, HELPER_BOT, CLAUDE_BOT}


def at(y, mo, d, h, mi=0, s=0) -> datetime:
    return datetime(y, mo, d, h, mi, s, tzinfo=UTC)


def ts(t: datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def user(account: int, login: str | None = None) -> dict:
    return {"id": account, "login": login or LOGINS[account], "type": "Bot" if account in BOTS else "User"}


def envelope(event_id: int, kind: str, t: datetime, actor: int, repo: int, repo_name: str, payload: dict, **kw):
    login = kw.get("login") or LOGINS[actor]
    return {
        "id": str(event_id),
        "type": kind,
        "actor": {
            "id": actor,
            "login": login,
            "display_login": login,
            "gravatar_id": "",
            "url": "u",
            "avatar_url": "a",
        },
        "repo": {"id": repo, "name": repo_name, "url": "u"},
        "payload": payload,
        "public": True,
        "created_at": ts(t),
    }


def issue(number: int, issue_id: int, author: int, created: datetime, v1: bool) -> dict:
    i = {"id": issue_id, "number": number, "state": "open", "user": user(author), "created_at": ts(created)}
    if v1:
        i["author_association"] = "NONE"
    return i


def comment(comment_id: int, author: int, created: datetime, v1: bool, login: str | None = None) -> dict:
    c = {"id": comment_id, "user": user(author, login), "created_at": ts(created)}
    if v1:
        c["author_association"] = "NONE"
    return c


# --- 2024-03-14 10:00 (v1) -----------------------------------------------------------------------------------------
H1 = at(2024, 3, 14, 10)
PUSH_TRAILER = envelope(
    1, "PushEvent", at(2024, 3, 14, 10, 1), ALICE, WIDGETS, "acme/widgets",
    {"push_id": 1, "ref": "refs/heads/main", "head": "a1", "before": "a0", "size": 1, "distinct_size": 1,
     "commits": [{"sha": "a1", "message": "Fix parser\n\nCo-Authored-By: Claude <noreply@anthropic.com>",
                  "distinct": True, "author": {"name": "x", "email": "x"}, "url": "u"}]},
)  # fmt: skip
HOUR_1 = [
    PUSH_TRAILER,
    envelope(
        2,
        "PullRequestEvent",
        at(2024, 3, 14, 10, 2),
        BOB,
        WIDGETS,
        "acme/widgets",
        {
            "action": "opened",
            "number": 5,
            "pull_request": {
                "id": 50005,
                "number": 5,
                "state": "open",
                "draft": False,
                "merged": False,
                "title": "Add cache",
                "body": "Adds a cache.\n\n🤖 Generated with [Claude Code](https://claude.com/claude-code)",
                "head": {"ref": "feature/cache", "sha": "b1"},
                "base": {"ref": "main", "sha": "b0"},
                "user": user(BOB),
                "created_at": ts(at(2024, 3, 14, 10, 2)),
                "closed_at": None,
                "merged_at": None,
                "additions": 10,
                "deletions": 1,
                "changed_files": 2,
            },
        },
    ),  # fmt: skip
    envelope(
        3,
        "PullRequestEvent",
        at(2024, 3, 14, 10, 3),
        DEPENDABOT,
        WIDGETS,
        "acme/widgets",
        {
            "action": "opened",
            "number": 6,
            "pull_request": {
                "id": 50006,
                "number": 6,
                "state": "open",
                "draft": False,
                "merged": False,
                "title": "Bump lib",
                "body": "Bumps lib from 1.0 to 1.1.",
                "head": {"ref": "dependabot/pip/lib-1.1", "sha": "c1"},
                "base": {"ref": "main", "sha": "c0"},
                "user": user(DEPENDABOT),
                "created_at": ts(at(2024, 3, 14, 10, 3)),
                "closed_at": None,
                "merged_at": None,
                "additions": 1,
                "deletions": 1,
                "changed_files": 1,
            },
        },
    ),  # fmt: skip
    envelope(
        4,
        "IssuesEvent",
        at(2024, 3, 14, 10, 5),
        CAROL,
        WIDGETS,
        "acme/widgets",
        {"action": "opened", "issue": issue(1, ISSUE_MAR, CAROL, at(2024, 3, 14, 10, 5), v1=True)},
    ),
    # A bot answers first (1 minute): it counts as a response, not as a human response.
    envelope(
        5,
        "IssueCommentEvent",
        at(2024, 3, 14, 10, 6),
        HELPER_BOT,
        WIDGETS,
        "acme/widgets",
        {
            "action": "created",
            "issue": issue(1, ISSUE_MAR, CAROL, at(2024, 3, 14, 10, 5), v1=True),
            "comment": comment(80001, HELPER_BOT, at(2024, 3, 14, 10, 6), v1=True),
        },
    ),  # fmt: skip
    # The first human answer, 25 minutes after opening.
    envelope(
        6,
        "IssueCommentEvent",
        at(2024, 3, 14, 10, 30),
        DAVE,
        WIDGETS,
        "acme/widgets",
        {
            "action": "created",
            "issue": issue(1, ISSUE_MAR, CAROL, at(2024, 3, 14, 10, 5), v1=True),
            "comment": comment(80002, DAVE, at(2024, 3, 14, 10, 30), v1=True),
        },
    ),  # fmt: skip
    envelope(7, "WatchEvent", at(2024, 3, 14, 10, 40), FRANK, WIDGETS, "acme/widgets", {"action": "started"}),
    PUSH_TRAILER,  # the same line twice: GH Archive does contain duplicates; silver keeps one
]

# --- 2025-12-31 23:00 (v2) -----------------------------------------------------------------------------------------
H2 = at(2025, 12, 31, 23)
HOUR_2 = [
    envelope(
        11,
        "IssuesEvent",
        at(2025, 12, 31, 23, 50),
        ERIN,
        WIDGETS,
        "acme/widgets",
        {"action": "opened", "issue": issue(2, ISSUE_DEC_ANSWERED, ERIN, at(2025, 12, 31, 23, 50), v1=False)},
    ),
    # Never answered: stays in Q2's denominator as "infinitely late".
    envelope(
        12,
        "IssuesEvent",
        at(2025, 12, 31, 23, 55),
        ERIN,
        WIDGETS,
        "acme/widgets",
        {"action": "opened", "issue": issue(3, ISSUE_DEC_UNANSWERED, ERIN, at(2025, 12, 31, 23, 55), v1=False)},
    ),
    envelope(
        13,
        "CreateEvent",
        at(2025, 12, 31, 23, 59, 59),
        FRANK,
        TOOLS,
        "octo/tools",
        {
            "ref": "claude/fix-typo",
            "ref_type": "branch",
            "full_ref": "refs/heads/claude/fix-typo",
            "master_branch": "main",
            "description": None,
            "pusher_type": "user",
        },
    ),  # fmt: skip
    envelope(
        14,
        "PushEvent",
        at(2025, 12, 31, 23, 59, 59),
        ALICE,
        WIDGETS,
        "acme/widgets",
        {"repository_id": WIDGETS, "push_id": 14, "ref": "refs/heads/main", "head": "d1", "before": "d0"},
    ),
]

# --- 2026-01-01 00:00 (v2) -----------------------------------------------------------------------------------------
H3 = at(2026, 1, 1, 0)
HOUR_3 = [
    # 00:00:00 exactly: belongs to 2026-01-01. The bot account and its branch are two signals on one event.
    envelope(
        21,
        "PushEvent",
        at(2026, 1, 1, 0, 0, 0),
        CLAUDE_BOT,
        TOOLS,
        "octo/tools",
        {"repository_id": TOOLS, "push_id": 21, "ref": "refs/heads/claude/fix-typo", "head": "e1", "before": "e0"},
    ),
    # Answers the 23:50 issue 20 minutes later, across midnight: the issue still belongs to December.
    envelope(
        22,
        "IssueCommentEvent",
        at(2026, 1, 1, 0, 10),
        DAVE,
        WIDGETS,
        "acme/widgets",
        {
            "action": "created",
            "issue": issue(2, ISSUE_DEC_ANSWERED, ERIN, at(2025, 12, 31, 23, 50), v1=False),
            "comment": comment(80003, DAVE, at(2026, 1, 1, 0, 10), v1=False),
        },
    ),  # fmt: skip
    envelope(
        23,
        "IssuesEvent",
        at(2026, 1, 1, 0, 20),
        ERIN,
        WIDGETS,
        "acme/widgets",
        {"action": "opened", "issue": issue(4, ISSUE_JAN, ERIN, at(2026, 1, 1, 0, 20), v1=False)},
    ),
    # A v2 PR: no user, no body, no created_at (the trimmed payload); a codex/ branch is a signal.
    envelope(
        24,
        "PullRequestEvent",
        at(2026, 1, 1, 0, 30),
        BOB,
        TOOLS,
        "octo/tools",
        {
            "action": "opened",
            "number": 7,
            "pull_request": {
                "id": 50007,
                "number": 7,
                "url": "u",
                "head": {"ref": "codex/add-tests", "sha": "f1"},
                "base": {"ref": "main", "sha": "f0"},
            },
        },
    ),  # fmt: skip
]

# --- 2026-02-10 12:00 (v2) -----------------------------------------------------------------------------------------
H4 = at(2026, 2, 10, 12)
HOUR_4 = [
    # Same repo id, new name: dim_repo gets a second version.
    envelope(
        31,
        "PushEvent",
        at(2026, 2, 10, 12, 0),
        ALICE,
        WIDGETS,
        "acme/gadgets",
        {"repository_id": WIDGETS, "push_id": 31, "ref": "refs/heads/main", "head": "g1", "before": "g0"},
    ),
    # Same actor id, new login: dim_actor gets a second version. Answers the January issue (right-censored anyway).
    envelope(
        32,
        "IssueCommentEvent",
        at(2026, 2, 10, 12, 5),
        CAROL,
        WIDGETS,
        "acme/gadgets",
        {
            "action": "created",
            "issue": issue(4, ISSUE_JAN, ERIN, at(2026, 1, 1, 0, 20), v1=False),
            "comment": comment(80004, CAROL, at(2026, 2, 10, 12, 5), v1=False, login="carol-new"),
        },
        login="carol-new",
    ),  # fmt: skip
]

HOURS: dict[datetime, list[dict]] = {H1: HOUR_1, H2: HOUR_2, H3: HOUR_3, H4: HOUR_4}
