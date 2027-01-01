# 0039. `main` is protected by a ruleset (PR + green CI, no bypass, merge commits); AWS is the only cloud environment

- **Status:** Accepted (2027-01-01)
- **Date:** 2027-01-01
- **Module:** 8

## Context

- The module's done criterion: *a PR that breaks a model or a test can't be merged.* CI (ADR-0036) only reports
  results. GitHub has to refuse the merge.
- With ADR-0038, a merge to `main` is a deploy, and the CI deploy role can only be assumed from `main`. Protecting
  `main` is therefore protecting prod and the AWS account.
- One contributor. GitHub doesn't let you approve your own PR.
- Environments today:
  - dbt already has `dev` / `prod` / `cloud` targets;
  - locally, a dev lakehouse on the SSD and a prod lake on the HDD;
  - in AWS, one environment, which is prod.

## Options considered

**Admin bypass:** on (protection is a suggestion, and the 2 a.m. hotfix skips CI) vs **off** (even a one-line fix
waits ~8 minutes for CI).

**Merge method:**
- **Merge commit:** keeps every branch commit plus a merge commit, the same as the `--no-ff` merges so far.
- **Squash:** one commit per PR, a linear history. The usual company default for small PRs.
- **Rebase:** linear, with commits kept. Rarely chosen.

**Cloud environments:**
- **A — no cloud dev.** Dev = laptop + CI fixture + moto; AWS = prod. $0 extra.
- **B — Terraform workspaces.** A second state from the same code. Cheap, but both environments share credentials and
  a backend; one wrong `workspace select` applies to prod. Good for short-lived copies, criticised as a permanent
  dev/prod split.
- **C — a folder or AWS account per environment.** The gold standard for isolation; doubles the resources.

## Decision

- **A ruleset on `main`:**
  - require a pull request;
  - require the CI status checks to pass, with the branch up to date;
  - block force pushes and deletion;
  - 0 required approvals;
  - **no bypass, including for the admin**.
- **Merge commits only.** Squash and rebase are disabled in the repo settings. One PR per module; the module boundary
  stays visible in `main`'s history. AGENTS.md §9 stays the same, except that the `--no-ff` merge now happens on
  GitHub through the PR.
- **Environments: A.** AWS is the only cloud environment. A dev environment only helps if every change is deployed
  and run there before prod; we'd pay a Fargate run per merge plus a copy of the raw data. Without that, it becomes an
  unused environment that drifts from prod ("staging rot").

## Consequences

- **What becomes easier:** nothing reaches `main`, and therefore prod, without green CI.
- **What becomes harder:**
  - every change, including hotfixes, needs a branch, a PR and a CI run;
  - a merge-commit history isn't linear (accepted: it keeps each module's reasoning);
  - the first real contact between a change and Glue/Fargate/IAM is in prod.
- **Risks we accept:**
  - Bugs CI can't see reach prod. Mitigations:
    - rollback in seconds (ADR-0038);
    - job-failure alerts;
    - the DQ gate blocks a bad serving export (ADR-0022);
    - raw is immutable, so any broken run can be re-run.
  - With 0 approvals, review is self-review. The checks are the real gate.
- **When we would revisit this:**
  - a second contributor → 1 required approval, then C (an account per environment) as the platform grows;
  - squash merges if PRs become small and frequent;
  - for a one-off risky infra change, a temporary workspace (B) is acceptable, destroyed afterwards.

## Implementation notes (Build, 2027-01-01)

- Ruleset `main-protection` (id 31042995), created through the GitHub API, enforcement active, **empty bypass list**:
  - no deletion, no force push;
  - pull request required, 0 approvals, merge method `merge` only;
  - required checks (strict, branch up to date): `lint`, `test (ingest-cloud-orchestration)`,
    `test (bronze-silver)`, `test (dq)`, `gold`, `terraform`, `build (raw)`, `build (lake)`.
- `deploy` is deliberately **not** a required check: it is skipped on every PR, so requiring it would block every
  merge.
- The repository allows merge commits only (squash and rebase off).
- A direct push to `main` was not tried as a test: if the protection had a gap, that push would deploy. The
  proof is the Break it phase: a PR that breaks a model can't be merged.

## How I'd explain this in an interview

"`main` is protected with no bypass: a PR can only merge when CI is green, and that includes me. It matters doubly
because merging deploys and only `main` can assume the deploy role. I have no cloud dev environment on purpose: it
would only earn its cost if every change ran there first, and otherwise it drifts from prod. Instead I rely on CI
with a fixture lake, a rollback that takes seconds, failure alerts and a DQ gate. With a second engineer I'd add
required reviews and an AWS account per environment."
