# 0036. CI: every pull request runs lint, tests, dbt on a fixture, Terraform checks and an image build; PRs deploy nothing

- **Status:** Accepted (2027-01-01)
- **Date:** 2027-01-01
- **Module:** 8

## Context

- Today the only workflow is `images.yml`. A push to `main` builds and pushes `:latest`, and the Fargate tasks pull
  `:latest` at their next start (ADR-0031). So a commit reaches prod within an hour, **and no test runs anywhere
  in CI**. The ~200 pytest tests and the 46 dbt nodes run only when someone remembers to run them on the laptop.
- The repo is **public**: anyone can open a pull request from a fork, and the workflow logs are public.
- GitHub-hosted standard runners are free for public repos (`ubuntu-latest`: 4 vCPU, 16 GB). So the cost of CI is
  **feedback time**, not money.
- Part of the module's done criterion: *a PR that breaks a model or a test can't be merged* (the merge block is
  ADR-0039).

## Options considered

### Option A — tests only (pytest)
- Pros: quick to set up.
- Cons: a broken dbt model, broken Terraform or a broken Dockerfile still reaches `main`.

### Option B — a full check suite on every PR, deploy only after merge
- How it works: one `ci` workflow on `pull_request` and on `push` to `main`, with jobs ordered fastest first so it
  fails early: `ruff` → `pytest` → `dbt build` on the fixture (ADR-0037) → `terraform fmt -check` + `validate`
  → `docker build` of both targets **without push**.
- Pros: every layer of the platform has a check before the merge.
- Cons: maybe 5–10 minutes per PR, because Spark starts in the pytest and dbt jobs.

### Option C — B plus live integration tests against GH Archive
- Cons: the tests go red whenever GH Archive is slow or down. A **flaky** suite teaches people to ignore red builds,
  which is worse than having no CI. Rejected.

## Decision

Option B. On a PR, CI **checks everything and deploys nothing**. Its rules:

1. **No live sources.** All tests run on committed fixtures and moto (S3). No network access beyond package and jar
   downloads.
2. **No cloud credentials on PR runs.** `terraform validate` needs none (`init -backend=false`). PR workflows never
   use `pull_request_target`.
3. **Build to prove, don't push.** `docker build` on PRs catches a broken Dockerfile, a missing dependency or a
   `.dockerignore` mistake. Only a push to `main` pushes images (ADR-0038).
4. **Clean and reproducible.** Every run starts from a fresh runner. Caches (pip, Ivy jars, Docker layers) only
   speed things up; the results never depend on them.
5. **Least-privilege tokens.** Default `permissions: contents: read`. Only the `main` image job gets
   `packages: write`.

## Consequences

- **What becomes easier:** a broken model, test, HCL file or Dockerfile is caught before the merge, not at 02:30.
- **What becomes harder:** PRs wait for CI, so the Spark startup and the jar download must be cached to keep the run
  under ~10 minutes. The dev Spark settings (12 GB driver, 48 shuffle partitions) need a small CI profile.
- **Risks we accept:**
  - CI tests the code against known data. It can't see a change in GitHub's payloads, IAM permission gaps, Glue
    quirks or Fargate memory limits. Those are caught in prod by the DQ gate, the freshness check and the job-failure
    alerts (ADR-0022, 0031), and undone by rollback (ADR-0038).
  - Third-party actions can be compromised (e.g. `tj-actions/changed-files`, March 2025). We use few actions,
    mostly GitHub's own and Docker's. We pin them to major versions for now; pinning to a commit SHA is the stricter
    option.
- **When we would revisit this:** if CI regularly takes over ~10 minutes (split jobs, run only what the changed
  paths need); or if a contributor joins (then also pin actions to a SHA).

## How I'd explain this in an interview

"Every PR runs lint, unit and integration tests on fixtures, the whole dbt project on a tiny dataset, Terraform
validation and a Docker build that isn't pushed. A PR checks everything and deploys nothing: it's unreviewed code,
so it never gets cloud credentials and never writes to the registry. CI never calls the live source either, because
flaky tests teach people to ignore red builds."
