# 0038. Deployment: immutable `:<sha>` images, applied by CI on merge to `main` with GitHub OIDC; the schedules' on/off state belongs to operations

- **Status:** Accepted (2027-01-01)
- **Date:** 2027-01-01
- **Module:** 8
- **Supersedes (in part):** [0031](0031-cloud-compute-fargate-scheduled-tasks.md) (tasks run `:latest`) and the
  laptop-only `apply` of [0034](0034-terraform-on-aws.md) for the `platform` stack. Everything else in both stays.

## Context

- The task definitions point at `ghcr.io/unky4/gh-events-{raw,lake}:latest`, a **mutable tag**. Fargate pulls at each
  task start, so the next hourly run executes whatever `main` was a minute ago. That means:
  - the logs can't say which code a failed run used;
  - rollback = revert + rebuild (~5 min) while jobs keep failing;
  - the hourly and daily tasks can run different code on the same day.
- Every `terraform apply` runs from the laptop. When that's the only path to prod, it's a red line: no review, no
  record, one machine.
- Giving CI AWS access with a stored access key would be a long-lived secret in a **public** repo: it never expires,
  it can leak (a compromised action, `pull_request_target`, a debug print), and an apply-capable key can do almost
  anything in the account.
- The kill switch (ADR-0033) disables the schedules **outside Terraform**. A CI `apply` with `schedules_enabled = true`
  would see that as drift and turn them back on, silently undoing a cost guardrail.

## Options considered

**Image reference:**
- **A — keep `:latest`.** Merge = deploy; the poor traceability and slow rollback above.
- **B — pin `:<sha>` in Terraform.** Each task definition revision names its commit. Rollback = apply the previous
  SHA, in seconds.
- **C — pin by digest (`@sha256:…`).** Like B, but immutable by content hash, not by convention. Protects against a
  re-pushed tag, a threat we don't have: only our own `main` workflow pushes.

**Terraform in CI:**
- **A — `fmt`/`validate` only.** Prod is still applied from the laptop. ❌ (red line)
- **B — `validate` on PR; `plan` + `apply` on merge to `main`.**
- **C — B plus a read-only `plan` on every PR, posted as a comment.** The mature pattern, but for a one-person repo
  it means reviewing yourself.

**CI credentials:** long-lived access keys in GitHub Secrets (❌ while OIDC exists) vs **GitHub OIDC**. GitHub signs
a short token naming the repo, ref and workflow; an IAM role trusts only a specific subject; STS returns
credentials that expire in about an hour.

**Kill switch vs auto-apply:**
1. **`ignore_changes = [state]`** on the two schedules.
2. `-target` the task definitions only (HashiCorp: for exceptional use; IAM/alarm changes would go back to the
   laptop).
3. A plan guard that fails CI if a schedule would change (~15 lines to maintain).

## Decision

- **Images: B.** `images.yml` pushes `:<sha>` (and still `:latest`, for humans only). Terraform's `raw_image` /
  `lake_image` variables lose their `:latest` defaults, and CI passes the merged commit's SHA.
- **Terraform: B.** On a push to `main`, after the checks (ADR-0036) and the image push succeed, a deploy job runs
  `terraform plan` + `apply` on the **`platform`** stack. `bootstrap` and `data` stay manual laptop applies. They
  change rarely, `data` is `prevent_destroy`, and bootstrap creates the OIDC role itself (chicken and egg).
- **Credentials: OIDC.** Bootstrap adds the GitHub OIDC provider and a `gh-events-ci-deploy` role.
  - Its trust policy accepts **only** `repo:unky4/gh-events-platform:ref:refs/heads/main`, with no wildcards.
  - Fork PRs get no OIDC token at all (GitHub gives them read-only tokens without `id-token: write`), so that's a
    second, independent lock.
  - Its permissions cover the `platform` stack's resources, with IAM actions limited to `gh-events-*` names.
  - No AWS key exists anywhere.
- **One deploy at a time:**
  - the deploy job has a GitHub `concurrency: deploy-platform` group (`cancel-in-progress: false`), so overlapping
    merges queue, only the newest waiting run deploys, and an older deploy can't finish after a newer one;
  - the S3 state lock (ADR-0034) is the backstop, with `-lock-timeout=5m`.
- **Rollback:** re-run the previous deploy run (it redeploys that SHA), then revert the bad PR so `main` matches prod
  again. Otherwise the next merge would redeploy the bug.
- **Schedules: fix 1.** The schedules' ENABLED/DISABLED state is an **operations** decision. Terraform creates them,
  then ignores their state. Resuming after the kill switch is a deliberate runbook step (a small script that mirrors
  the kill switch's get-then-update with `State=ENABLED`). Principle: *when a safety mechanism and an automation
  disagree, the safety mechanism wins, and undoing it is a human act.*
- **Config:** the git-ignored `terraform.tfvars` values move to GitHub:
  - `state_bucket` and `schedules_enabled` become Actions **variables**;
  - `alert_email` becomes an Actions **secret**. It isn't a credential, but GitHub masks secrets in logs, and
    `sensitive = true` in Terraform redacts it from plan output. Two layers, because the logs are public.
  - The workflow maps them to `TF_VAR_*`.

## Consequences

- **What becomes easier:**
  - every ECS task definition revision names the commit it runs;
  - rollback = re-run the deploy for the previous SHA;
  - deploys are reviewed, recorded and laptop-free.
- **What becomes harder:** the deploy role needs broad rights to manage IAM roles, which is a privilege-escalation
  path if the `main` branch is compromised. This is why branch protection (ADR-0039) is part of the same design.
  `schedules_enabled` in Terraform only matters at creation.
- **Risks we accept:**
  - No preview of infrastructure changes before a merge (no PR plan). Mitigation: infra PRs run `plan` locally first.
  - A bad merge is live at the next run. Mitigations: the failure alert, then a rollback in seconds.
  - A third party's action in the deploy job could misuse the one-hour credentials. We keep the deploy job's actions
    to `aws-actions/configure-aws-credentials` and HashiCorp's `setup-terraform`.
- **When we would revisit this:** a second contributor (→ plan on PR, and digest pinning); more environments
  (ADR-0039).

## Implementation notes (Build, 2027-01-01)

- **Applied from the laptop on 2027-01-01:**
  - bootstrap: OIDC provider, `gh-events-ci-deploy` role and its policy (`infra/bootstrap/ci_deploy.tf`);
  - platform, one last time: task definitions revision 3 pinned to `:828d747…` (the image that was `:latest`),
    schedule state ignored, guard Lambda reformatted only. A fresh plan then showed no changes, and both schedules
    stayed ENABLED.
- **Task definitions have `create_before_destroy`.** A new image is a new revision; it is registered before the old
  one is deregistered, so a schedule firing mid-deploy always finds an active revision.
- **One workflow, `build-deploy` (`deploy.yml`, was `images.yml`).** On a PR it builds both images. On `main` it
  pushes `:<sha>` and then deploys. So the image always exists before Terraform points at it, and every merge deploys,
  including ones that don't touch the code (the old path filter would have left `:<sha>` unbuilt).
- **The role's permissions were checked with the IAM policy simulator** before the first CI run. Every action tested
  was allowed; self-modification, writing the data state and other Lambdas/task definitions were denied.
  - Finding: the simulator first showed `explicitDeny` from **AWS Organizations**. The new account type has a
    region guardrail (SCP), and the simulator sends no region unless asked. With `aws:RequestedRegion = eu-west-2`
    everything resolved as designed. The SCP is also a free extra lock: even a compromised role can't create
    resources outside London.
- **Resume after the kill switch:** `scripts/resume_schedules.py`. It only shows the state by default; `--enable`
  re-enables, with your own login, not the CI role.
- **GitHub settings:** the variables `TF_STATE_BUCKET` and `AWS_DEPLOY_ROLE_ARN`, and the secret `ALERT_EMAIL` (set
  by the learner).
- **First CI deploy (PR #1 merge, `941baec`, 2027-01-01):** refused at the OIDC step. This repo sends **immutable
  subjects**, with owner and repo ids: `repo:unky4@10577751/gh-events-platform@1504049542:ref:refs/heads/main`.
  The trust policy expected the name-only form, and its exact match did its job.
  - Fix: trust the id-based subject (`github_subject_repo`). That is stricter: a deleted and re-created repo with the
    same name can't match.
  - Recovered by the rollback path itself: apply bootstrap, then re-run the failed deploy job.
  - Result: task definitions revision 4 on `:941baec…`; the schedules stayed ENABLED (`ignore_changes` held).
- **Reproducible Lambda zip:** CI re-uploaded the unchanged guard Lambda. The laptop SSD reports every file as 777,
  while git and CI use 644, and `archive_file` stores the mode in the zip. So the same code gave two hashes.
  `output_file_mode = "0644"` makes the zip byte-identical everywhere. Afterwards a laptop plan shows no changes
  against what CI deployed.

## How I'd explain this in an interview

"Images are tagged with the commit SHA and Terraform pins that tag, so I always know which code a task ran, and
rollback is applying the previous SHA. Only a merge to `main` deploys: CI assumes an AWS role through OIDC, a
one-hour token that only the `main` branch of my repo can get, so no key is stored anywhere. One catch was my cost
kill switch: it disables the schedules outside Terraform, and an automatic apply would have re-enabled them. So
Terraform ignores the schedules' on/off state, and resuming is a deliberate human step."
