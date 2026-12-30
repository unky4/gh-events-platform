# 0032. Cloud identity and access: one IAM role per job, least privilege by action and prefix, recoverable raw

- **Status:** Accepted
- **Date:** 2026-12-29
- **Module:** 7
- **Supersedes:** [0026](0026-cloud-identity-and-access.md). Same principles (one identity per job, no keys,
  recoverable raw); this is the AWS mapping.

## Context

- Red lines: no long-lived keys or committed credentials; nothing public.
- **AWS building blocks:**
  - **IAM role:** an identity with no password or key. A Fargate task *assumes* its **task role** and gets
    short-lived credentials automatically. The **task execution role** is separate: ECS uses it to write logs and
    pull images.
  - **IAM policy:** *actions + resources (+ conditions)*.
    - Unlike Azure's built-in roles, the **actions are fine-grained**: a role can be allowed to put objects but
      not delete them.
    - A resource can be an S3 **prefix** (`arn:aws:s3:::bucket/raw/*`).
  - **Bucket versioning:** an overwrite or delete keeps the previous version, so it can be recovered. A lifecycle
    rule purges old versions, the AWS equivalent of soft delete.
  - **Conditional writes:** `PutObject` with `If-None-Match: *` fails if the key exists. That matches ADR-0002's
    write-once raw.
  - **OIDC federation:** lets GitHub Actions assume a role without stored secrets (Module 8).
- **The human login:** the new account type has no root user. The learner signs in with an AWS Builder ID (MFA on)
  and is an administrator of the project. The CLI gets short-lived credentials from `aws login`.
- **To verify in bootstrap:** the new account type manages some policies itself ("code in a project can reach
  resources in the same project"). We must confirm that our own narrow roles can be created and are enforced.
  If not, we turn on the account's advanced features first.

## Options considered (raw deletion)

Same options as ADR-0026: (A) roles only, (B) roles + versioning, (C) B + Object Lock (WORM). On AWS, (A) is
already stronger than on Azure, because the ingest role can simply **not have** `s3:DeleteObject`.

## Decision

**Raw: B**, with fine-grained actions: no job role can delete under `raw/`. Versioning is on for the data bucket,
and noncurrent versions expire after **14 days**.

**Roles** (created by Terraform):

| Role | Allowed | Not allowed |
|---|---|---|
| `gh-ingest` (task role, `raw-hourly`) | `s3:PutObject`, `s3:GetObject` on `raw/*`; read/write `manifest/*`; `s3:ListBucket` on those prefixes | Delete raw; anything under `lakehouse/`, `serving/`; any Glue call |
| `gh-transform` (task role, `lake-daily`) | Read `raw/*`, `manifest/*`; read/write/delete `lakehouse/*`, `serving/*`; Glue catalog read/write limited to our databases (`bronze`, `silver`, `gold`, …) | Write raw |
| `gh-task-execution` (both tasks) | Write to their CloudWatch log groups | Data access |
| `gh-killswitch` (Lambda, ADR-0033 and the timeout sweeper) | Disable our EventBridge schedules; list and stop tasks in our ECS cluster | Read any data |
| The learner (human) | Project administrator: Terraform apply, break-glass | — |
| Dashboard (Module 10) | Read `serving/*` only (decided in Module 10) | Everything else |

- **Write-once enforced twice:** in code (`If-None-Match: *`), and by a **bucket policy that refuses a `PutObject`
  on `raw/*` without that condition**, so a bug can't overwrite raw either.
- **No keys anywhere:** no IAM users and no access keys. Jobs use their task roles; the human uses `aws login`.
- **Nothing public:** Block Public Access is on for the account and both buckets. Tasks have no inbound rules
  (ADR-0031). Images are public on GHCR with no secrets, so no registry credentials are needed.
- **CI (Module 8):** GitHub Actions → an IAM role through OIDC.

## Consequences

- **What becomes easier:** a leaked job role can only do its own job, and even the ingest job can't delete or
  overwrite raw. Nothing to rotate.
- **What becomes harder:** IAM policies are verbose. An "AccessDenied" means reading the policy against the exact
  action and ARN.
- **Risks we accept:**
  - The transform role can delete lake files: that's needed for compaction and snapshot expiry. The lake can be
    rebuilt from raw, and versioning keeps deleted files for 14 days.
  - The human administrator can delete anything: break-glass access, protected by MFA.
- **When we would revisit this:** several teams or writers, or compliance → S3 Object Lock on `raw/` (Option C);
  if the new account type turns out to prevent custom roles.

## How I'd explain this in an interview

"Each job has its own IAM role, scoped by action and S3 prefix. The ingest role can write raw files but has no
delete permission, and a bucket policy rejects any raw write that isn't conditional on the key not existing, so
raw is write-once even if the code has a bug. There are no access keys anywhere: tasks use roles, and I use
short-lived CLI logins."
