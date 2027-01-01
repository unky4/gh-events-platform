# 0034. Infrastructure as code on AWS: the same three stacks, remote state in S3 with native locking

- **Status:** Accepted
- **Date:** 2026-12-29
- **Module:** 7
- **Supersedes:** [0028](0028-terraform-layout-and-state.md). The layout and its reasoning are unchanged (bootstrap /
  data / platform; stateful vs stateless); the backend and the contents of each stack are new.

## Context

- Same as ADR-0028:
  - no resource created by hand;
  - the done test is `destroy` + `apply` of the platform;
  - state must be remote, locked and versioned;
  - bootstrap is a chicken-and-egg problem;
  - stateful resources are protected.
- **On AWS the backend is an S3 bucket.** Since Terraform 1.10, the S3 backend **locks with a lock file in the same
  bucket** (`use_lockfile = true`). The DynamoDB lock table that most tutorials still show is deprecated and no
  longer needed.
- **What's stateful on AWS:** the data bucket and the Glue databases and tables. Glue holds the pointers to each
  table's current metadata; losing them means re-registering every table.
- **Credentials:** Terraform runs with the learner's short-lived `aws login` credentials. If the AWS provider version
  can't read those yet, they're exported for the run (`aws configure export-credentials`), never saved to a file.

## Decision

Terraform with the `hashicorp/aws` provider, three stacks:

```
infra/
  bootstrap/   # state bucket (versioned, Block Public Access, encrypted); $10 budget + SNS alert topic + email
               # subscription (ADR-0033); local state; applied once
  data/        # data bucket (versioning, lifecycle, bucket policy for write-once raw); Glue databases;
               # prevent_destroy
  platform/    # IAM roles, ECS cluster + task definitions, EventBridge schedules, network (default VPC lookup,
               # security group, S3 gateway endpoint), CloudWatch log groups + alarm, kill-switch and sweeper Lambdas
  modules/     # only if a block repeats (e.g. one scheduled task)
```

- **The budget is in bootstrap**, so it exists before any other resource: the "guardrail before first use" rule
  holds by construction.
- **Remote state** for `data` and `platform`: the S3 backend with `use_lockfile = true`, one state key per stack,
  versioning on the state bucket.
- `platform` reads `data`'s outputs through `terraform_remote_state` (bucket name, Glue database names). No hard-coded IDs.
- **Glue tables are created by our code** (`create_tables`, dbt), not by Terraform. Terraform owns only the databases.
  Otherwise two tools would fight over each table's metadata pointer.
- `prevent_destroy` on the data bucket and the Glue databases.
- Terraform and provider versions pinned; `.terraform.lock.hcl` committed; no `*.tfstate` and no personal
  `*.tfvars` committed (`terraform.tfvars.example` instead, e.g. the alert email).
- **Done test:** `terraform destroy` + `apply` on `platform` → the jobs run again and produce the same results; data
  and catalog untouched.

## Consequences

- **What becomes easier:** the same rebuildable platform as 0028; locking without an extra table.
- **What becomes harder:** apply order (bootstrap → data → platform). The budget's email subscription must be
  confirmed by clicking a link once.
- **Risks we accept:**
  - Bootstrap's local state can be lost. Recovery: `terraform import` of a handful of resources.
  - The state holds resource IDs and the alert email, but no secrets (no keys exist, ADR-0032). The bucket is
    private and encrypted.
- **When we would revisit this:** several environments; CI applies in Module 8 (plan on PR, apply on merge,
  GitHub OIDC role).

## How I'd explain this in an interview

"Three Terraform stacks: bootstrap creates the state bucket and the budget alerts, so cost guardrails exist before
anything else; a protected data layer holds S3 and the Glue databases; and a stateless platform layer holds compute,
IAM, schedules and alarms, which I can destroy and recreate at will. State is in S3 with Terraform's native lock
file, so there's no DynamoDB table to manage."
