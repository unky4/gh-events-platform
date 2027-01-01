# 0028. Infrastructure as code: Terraform in three stacks (bootstrap, data, platform), remote state in Azure

- **Status:** Superseded by [0034](0034-terraform-on-aws.md) (Azure sign-up failed; moved to AWS)
- **Date:** 2026-12-29
- **Module:** 7

## Context

- Red line: no resource created by hand. Module 7 is done when `terraform destroy` + `apply` recreates the platform.
- **Terraform state** maps the code to real resources. Lose it, and Terraform no longer knows what it owns; two
  concurrent applies can corrupt it. The standard fix is a **remote backend** with locking. On Azure: a blob in a
  storage account, locked with a blob lease, versioned for history, with Entra ID login instead of keys.
- **Bootstrap chicken-and-egg:** the state's storage account must exist before Terraform can use it.
- Some resources are **stateful**: the raw month, the lake files, and the catalog database that says which Iceberg
  files make up each table. Destroying them means re-ingesting and rebuilding (hours).
- One cloud environment. The learner's PC is "dev" (ADR-0001: only configuration differs).

## Options considered

### Option A — One stack, everything destroyable
- Pros: simplest; destroy + apply proves a full rebuild.
- Cons: every destroy throws away the cloud raw copy and the catalog. Re-upload and rebuild take hours.

### Option B — Stateful and stateless layers
- How it works: **bootstrap** (state account) → **data** (data storage account, catalog database; `prevent_destroy`)
  → **platform** (identities, role assignments, Container Apps environment and jobs, Log Analytics, alerts, action
  group, budget, kill switch).
- Pros: the platform can be destroyed and recreated freely without touching data. This is the usual split in industry.
- Cons: one more stack. The platform must reference the data layer's outputs. A full data-layer rebuild is a
  deliberate, rarer exercise.

## Decision

**B.** Terraform (not OpenTofu: it's the name in job ads, and the code is the same for us), with the `azurerm` provider.

```
infra/
  bootstrap/   # state storage account + container; local state; applied once
  data/        # data storage account (containers, soft delete/versioning, lifecycle), catalog database
  platform/    # identities + roles, Container Apps env + jobs, Log Analytics (daily cap), monitoring, budget, kill switch
  modules/     # only if a block repeats (e.g. one container job)
```

- **Remote state** for `data` and `platform`: the `azurerm` backend with `use_azuread_auth = true` (no access keys);
  blob versioning on the state container; one state file per stack.
- **Bootstrap** keeps its tiny state locally (no secrets in it: one account and one container) and is applied once.
- `platform` reads `data` through a `terraform_remote_state` data source (account name, database server, container
  names). There are no hard-coded IDs.
- `prevent_destroy` on the data account and the catalog database. Destroying them takes a deliberate code change.
- Provider and Terraform versions pinned; `.terraform.lock.hcl` committed; no `*.tfstate` or `*.tfvars` with
  personal values committed (`.tfvars.example` instead).
- **Done test:** `terraform destroy` + `apply` on `platform` → the jobs run again and produce the same results;
  the data and the catalog are untouched.

## Consequences

- **What becomes easier:** the platform can be rebuilt at any time, safely. Data has an explicit, protected lifecycle.
- **What becomes harder:** apply order (bootstrap → data → platform); changes that cross layers need two applies.
- **Risks we accept:**
  - Bootstrap's local state can be lost. Recovery: `terraform import` of two resources.
  - The state contains resource IDs, not secrets (no keys exist, ADR-0026). It's still private, in a private container.
- **When we would revisit this:** several environments (then a stack per environment or a workspace); CI applies in
  Module 8 (plan on PR, apply on merge, OIDC identity).

## How I'd explain this in an interview

Everything in the cloud is Terraform, in three stacks: a bootstrap for the remote state, a protected data layer, and
a stateless platform layer. I can destroy and recreate all the compute, identities and alerts at will, while raw data
and the catalog are guarded by `prevent_destroy`. State is remote, locked and versioned, with no keys anywhere.
