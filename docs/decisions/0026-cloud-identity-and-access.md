# 0026. Cloud identity and access: one managed identity per job, least-privilege scopes, recoverable raw

- **Status:** Superseded by [0032](0032-cloud-identity-iam.md) (Azure sign-up failed; moved to AWS)
- **Date:** 2026-12-29
- **Module:** 7

## Context

- Red lines: no long-lived keys or committed credentials; no public containers.
- **Azure building blocks:**
  - **Managed identity:** an identity Azure gives a resource, with no secret to store; Azure hands it short-lived tokens.
  - **RBAC role assignment:** *identity + role + scope*. A narrow scope (one container) is what makes it least privilege.
  - **OIDC federation** lets GitHub Actions log in without stored secrets (Module 8).
- Raw is the immutable source of truth. ADR-0002 already writes once to the final key and refuses overwrites,
  which maps to a conditional upload (`If-None-Match: *`) on ADLS. But Azure's "Storage Blob Data Contributor"
  role also allows **delete**, so a bug in the ingest job could still delete raw.
- The manifest changes on every run (ADR-0003), so it can't live under the same protection as raw.

## Options considered (raw deletion)

### Option A — Roles only (+ ADR-0002 write-once)
- Pros: simplest. Cons: an ingest bug can delete raw, and nothing can be recovered.

### Option B — A + blob soft delete and versioning (14 days)
- Pros: deletes and overwrites by anyone are recoverable for 14 days, automatically; no change to the write path.
- Cons: it **recovers** rather than prevents. Deleted versions cost storage until purged (cents at our size).

### Option C — B + a container immutability policy (WORM: write once, read many)
- Pros: no identity can delete or overwrite raw blobs during retention.
- Cons: a **locked** policy makes `terraform destroy` of the account impossible. An unlocked one stops bugs but not
  an admin. Another moving part.

## Decision

**Raw: B.** Roles, write-once uploads, and **soft delete + versioning for 14 days** on the data account.

**Identities** (user-assigned managed identities, created by Terraform):

| Identity | Role → scope | Cannot |
|---|---|---|
| `id-ingest` (`raw-hourly`) | Storage Blob Data Contributor → `raw`, `manifest` containers | Touch `lake`, `serving` or the catalog |
| `id-transform` (`lake-daily`) | Blob Data Reader → `raw`, `manifest`; Blob Data Contributor → `lake`, `serving`; catalog database user with table read/write and create (Entra login) | Write `raw` |
| `id-killswitch` (cost automation, ADR-0027) | A custom role: stop and disable the Container Apps jobs, update the database's free-limit behaviour | Read any data |
| The learner (human) | Owner on the subscription: Terraform apply, break-glass access | — |
| Dashboard (Module 10) | Read only `serving` (decided in Module 10) | Everything else |

- **No keys anywhere:** storage account shared-key access is **disabled** and SQL password logins are **disabled**
  (Entra ID only). Jobs get tokens from their managed identity.
- **No public access:** blob public access is disabled on every account. Jobs need no inbound access.
- **Images:** public GitHub Container Registry images with no secrets inside, so the cloud needs no registry password.
- **CI (Module 8):** GitHub Actions → Azure through OIDC federation, no stored secrets. Until then Terraform is applied
  from the learner's machine with `az login`.

## Consequences

- **What becomes easier:** a leaked job can only do its own job. There is no secret to rotate or leak.
- **What becomes harder:** each new job needs its own identity and role assignments in Terraform. Debugging
  "403 Forbidden" means checking scopes. A new role assignment can take a few minutes to take effect.
- **Risks we accept:**
  - The ingest identity *can* delete raw. We'd recover from soft delete within 14 days. We'd notice through the
    nightly reconciliation (ADR-0022: a raw hour with a manifest record but no file).
  - The human Owner can delete anything: that's break-glass access, protected by MFA on the account.
- **When we would revisit this:** several teams or writers, or a compliance requirement → container immutability
  (Option C) on `raw`.

## How I'd explain this in an interview

"Every job has its own managed identity, scoped to exactly the containers it needs, so there are no keys anywhere:
shared-key and SQL password logins are switched off. Raw data is write-once in code, and soft delete plus versioning
make any delete recoverable for 14 days. With more teams I'd add an immutability policy."
