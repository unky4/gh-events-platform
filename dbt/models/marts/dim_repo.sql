-- SCD Type 2: one row per name version of a repo, plus its current name on every row (ADR-0016).
-- Join facts with: f.repo_id = d.repo_id and f.created_at >= d.valid_from and (f.created_at < d.valid_to or d.valid_to is null)
{{ scd2_from_daily_names(ref('int_repo_name_days'), 'repo_id', 'repo_name') }}
