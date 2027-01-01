{{ config(enabled=var('fixture', false), tags=['fixture']) }}
-- Horizon = 2026-02-10 (last issue event). Published: 2024-03 and 2025-12. Right-censored: 2026-01 (needs data to
-- 2026-03-02). December: two issues, one unanswered → lower median = the answered one (20 min).
with actual as (
    select cast(repo_id as bigint) as repo_id, month, cast(n_issues_opened as bigint) as n,
           cast(n_answered_any as bigint) as n_any, cast(n_answered_human as bigint) as n_human,
           round(median_hours_any, 4) as med_any, round(median_hours_human, 4) as med_human
    from {{ ref('mart_q2_issue_response_monthly') }}
),
expected as (
    select repo_id, month, n, n_any, n_human, round(med_any, 4), round(med_human, 4) from values
        (9001, date'2024-03-01', 1, 1, 1, 1 / 60.0, 25 / 60.0),
        (9001, date'2025-12-01', 2, 1, 1, 20 / 60.0, 20 / 60.0)
        as t(repo_id, month, n, n_any, n_human, med_any, med_human)
)
(select 'unexpected' as problem, * from actual except select 'unexpected', * from expected)
union all
(select 'missing', * from expected except select 'missing', * from actual)
