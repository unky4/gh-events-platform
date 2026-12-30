{{ config(materialized=('ephemeral' if target.name == 'cloud' else 'view')) }}  {# ADR-0029/0030: no views in the cloud catalog #}
-- Transaction fact, one row per event (ADR-0016): a view, because silver `events` already has this grain.
select event_id, event_type, created_at, day, actor_id, repo_id, org_id, is_public
from {{ ref('stg_events') }}
