-- Grain: 1 row per account (current state), sourced from the SCD2 snapshot.
-- For history ("which plan was the account on in March?") query snap_accounts directly.
select
    account_id,
    account_name,
    industry,
    home_country,
    plan,
    status,
    account_created_date,
    dbt_valid_from  as current_version_since

from {{ ref('snap_accounts') }}
where dbt_valid_to is null
