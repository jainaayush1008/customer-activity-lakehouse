-- Grain: 1 row per account = its latest daily snapshot.
with ranked as (

    select
        *,
        row_number() over (
            partition by account_id
            order by cast(snapshot_date as date) desc, _ingested_at desc
        ) as _rn
    from {{ source('sms', 'raw_sms_accounts') }}
    where account_id is not null

)

select
    account_id,
    account_name,
    lower(industry)                 as industry,
    upper(home_country)             as home_country,
    lower(plan)                     as plan,
    lower(status)                   as status,
    cast(created_at as date)        as account_created_date,
    cast(snapshot_date as date)     as snapshot_date

from ranked
where _rn = 1
