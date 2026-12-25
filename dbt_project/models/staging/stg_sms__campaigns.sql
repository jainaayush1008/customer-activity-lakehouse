-- Grain: 1 row per campaign = its latest daily snapshot.
with ranked as (

    select
        *,
        row_number() over (
            partition by campaign_id
            order by cast(snapshot_date as date) desc, _ingested_at desc
        ) as _rn
    from {{ source('sms', 'raw_sms_campaigns') }}
    where campaign_id is not null

)

select
    campaign_id,
    account_id,
    campaign_name,
    lower(campaign_type)            as campaign_type,
    cast(created_at as date)        as campaign_created_date

from ranked
where _rn = 1
