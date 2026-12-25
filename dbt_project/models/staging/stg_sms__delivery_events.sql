-- Grain: 1 row per event_id (duplicate event deliveries removed).
with source as (

    select * from {{ source('sms', 'raw_sms_delivery_events') }}
    where event_id is not null and message_id is not null

),

deduped as (

    select
        *,
        row_number() over (partition by event_id order by _ingested_at desc) as _rn
    from source

)

select
    event_id,
    message_id,
    lower(event_type)              as event_type,
    cast(event_ts as timestamp)    as event_ts,
    nullif(error_code, '')         as error_code,
    carrier,
    _ingested_at

from deduped
where _rn = 1
