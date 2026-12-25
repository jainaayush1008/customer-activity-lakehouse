-- Grain: 1 row per message_id. Cleans types, de-duplicates re-delivered records, masks PII.
with source as (

    select * from {{ source('sms', 'raw_sms_messages') }}
    where message_id is not null

),

deduped as (

    select
        *,
        row_number() over (partition by message_id order by _ingested_at desc) as _rn
    from source

)

select
    message_id,
    account_id,
    nullif(campaign_id, '')                              as campaign_id,
    sender_id,
    sha2(to_number, 256)                                 as recipient_hash,
    {{ mask_phone('to_number') }}                        as recipient_masked,
    body                                                 as message_body,
    char_length(body)                                    as body_length,
    {{ sms_encoding('body') }}                           as encoding,
    cast(segments as int)                                as reported_segments,
    {{ sms_segments('body') }}                           as calculated_segments,
    upper(destination_country)                           as destination_country,
    carrier,
    lower(message_type)                                  as message_type,
    cast(price_per_segment_usd as decimal(10, 5))        as price_per_segment_usd,
    cast(created_at as timestamp)                        as created_at,
    cast(cast(created_at as timestamp) as date)          as created_date,
    _ingested_at

from deduped
where _rn = 1
