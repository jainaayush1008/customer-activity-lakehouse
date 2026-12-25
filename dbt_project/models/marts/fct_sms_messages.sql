{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='message_id',
        partition_by=['created_date'],
        on_schema_change='append_new_columns'
    )
}}

-- Grain: 1 row per message. Incremental + MERGE: each run re-processes the last N days
-- (var incremental_lookback_days) because delivery events arrive after the message is created.

with messages as (

    select * from {{ ref('stg_sms__messages') }}
    {% if is_incremental() %}
    where created_date >= date_sub(
        (select max(created_date) from {{ this }}),
        {{ var('incremental_lookback_days') }}
    )
    {% endif %}

),

delivery as (

    select * from {{ ref('int_sms__message_delivery') }}

)

select
    m.message_id,
    m.account_id,
    m.campaign_id,
    m.created_at,
    m.created_date,
    m.destination_country,
    m.carrier,
    m.message_type,
    m.encoding,
    m.calculated_segments                                           as segments,
    m.price_per_segment_usd,

    coalesce(d.final_status, 'queued')                              as final_status,
    coalesce(d.final_status = 'delivered', false)                   as is_delivered,
    d.error_code,
    d.queued_at,
    d.sent_at,
    d.delivered_at,
    unix_timestamp(d.delivered_at) - unix_timestamp(d.sent_at)      as delivery_latency_seconds,

    -- carriers bill for anything handed to them (sent / delivered / undelivered); not for pre-send failures
    case when coalesce(d.final_status, 'queued') in ('sent', 'delivered', 'undelivered')
         then m.calculated_segments * m.price_per_segment_usd
         else 0 end                                                 as billed_amount_usd,

    current_timestamp()                                             as _dbt_loaded_at

from messages m
left join delivery d using (message_id)
