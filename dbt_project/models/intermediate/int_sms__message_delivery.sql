-- Grain: 1 row per message_id. Collapses the event stream into one lifecycle record.
-- Final status uses precedence (delivered > undelivered > failed > sent > queued) so that
-- out-of-order / late events cannot regress a message to an earlier state.
select
    message_id,
    min(case when event_type = 'queued'    then event_ts end)                          as queued_at,
    min(case when event_type = 'sent'      then event_ts end)                          as sent_at,
    min(case when event_type = 'delivered' then event_ts end)                          as delivered_at,
    min(case when event_type in ('failed', 'undelivered') then event_ts end)           as failed_at,
    max(error_code)                                                                    as error_code,
    count(*)                                                                           as event_count,
    case
        when count_if(event_type = 'delivered')   > 0 then 'delivered'
        when count_if(event_type = 'undelivered') > 0 then 'undelivered'
        when count_if(event_type = 'failed')      > 0 then 'failed'
        when count_if(event_type = 'sent')        > 0 then 'sent'
        else 'queued'
    end                                                                                as final_status

from {{ ref('stg_sms__delivery_events') }}
group by message_id
