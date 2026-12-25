-- Grain: account x day. Powers the customer-facing usage / billing dashboard.
select
    f.created_date                                                          as activity_date,
    f.account_id,
    a.account_name,
    a.plan,
    count(*)                                                                as messages_submitted,
    sum(f.segments)                                                         as segments_submitted,
    count_if(f.final_status = 'delivered')                                  as messages_delivered,
    count_if(f.final_status in ('failed', 'undelivered'))                   as messages_failed,
    round(count_if(f.final_status = 'delivered') / count(*), 4)             as delivery_rate,
    round(sum(f.billed_amount_usd), 4)                                      as billed_amount_usd

from {{ ref('fct_sms_messages') }} f
left join {{ ref('dim_accounts') }} a using (account_id)
group by f.created_date, f.account_id, a.account_name, a.plan
