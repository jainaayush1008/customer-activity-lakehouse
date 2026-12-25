-- Grain: campaign. Direct-API traffic (no campaign) is excluded.
select
    c.campaign_id,
    c.campaign_name,
    c.campaign_type,
    c.account_id,
    count(*)                                                        as messages_submitted,
    count_if(f.final_status = 'delivered')                          as messages_delivered,
    round(count_if(f.final_status = 'delivered') / count(*), 4)     as delivery_rate,
    sum(f.segments)                                                 as total_segments,
    round(sum(f.billed_amount_usd), 4)                              as billed_amount_usd,
    min(f.created_date)                                             as first_send_date,
    max(f.created_date)                                             as last_send_date

from {{ ref('fct_sms_messages') }} f
join {{ ref('dim_campaigns') }} c using (campaign_id)
group by c.campaign_id, c.campaign_name, c.campaign_type, c.account_id
