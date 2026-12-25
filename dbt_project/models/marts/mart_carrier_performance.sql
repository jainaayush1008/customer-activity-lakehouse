-- Grain: country x carrier. Use to spot under-performing carrier routes.
select
    f.destination_country,
    p.country_name,
    p.region,
    f.carrier,
    count(*)                                                                as messages_submitted,
    round(count_if(f.final_status = 'delivered') / count(*), 4)             as delivery_rate,
    round(count_if(f.final_status = 'undelivered') / count(*), 4)           as undelivered_rate,
    round(count_if(f.final_status = 'failed') / count(*), 4)                as failed_rate,
    round(avg(f.delivery_latency_seconds), 2)                               as avg_delivery_latency_s,
    percentile_approx(f.delivery_latency_seconds, 0.95)                     as p95_delivery_latency_s

from {{ ref('fct_sms_messages') }} f
left join {{ ref('country_pricing') }} p on f.destination_country = p.country_code
group by f.destination_country, p.country_name, p.region, f.carrier
