-- Grain: day x error_code x carrier. Why are messages failing?
select
    f.created_date                  as activity_date,
    f.error_code,
    e.description                   as error_description,
    e.category                      as error_category,
    e.is_retryable,
    f.carrier,
    count(*)                        as failed_messages

from {{ ref('fct_sms_messages') }} f
join {{ ref('sms_error_codes') }} e using (error_code)
where f.final_status in ('failed', 'undelivered')
group by f.created_date, f.error_code, e.description, e.category, e.is_retryable, f.carrier
