select
    campaign_id,
    account_id,
    campaign_name,
    campaign_type,
    campaign_created_date

from {{ ref('stg_sms__campaigns') }}
