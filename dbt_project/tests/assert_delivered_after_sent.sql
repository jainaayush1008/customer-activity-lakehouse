-- Singular test: returns offending rows. A message cannot be delivered before it was sent.
select message_id, sent_at, delivered_at
from {{ ref('fct_sms_messages') }}
where delivered_at < sent_at
