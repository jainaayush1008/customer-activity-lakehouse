{{ config(severity='warn') }}
-- Reconciliation: our recomputed segment count should equal what the SMS platform reported.
select message_id, reported_segments, calculated_segments
from {{ ref('stg_sms__messages') }}
where reported_segments != calculated_segments
