-- Compiled but not materialised (dbt compile). Ad-hoc exploration example.
select destination_country, carrier, messages_submitted, delivery_rate, p95_delivery_latency_s
from {{ ref('mart_carrier_performance') }}
where messages_submitted >= 100
order by delivery_rate asc
limit 10
