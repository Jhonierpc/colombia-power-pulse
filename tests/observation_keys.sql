select metric, entity, market_day, entity_id, hour_id, ingested_at
from {{ ref('observations') }}
group by all
having count(*) > 1
