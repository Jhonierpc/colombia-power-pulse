with days as (
    select
        market_day,
        ingested_at,
        json_extract_string(request_json, '$.MetricId') as metric,
        json_extract_string(request_json, '$.Entity') as entity,
        json_extract(response_json, '$.Items[0].HourlyEntities[0].Values') as prices
    from {{ source('bronze', 'prices') }}
),
hourly as (
    select
        market_day + (hour_id - 1) * interval '1 hour' as market_hour,
        entity,
        metric,
        cast(json_extract_string(prices, 'Hour' || lpad(hour_id::varchar, 2, '0'))
            as decimal(18, 5)) as value,
        'COP/kWh' as unit,
        ingested_at
    from days
    cross join range(1, 25) as hours(hour_id)
),
versions as (
    select *,
        lag(value) over (
            partition by market_hour, entity, metric order by ingested_at
        ) as previous_value
    from hourly
)
select
    concat_ws('|', market_hour, entity, metric, epoch_us(ingested_at)) as version_key,
    market_hour, entity, metric, value, unit, ingested_at
from versions
where previous_value is distinct from value or value is null
