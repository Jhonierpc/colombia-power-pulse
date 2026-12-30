with entities as (
    select
        market_day, ingested_at, metric, entity, unit, endpoint,
        case when endpoint = 'daily' then entry.value end as daily,
        case when endpoint = 'lists' then entry.value -> 'Values' end as attributes,
        case when endpoint = 'hourly' then entry.value -> 'Values' end as hourly
    from {{ source('bronze', 'batch') }}
    cross join lateral json_each(response_json, '$.Items') as item
    cross join lateral json_each(coalesce(
        item.value -> 'HourlyEntities',
        item.value -> 'DailyEntities',
        item.value -> 'ListEntities'
    )) as entry
),
measurements as (
    select
        market_day, ingested_at, metric, entity, unit, endpoint,
        case when endpoint = 'hourly' then hourly ->> 'code'
             when entity = 'Sistema' then entity
             else daily ->> 'Name' end as entity_id,
        hour_id::smallint as hour_id,
        case when endpoint = 'hourly'
             then hourly ->> ('Hour' || lpad(hour_id::varchar, 2, '0'))
             else daily ->> 'Value' end as raw_value
    from entities
    cross join range(1, 25) as hours(hour_id)
    where endpoint = 'hourly' or (endpoint = 'daily' and hour_id = 1)
),
catalog as (
    select
        market_day, ingested_at, metric, entity, unit,
        attributes ->> 'Code' as entity_id,
        attributes ->> 'Name' as name,
        upper(trim(attributes ->> 'Type')) as technology,
        attributes ->> 'HydroRegion' as hydro_region,
        attributes as details
    from entities
    where endpoint = 'lists'
    qualify row_number() over (
        partition by market_day, ingested_at, attributes ->> 'Code'
        order by attributes ->> 'Name', attributes::varchar
    ) = 1
)
select
    market_day, ingested_at, metric, entity, unit, entity_id,
    case when endpoint = 'hourly' then hour_id end as hour_id,
    case when endpoint = 'hourly'
         then market_day + (hour_id - 1) * interval '1 hour' end as market_hour,
    cast(nullif(raw_value, '') as decimal(24, 8))
        * case when unit = '%' then 100 else 1 end as value,
    null::varchar as name, null::varchar as technology,
    null::varchar as hydro_region, null::varchar as details
from measurements
union all
select market_day, ingested_at, metric, entity, unit, entity_id,
    null, null, null, name, technology, hydro_region, details::varchar
from catalog
