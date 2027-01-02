-- GTFS route_type codes used by TTC, plus any extra codes that appear in the schedules.
{{ config(unique_key='route_type_key') }}

with observed as (
    select distinct route_type
    from {{ ref('stg_gtfs_routes') }}
    where route_type is not null
),

named as (
    select
        route_type as route_type_key,
        route_type,
        case route_type
            when 0 then 'Tram, streetcar, or light rail'
            when 1 then 'Subway or metro'
            when 2 then 'Rail'
            when 3 then 'Bus'
            when 4 then 'Ferry'
            else 'Other'
        end as route_type_name
    from observed
)

select
    {{ unknown_key() }} as route_type_key,
    null::integer as route_type,
    'Unknown' as route_type_name

union all

select route_type_key, route_type, route_type_name
from named
