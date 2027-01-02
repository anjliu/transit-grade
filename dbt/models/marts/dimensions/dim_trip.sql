-- One row per archived GTFS trip. Validity windows let facts resolve trip_id as of
-- the report's Toronto date, because trip IDs change between schedule versions.
with trips as (
    select
        t.gtfs_feed,
        t.gtfs_sha,
        t.trip_id,
        t.route_id,
        t.service_id,
        t.trip_headsign,
        t.direction_id,
        t.block_id,
        t.shape_id,
        v.valid_from,
        v.valid_to,
        case
            when t.gtfs_feed = 'surface' then 'surface'
            when r.route_type = 1 then 'subway'
            else 'surface'
        end as mode
    from {{ ref('stg_gtfs_trips') }} as t
    inner join {{ ref('stg_gtfs_versions') }} as v using (gtfs_feed, gtfs_sha)
    left join {{ ref('stg_gtfs_routes') }} as r
        on t.gtfs_feed = r.gtfs_feed
        and t.gtfs_sha = r.gtfs_sha
        and t.route_id = r.route_id
    where t.gtfs_feed = 'surface' or r.route_type = 1
)

select
    {{ unknown_key() }} as trip_key,
    {{ unknown_key() }} as route_key,
    {{ unknown_key() }} as direction_key,
    'unknown' as gtfs_feed,
    'unknown' as gtfs_sha,
    'unknown' as trip_id,
    'unknown' as route_id,
    null::varchar as service_id,
    'Unknown' as trip_headsign,
    null::integer as direction_id,
    null::varchar as block_id,
    null::varchar as shape_id,
    null::date as valid_from,
    null::date as valid_to,
    'unknown' as mode

union all

select
    {{ surrogate_key(['t.gtfs_feed', 't.gtfs_sha', 't.trip_id']) }} as trip_key,
    coalesce(rt.route_key, {{ unknown_key() }}) as route_key,
    coalesce(d.direction_key, {{ unknown_key() }}) as direction_key,
    t.gtfs_feed,
    t.gtfs_sha,
    t.trip_id,
    t.route_id,
    t.service_id,
    t.trip_headsign,
    t.direction_id,
    t.block_id,
    t.shape_id,
    t.valid_from,
    t.valid_to,
    t.mode
from trips as t
left join {{ ref('dim_route') }} as rt
    on rt.mode = t.mode and rt.route_id = t.route_id
left join {{ ref('dim_direction') }} as d
    on d.direction_id = t.direction_id
