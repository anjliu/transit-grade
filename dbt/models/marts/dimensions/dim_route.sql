-- Type 1 route dimension. Surface route 1 and subway route 1 stay distinct.
-- Observed realtime or alert route IDs that are missing from the latest GTFS are kept
-- so facts can still resolve a foreign key.
{{ config(unique_key='route_key') }}

with latest as (
    select
        case when r.gtfs_feed = 'surface' then 'surface' else 'subway' end as mode,
        r.route_id,
        r.route_short_name,
        r.route_long_name,
        r.route_type,
        r.route_color,
        v.archived_at
    from {{ ref('stg_gtfs_routes') }} as r
    inner join {{ ref('stg_gtfs_versions') }} as v using (gtfs_feed, gtfs_sha)
    where r.gtfs_feed = 'surface' or r.route_type = 1
    qualify row_number() over (
        partition by r.gtfs_feed, r.route_id
        order by v.archived_at desc
    ) = 1
),

observed as (
    select distinct 'surface' as mode, route_id
    from {{ ref('stg_vehicle_positions') }}
    where route_id is not null and route_id <> ''

    union

    select distinct
        case
            when exists (
                select 1 from latest as l
                where l.mode = 'surface' and l.route_id = alert_route.route_id
            ) then 'surface'
            when exists (
                select 1 from latest as l
                where l.mode = 'subway' and l.route_id = alert_route.route_id
            ) then 'subway'
            else 'surface'
        end as mode,
        alert_route.route_id
    from (
        select distinct unnest(route_ids) as route_id
        from {{ ref('stg_alerts') }}
    ) as alert_route
    where alert_route.route_id is not null and alert_route.route_id <> ''
),

combined as (
    select
        coalesce(l.mode, o.mode) as mode,
        coalesce(l.route_id, o.route_id) as route_id,
        l.route_short_name,
        l.route_long_name,
        l.route_type,
        l.route_color,
        l.archived_at
    from latest as l
    full outer join observed as o
        on l.mode = o.mode and l.route_id = o.route_id
)

select
    {{ unknown_key() }} as route_key,
    {{ unknown_key() }} as mode_key,
    {{ unknown_key() }} as route_type_key,
    'unknown' as mode,
    'unknown' as route_id,
    'Unknown' as route_short_name,
    'Unknown' as route_long_name,
    null::integer as route_type,
    null::varchar as route_color,
    null::timestamptz as archived_at

union all

select
    {{ surrogate_key(['c.mode', 'c.route_id']) }} as route_key,
    m.mode_key,
    coalesce(rt.route_type_key, {{ unknown_key() }}) as route_type_key,
    c.mode,
    c.route_id,
    c.route_short_name,
    c.route_long_name,
    c.route_type,
    c.route_color,
    c.archived_at
from combined as c
inner join {{ ref('dim_mode') }} as m on m.mode = c.mode
left join {{ ref('dim_route_type') }} as rt on rt.route_type = c.route_type
