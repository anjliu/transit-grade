-- Type 1 stop dimension. One row per realtime stop ID, with the merged GTFS ID as the
-- shared public key. Parent stations snowflake back to this same table.
{{ config(unique_key='stop_key') }}

with latest as (
    select s.*, v.archived_at as version_archived_at
    from {{ ref('stg_gtfs_stops') }} as s
    inner join {{ ref('stg_gtfs_versions') }} as v using (gtfs_feed, gtfs_sha)
    qualify row_number() over (
        partition by s.gtfs_feed, s.stop_id
        order by v.archived_at desc
    ) = 1
),

merged as (select * from latest where gtfs_feed = 'merged'),

surface as (select * from latest where gtfs_feed = 'surface'),

gtfs_stops as (
    select
        'surface' as mode,
        s.stop_id,
        coalesce(m.stop_id, 'surface:' || s.stop_id) as canonical_stop_id,
        m.stop_id is not null as has_merged_match,
        s.stop_code,
        s.stop_name,
        s.stop_lat,
        s.stop_lon,
        coalesce(s.location_type, 0) as location_type,
        coalesce(s.parent_station, m.parent_station) as parent_station,
        s.version_archived_at as archived_at
    from surface as s
    left join merged as m on s.stop_code = m.stop_id

    union all

    select
        'subway',
        stop_id,
        stop_id,
        true,
        stop_code,
        stop_name,
        stop_lat,
        stop_lon,
        coalesce(location_type, 0),
        parent_station,
        version_archived_at
    from merged
),

observed as (
    select distinct stop_id
    from {{ ref('stg_vehicle_positions') }}
    where stop_id is not null and stop_id <> ''

    union

    select distinct unnest(stop_ids) as stop_id
    from {{ ref('stg_alerts') }}
),

missing as (
    select
        case
            when exists (
                select 1 from gtfs_stops as g
                where g.mode = 'surface' and g.stop_id = o.stop_id
            ) then 'surface'
            when exists (
                select 1 from gtfs_stops as g
                where g.mode = 'subway' and g.stop_id = o.stop_id
            ) then 'subway'
            else 'surface'
        end as mode,
        o.stop_id
    from observed as o
    where o.stop_id is not null
        and o.stop_id <> ''
        and not exists (
            select 1 from gtfs_stops as g
            where g.stop_id = o.stop_id
        )
),

combined as (
    select * from gtfs_stops

    union all

    select
        mode,
        stop_id,
        case when mode = 'surface' then 'surface:' || stop_id else stop_id end,
        false,
        null,
        null,
        null,
        null,
        0,
        null,
        null::timestamptz
    from missing
),

keyed as (
    select
        {{ surrogate_key(['c.mode', 'c.stop_id']) }} as stop_key,
        m.mode_key,
        coalesce(lt.location_type_key, {{ unknown_key() }}) as location_type_key,
        c.mode,
        c.stop_id,
        c.canonical_stop_id,
        c.has_merged_match,
        c.stop_code,
        c.stop_name,
        c.stop_lat,
        c.stop_lon,
        c.location_type,
        c.parent_station,
        c.archived_at
    from combined as c
    inner join {{ ref('dim_mode') }} as m on m.mode = c.mode
    left join {{ ref('dim_location_type') }} as lt on lt.location_type = c.location_type
)

select
    {{ unknown_key() }} as stop_key,
    {{ unknown_key() }} as mode_key,
    {{ unknown_key() }} as location_type_key,
    {{ unknown_key() }} as parent_stop_key,
    'unknown' as mode,
    'unknown' as stop_id,
    'unknown' as canonical_stop_id,
    false as has_merged_match,
    null::varchar as stop_code,
    'Unknown' as stop_name,
    null::double as stop_lat,
    null::double as stop_lon,
    null::integer as location_type,
    null::varchar as parent_station,
    null::timestamptz as archived_at

union all

select
    k.stop_key,
    k.mode_key,
    k.location_type_key,
    coalesce(parent.stop_key, {{ unknown_key() }}) as parent_stop_key,
    k.mode,
    k.stop_id,
    k.canonical_stop_id,
    k.has_merged_match,
    k.stop_code,
    k.stop_name,
    k.stop_lat,
    k.stop_lon,
    k.location_type,
    k.parent_station,
    k.archived_at
from keyed as k
left join keyed as parent
    on parent.stop_id = k.parent_station
    and parent.mode = case when k.mode = 'surface' then 'subway' else k.mode end
