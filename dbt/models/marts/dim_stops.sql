-- One row per ID used in the realtime feeds, with the merged-feed ID as the shared public key.
with latest as (
    select s.*
    from {{ ref('stg_gtfs_stops') }} as s
    inner join {{ ref('stg_gtfs_versions') }} as v using (gtfs_feed, gtfs_sha)
    qualify row_number() over (partition by s.gtfs_feed, s.stop_id order by v.archived_at desc) = 1
),

merged as (select * from latest where gtfs_feed = 'merged'),

surface as (select * from latest where gtfs_feed = 'surface')

select
    'surface' as mode,
    s.stop_id,
    coalesce(m.stop_id, 'surface:' || s.stop_id) as canonical_stop_id,
    m.stop_id is not null as has_merged_match,
    s.stop_code, s.stop_name, s.stop_lat, s.stop_lon,
    m.parent_station
from surface as s
left join merged as m on s.stop_code = m.stop_id

union all

select
    'subway', stop_id, stop_id, true, stop_code, stop_name, stop_lat, stop_lon, parent_station
from merged
