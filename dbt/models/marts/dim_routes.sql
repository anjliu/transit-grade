-- mode + route_id is the key: surface route 1 is a shuttle bus, merged route 1 is Line 1.
with ranked as (
    select
        r.*,
        case when r.gtfs_feed = 'surface' then 'surface' else 'subway' end as mode,
        row_number() over (partition by r.gtfs_feed, r.route_id order by v.archived_at desc) as recency
    from {{ ref('stg_gtfs_routes') }} as r
    inner join {{ ref('stg_gtfs_versions') }} as v using (gtfs_feed, gtfs_sha)
    where r.gtfs_feed = 'surface' or r.route_type = 1
)

select mode, route_id, route_short_name, route_long_name, route_type, route_color
from ranked
where recency = 1
