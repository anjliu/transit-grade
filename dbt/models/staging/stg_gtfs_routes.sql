select
    gtfs_feed, gtfs_sha, route_id, route_short_name, route_long_name,
    route_type::int as route_type, route_color,
    archived_at::timestamptz as archived_at
from {{ gtfs('routes') }}
