select
    gtfs_feed, gtfs_sha, trip_id, route_id, service_id, trip_headsign,
    direction_id::int as direction_id, block_id, shape_id,
    archived_at::timestamptz as archived_at
from {{ gtfs('trips') }}
