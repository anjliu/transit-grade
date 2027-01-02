select
    gtfs_feed, gtfs_sha, stop_id, stop_code, stop_name,
    stop_lat::double as stop_lat, stop_lon::double as stop_lon,
    try_cast(location_type as int) as location_type, parent_station,
    archived_at::timestamptz as archived_at
from {{ gtfs('stops') }}
