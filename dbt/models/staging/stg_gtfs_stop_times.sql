select
    gtfs_feed, gtfs_sha, trip_id, stop_id,
    stop_sequence::int as stop_sequence,
    {{ gtfs_seconds('arrival_time') }} as arrival_seconds,
    {{ gtfs_seconds('departure_time') }} as departure_seconds,
    timepoint = '1' as is_timepoint,
    try_cast(shape_dist_traveled as double) as shape_dist_traveled
from {{ gtfs('stop_times') }}
