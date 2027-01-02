-- Keep every hourly GPS row. Facts de-duplicate vehicle_id and vehicle_timestamp
-- after they restrict the scan to newly ingested lake hours.
select
    vehicle_id,
    vehicle_timestamp,
    feed_timestamp,
    trip_id,
    route_id,
    trip_schedule_relationship,
    latitude,
    longitude,
    bearing,
    speed_mps,
    current_stop_sequence,
    current_status,
    stop_id,
    occupancy_status,
    "date" as lake_date,
    lpad(cast(hour as varchar), 2, '0') as lake_hour
from {{ realtime('vehicle_positions') }}
