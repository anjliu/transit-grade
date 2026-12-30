select
    v.*,
    timezone('{{ var("local_timezone") }}', v.vehicle_timestamp)::date as local_date,
    date_diff('second', v.vehicle_timestamp, v.feed_timestamp) as report_age_seconds,
    v.trip_id is not null as is_on_trip
from {{ ref('stg_vehicle_positions') }} as v
order by v.route_id, v.vehicle_id, v.vehicle_timestamp
