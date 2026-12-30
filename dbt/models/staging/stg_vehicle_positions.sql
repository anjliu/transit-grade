-- The same report can straddle two hourly files, so de-duplicate again across hours.
select *
from {{ realtime('vehicle_positions') }}
qualify row_number() over (partition by vehicle_id, vehicle_timestamp order by feed_timestamp) = 1
