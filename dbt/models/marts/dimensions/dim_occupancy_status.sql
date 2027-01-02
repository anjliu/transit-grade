with observed as (
    select distinct occupancy_status
    from {{ ref('stg_vehicle_positions') }}
    where occupancy_status is not null and occupancy_status <> ''
)

select
    {{ unknown_key() }} as occupancy_status_key,
    'unknown' as occupancy_status,
    'Unknown' as occupancy_status_name

union all

select
    {{ surrogate_key(['occupancy_status']) }} as occupancy_status_key,
    occupancy_status,
    occupancy_status as occupancy_status_name
from observed
