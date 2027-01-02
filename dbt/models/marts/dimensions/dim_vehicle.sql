with observed as (
    select distinct vehicle_id
    from {{ ref('stg_vehicle_positions') }}
    where vehicle_id is not null and vehicle_id <> ''
)

select
    {{ unknown_key() }} as vehicle_key,
    'unknown' as vehicle_id

union all

select
    {{ surrogate_key(['vehicle_id']) }} as vehicle_key,
    vehicle_id
from observed
