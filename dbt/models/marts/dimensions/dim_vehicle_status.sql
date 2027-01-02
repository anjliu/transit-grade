{{ config(unique_key='vehicle_status_key') }}

with observed as (
    select distinct current_status
    from {{ ref('stg_vehicle_positions') }}
    where current_status is not null and current_status <> ''
    {% if is_incremental() and var('incremental_hours', []) | length > 0 %}
        and {{ new_realtime_hours() }}
    {% endif %}
)

select
    {{ unknown_key() }} as vehicle_status_key,
    'unknown' as current_status,
    'Unknown' as current_status_name

union all

select
    {{ surrogate_key(['current_status']) }} as vehicle_status_key,
    current_status,
    current_status as current_status_name
from observed
