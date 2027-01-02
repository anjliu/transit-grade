{{ config(unique_key='schedule_relationship_key') }}

with observed as (
    select distinct trip_schedule_relationship as schedule_relationship
    from {{ ref('stg_vehicle_positions') }}
    where trip_schedule_relationship is not null and trip_schedule_relationship <> ''
    {% if is_incremental() and var('incremental_hours', []) | length > 0 %}
        and {{ new_realtime_hours() }}
    {% endif %}
)

select
    {{ unknown_key() }} as schedule_relationship_key,
    'unknown' as schedule_relationship,
    'Unknown' as schedule_relationship_name

union all

select
    {{ surrogate_key(['schedule_relationship']) }} as schedule_relationship_key,
    schedule_relationship,
    schedule_relationship as schedule_relationship_name
from observed
