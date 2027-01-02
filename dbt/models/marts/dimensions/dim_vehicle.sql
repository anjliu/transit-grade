{{ config(unique_key='vehicle_key') }}

with observed as (
    select
        vehicle_id,
        min(vehicle_timestamp) as first_seen_at,
        max(vehicle_timestamp) as last_seen_at
    from {{ ref('stg_vehicle_positions') }}
    where vehicle_id is not null and vehicle_id <> ''
    {% if is_incremental() and var('incremental_hours', []) | length > 0 %}
        and {{ new_realtime_hours() }}
    {% elif is_incremental() %}
        and vehicle_timestamp > (
            select coalesce(max(last_seen_at), '1970-01-01'::timestamptz)
            from {{ this }}
        )
    {% endif %}
    group by vehicle_id
)

select
    {{ unknown_key() }} as vehicle_key,
    'unknown' as vehicle_id,
    null::timestamptz as first_seen_at,
    null::timestamptz as last_seen_at

union all

select
    {{ surrogate_key(['o.vehicle_id']) }} as vehicle_key,
    o.vehicle_id,
    least(
        o.first_seen_at,
        coalesce(existing.first_seen_at, o.first_seen_at)
    ) as first_seen_at,
    greatest(
        o.last_seen_at,
        coalesce(existing.last_seen_at, o.last_seen_at)
    ) as last_seen_at
from observed as o
{% if is_incremental() %}
left join {{ this }} as existing on existing.vehicle_id = o.vehicle_id
{% else %}
left join (
    select
        cast(null as varchar) as vehicle_id,
        cast(null as timestamptz) as first_seen_at,
        cast(null as timestamptz) as last_seen_at
    where false
) as existing on existing.vehicle_id = o.vehicle_id
{% endif %}
