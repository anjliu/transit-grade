-- One row per vehicle GPS report. Surface vehicles only; TTC publishes none for the subway.
{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key=['vehicle_id', 'vehicle_timestamp'],
        on_schema_change='append_new_columns'
    )
}}

with source as (
    select
        v.*,
        timezone('{{ var("local_timezone") }}', v.vehicle_timestamp)::date as local_date
    from {{ ref('stg_vehicle_positions') }} as v
    {% if is_incremental() %}
    where v.feed_timestamp >= (
            select coalesce(max(feed_timestamp), '1970-01-01'::timestamptz)
                - interval '{{ var("incremental_lookback_hours") }}' hour
            from {{ this }}
        )
        or date_trunc('hour', timezone('UTC', v.feed_timestamp)) not in (
            select distinct date_trunc('hour', timezone('UTC', feed_timestamp))
            from {{ this }}
        )
    {% endif %}
)

select
    {{ surrogate_key(['s.vehicle_id', 's.vehicle_timestamp']) }} as vehicle_position_key,
    coalesce(d.date_key, {{ unknown_key() }}) as date_key,
    coalesce(tm.time_key, {{ unknown_key() }}) as time_key,
    coalesce(mode.mode_key, {{ unknown_key() }}) as mode_key,
    coalesce(veh.vehicle_key, {{ unknown_key() }}) as vehicle_key,
    coalesce(rt.route_key, {{ unknown_key() }}) as route_key,
    coalesce(tr.trip_key, {{ unknown_key() }}) as trip_key,
    coalesce(st.stop_key, {{ unknown_key() }}) as stop_key,
    coalesce(vs.vehicle_status_key, {{ unknown_key() }}) as vehicle_status_key,
    coalesce(oc.occupancy_status_key, {{ unknown_key() }}) as occupancy_status_key,
    coalesce(sr.schedule_relationship_key, {{ unknown_key() }}) as schedule_relationship_key,
    s.vehicle_id,
    s.vehicle_timestamp,
    s.feed_timestamp,
    s.local_date,
    s.trip_id,
    s.route_id,
    s.stop_id,
    s.current_stop_sequence,
    s.latitude,
    s.longitude,
    s.bearing,
    s.speed_mps,
    date_diff('second', s.vehicle_timestamp, s.feed_timestamp) as report_age_seconds,
    s.trip_id is not null as is_on_trip
from source as s
left join {{ ref('dim_date') }} as d
    on d.date_key = {{ date_key('s.vehicle_timestamp') }}
left join {{ ref('dim_time') }} as tm
    on tm.time_key = {{ time_key('s.vehicle_timestamp') }}
left join {{ ref('dim_mode') }} as mode
    on mode.mode = 'surface'
left join {{ ref('dim_vehicle') }} as veh
    on veh.vehicle_id = s.vehicle_id
left join {{ ref('dim_route') }} as rt
    on rt.mode = 'surface' and rt.route_id = s.route_id
left join {{ ref('dim_trip') }} as tr
    on tr.gtfs_feed = 'surface'
    and tr.trip_id = s.trip_id
    and s.local_date between tr.valid_from and tr.valid_to
left join {{ ref('dim_stop') }} as st
    on st.mode = 'surface' and st.stop_id = s.stop_id
left join {{ ref('dim_vehicle_status') }} as vs
    on vs.current_status = s.current_status
left join {{ ref('dim_occupancy_status') }} as oc
    on oc.occupancy_status = s.occupancy_status
left join {{ ref('dim_schedule_relationship') }} as sr
    on sr.schedule_relationship = s.trip_schedule_relationship
