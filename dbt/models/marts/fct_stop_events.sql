-- One row per service date, trip and stop: the last prediction TTC published before it dropped off.
-- estimated_arrival_at is that prediction, not a measured arrival.
with predictions as (
    select
        *,
        case when feed = 'trips' then 'surface' else 'subway' end as mode,
        coalesce(last_predicted_at, last_seen_at) as reference_at
    from {{ ref('stg_stop_predictions') }}
),

observed_trips as (select distinct trip_id from predictions where mode = 'surface'),

schedule as (
    select
        st.trip_id, st.stop_sequence, st.stop_id, st.is_timepoint,
        t.direction_id, t.trip_headsign, d.service_date,
        {{ service_time('d.service_date', 'st.arrival_seconds') }} as scheduled_arrival_at
    from {{ ref('stg_gtfs_stop_times') }} as st
    inner join observed_trips using (trip_id)
    inner join {{ ref('stg_gtfs_trips') }} as t using (gtfs_feed, gtfs_sha, trip_id)
    inner join {{ ref('stg_service_dates') }} as d using (gtfs_feed, gtfs_sha, service_id)
    where st.gtfs_feed = 'surface'
),

-- A trip_id repeats daily, so pick the service date whose scheduled time is nearest.
matched as (
    select
        p.*,
        s.scheduled_arrival_at, s.is_timepoint, s.direction_id, s.trip_headsign,
        coalesce(
            s.service_date,
            (timezone('{{ var("local_timezone") }}', p.reference_at) - interval 4 hour)::date
        ) as service_date
    from predictions as p
    left join schedule as s
        on p.mode = 'surface'
        and p.trip_id = s.trip_id
        and p.stop_sequence = s.stop_sequence
        and p.stop_id = s.stop_id
        and abs(epoch(s.scheduled_arrival_at) - epoch(p.reference_at)) < 12 * 3600
    qualify row_number() over (
        partition by p.feed, p.trip_id, p.direction_label, p.stop_sequence, p.stop_id, p.first_seen_at
        order by abs(epoch(s.scheduled_arrival_at) - epoch(p.reference_at)) nulls last
    ) = 1
),

events as (
    select
        mode, service_date, trip_id, direction_label, stop_sequence, stop_id,
        arg_max(route_id, last_seen_at) as route_id,
        arg_max(vehicle_id, last_seen_at) as vehicle_id,
        arg_max(trip_schedule_relationship, last_seen_at) as trip_schedule_relationship,
        arg_max(stop_schedule_relationship, last_seen_at) as stop_schedule_relationship,
        any_value(direction_id) as direction_id,
        any_value(trip_headsign) as trip_headsign,
        any_value(is_timepoint) as is_timepoint,
        any_value(scheduled_arrival_at) as scheduled_arrival_at,
        arg_min(first_predicted_at, first_seen_at) as first_predicted_at,
        arg_max(last_predicted_at, last_seen_at) as estimated_arrival_at,
        min(first_seen_at) as first_seen_at,
        max(last_seen_at) as last_seen_at,
        sum(observations)::int as observations
    from matched
    group by mode, service_date, trip_id, direction_label, stop_sequence, stop_id
)

select
    *,
    date_diff('second', last_seen_at, estimated_arrival_at) as final_lead_seconds,
    -- Within a minute of arrival (or past it) when last seen, and not a leftover from hours ago.
    coalesce(date_diff('second', last_seen_at, estimated_arrival_at) between -7200 and 60, false) as is_final_estimate,
    coalesce(date_diff('second', last_seen_at, estimated_arrival_at) < -7200, false) as is_stale,
    -- Null for subway: its realtime trip_ids do not line up with scheduled times.
    date_diff('second', scheduled_arrival_at, estimated_arrival_at) as delay_seconds
from events
order by mode, route_id, service_date, trip_id, stop_sequence
