-- One row per service date, trip and stop: the last prediction TTC published before it dropped off.
-- estimated_arrival_at is that prediction, not a measured arrival.
-- Disabled until prediction facts are needed again.
{{
    config(
        enabled=false,
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='event_key',
        on_schema_change='sync_all_columns'
    )
}}

{% set lookback = var('incremental_lookback_hours') %}

with
{% if is_incremental() %}
loaded_hours as (
    select distinct date_trunc('hour', timezone('UTC', last_seen_at)) as utc_hour
    from {{ this }}
),

-- New hours, plus a lookback so a stop that is still being predicted can change.
changed_predictions as (
    select *
    from {{ ref('stg_stop_predictions') }}
    where last_seen_at >= (
            select coalesce(max(last_seen_at), '1970-01-01'::timestamptz)
                - interval '{{ lookback }}' hour
            from {{ this }}
        )
        or date_trunc('hour', timezone('UTC', last_seen_at)) not in (
            select utc_hour from loaded_hours
        )
),

changed_keys as (
    select distinct feed, trip_id, direction_label, stop_sequence, stop_id
    from changed_predictions
),

changed_bounds as (
    select
        min(last_seen_at) - interval '{{ lookback }}' hour as start_at,
        max(last_seen_at) + interval '{{ lookback }}' hour as end_at
    from changed_predictions
),
{% endif %}

predictions as (
    select
        p.*,
        case when p.feed = 'trips' then 'surface' else 'subway' end as mode,
        coalesce(p.last_predicted_at, p.last_seen_at) as reference_at
    from {{ ref('stg_stop_predictions') }} as p
    {% if is_incremental() %}
    inner join changed_keys as k
        on p.feed = k.feed
        and p.trip_id = k.trip_id
        and coalesce(p.direction_label, '') = coalesce(k.direction_label, '')
        and p.stop_sequence = k.stop_sequence
        and p.stop_id = k.stop_id
    inner join changed_bounds as b
        on p.last_seen_at between b.start_at and b.end_at
    {% endif %}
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
        -- Hourly rows can share first_seen_at, so last_seen_at keeps each hour distinct.
        partition by p.feed, p.trip_id, p.direction_label, p.stop_sequence, p.stop_id,
            p.first_seen_at, p.last_seen_at
        order by
            abs(epoch(s.scheduled_arrival_at) - epoch(p.reference_at)) nulls last,
            s.service_date,
            s.scheduled_arrival_at
    ) = 1
),

events as (
    select
        mode, service_date, trip_id, direction_label, stop_sequence, stop_id,
        arg_max(route_id, (last_seen_at, first_seen_at)) as route_id,
        arg_max(vehicle_id, (last_seen_at, first_seen_at)) as vehicle_id,
        arg_max(trip_schedule_relationship, (last_seen_at, first_seen_at)) as trip_schedule_relationship,
        arg_max(stop_schedule_relationship, (last_seen_at, first_seen_at)) as stop_schedule_relationship,
        arg_max(direction_id, (last_seen_at, first_seen_at)) as direction_id,
        arg_max(trip_headsign, (last_seen_at, first_seen_at)) as trip_headsign,
        arg_max(is_timepoint, (last_seen_at, first_seen_at)) as is_timepoint,
        arg_max(scheduled_arrival_at, (last_seen_at, first_seen_at)) as scheduled_arrival_at,
        arg_min(first_predicted_at, (first_seen_at, last_seen_at)) as first_predicted_at,
        arg_max(last_predicted_at, (last_seen_at, first_seen_at)) as estimated_arrival_at,
        min(first_seen_at) as first_seen_at,
        max(last_seen_at) as last_seen_at,
        sum(observations)::int as observations
    from matched
    group by mode, service_date, trip_id, direction_label, stop_sequence, stop_id
)

select
    md5(concat_ws(
        '|',
        mode,
        service_date::varchar,
        trip_id,
        coalesce(direction_label, ''),
        stop_sequence::varchar,
        stop_id
    )) as event_key,
    *,
    date_diff('second', last_seen_at, estimated_arrival_at) as final_lead_seconds,
    -- Within a minute of arrival (or past it) when last seen, and not a leftover from hours ago.
    coalesce(date_diff('second', last_seen_at, estimated_arrival_at) between -7200 and 60, false) as is_final_estimate,
    coalesce(date_diff('second', last_seen_at, estimated_arrival_at) < -7200, false) as is_stale,
    -- Null for subway: its realtime trip_ids do not line up with scheduled times.
    date_diff('second', scheduled_arrival_at, estimated_arrival_at) as delay_seconds
from events
