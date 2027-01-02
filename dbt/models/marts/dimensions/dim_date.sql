-- Calendar dates covering GTFS validity and every observed fact timestamp.
{{
    config(
        unique_key='date_key'
    )
}}

with bounds as (
    select
        least(
            coalesce((select min(valid_from) from {{ ref('stg_gtfs_versions') }}), current_date),
            coalesce((
                select min(timezone('{{ var("local_timezone") }}', vehicle_timestamp)::date)
                from {{ ref('stg_vehicle_positions') }}
            ), current_date),
            coalesce((
                select min(timezone('{{ var("local_timezone") }}', first_seen_at)::date)
                from {{ ref('stg_alerts') }}
            ), current_date),
            coalesce((
                select min(timezone('{{ var("local_timezone") }}', poll_started_at)::date)
                from {{ ref('stg_feed_fetches') }}
            ), current_date)
        ) as start_date,
        greatest(
            coalesce((select max(valid_to) from {{ ref('stg_gtfs_versions') }}), current_date),
            coalesce((
                select max(timezone('{{ var("local_timezone") }}', vehicle_timestamp)::date)
                from {{ ref('stg_vehicle_positions') }}
            ), current_date),
            coalesce((
                select max(timezone('{{ var("local_timezone") }}', last_seen_at)::date)
                from {{ ref('stg_alerts') }}
            ), current_date),
            coalesce((
                select max(timezone('{{ var("local_timezone") }}', poll_started_at)::date)
                from {{ ref('stg_feed_fetches') }}
            ), current_date)
        ) as end_date
),

days as (
    select unnest(generate_series(start_date, end_date, interval 1 day))::date as calendar_date
    from bounds
)

select
    {{ unknown_key() }} as date_key,
    null::date as calendar_date,
    null::integer as year,
    null::integer as quarter,
    null::integer as month,
    null::varchar as month_name,
    null::integer as day_of_month,
    null::integer as day_of_week,
    null::varchar as day_name,
    null::integer as iso_week,
    null::boolean as is_weekend

union all

select
    strftime(calendar_date, '%Y%m%d')::integer as date_key,
    calendar_date,
    year(calendar_date)::integer as year,
    quarter(calendar_date)::integer as quarter,
    month(calendar_date)::integer as month,
    monthname(calendar_date) as month_name,
    day(calendar_date)::integer as day_of_month,
    isodow(calendar_date)::integer as day_of_week,
    dayname(calendar_date) as day_name,
    week(calendar_date)::integer as iso_week,
    isodow(calendar_date) in (6, 7) as is_weekend
from days
