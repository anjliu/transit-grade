-- Which service_ids run on which dates, after calendar_dates exceptions.
with calendar as (
    select
        *,
        strptime(start_date, '%Y%m%d')::date as first_date,
        strptime(end_date, '%Y%m%d')::date as last_date
    from {{ gtfs('calendar') }}
),

regular as (
    select c.gtfs_feed, c.gtfs_sha, c.service_id, d.day::date as service_date
    from calendar as c
    cross join lateral unnest(generate_series(c.first_date::timestamp, c.last_date::timestamp, interval 1 day)) as d (day)
    where [c.monday, c.tuesday, c.wednesday, c.thursday, c.friday, c.saturday, c.sunday][isodow(d.day)] = '1'
),

exceptions as (
    select
        gtfs_feed, gtfs_sha, service_id,
        strptime(date, '%Y%m%d')::date as service_date,
        exception_type
    from {{ gtfs('calendar_dates') }}
),

active as (
    select * from regular
    union
    select gtfs_feed, gtfs_sha, service_id, service_date from exceptions where exception_type = '1'
)

select a.*
from active as a
inner join {{ ref('stg_gtfs_versions') }} as v
    on a.gtfs_feed = v.gtfs_feed
    and a.gtfs_sha = v.gtfs_sha
    and a.service_date between v.valid_from and v.valid_to
where not exists (
    select 1 from exceptions as e
    where e.exception_type = '2'
        and e.gtfs_feed = a.gtfs_feed
        and e.gtfs_sha = a.gtfs_sha
        and e.service_id = a.service_id
        and e.service_date = a.service_date
)
