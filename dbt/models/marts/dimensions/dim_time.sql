-- Minute-of-day clock, plus the unknown member. time_key 0 is 00:00; 1439 is 23:59.
{{ config(unique_key='time_key') }}

select
    {{ unknown_key() }}::integer as time_key,
    null::integer as hour,
    null::integer as minute,
    null::varchar as time_label,
    null::varchar as period_of_day

union all

select
    minute_of_day::integer as time_key,
    (minute_of_day // 60)::integer as hour,
    (minute_of_day % 60)::integer as minute,
    lpad((minute_of_day // 60)::varchar, 2, '0')
        || ':'
        || lpad((minute_of_day % 60)::varchar, 2, '0') as time_label,
    case
        when minute_of_day < 6 * 60 then 'overnight'
        when minute_of_day < 12 * 60 then 'morning'
        when minute_of_day < 17 * 60 then 'afternoon'
        else 'evening'
    end as period_of_day
from range(0, 1440) as t(minute_of_day)
