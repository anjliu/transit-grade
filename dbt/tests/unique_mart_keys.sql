select 'dim_routes' as model, mode || route_id as key, count(*) as n
from {{ ref('dim_routes') }} group by all having n > 1
union all
select 'dim_stops', mode || stop_id, count(*) as n
from {{ ref('dim_stops') }} group by all having n > 1
union all
select 'fct_vehicle_positions', vehicle_id || vehicle_timestamp::varchar, count(*) as n
from {{ ref('fct_vehicle_positions') }} group by all having n > 1
union all
select 'fct_stop_events', concat_ws('|', mode, service_date, trip_id, direction_label, stop_sequence, stop_id), count(*) as n
from {{ ref('fct_stop_events') }} group by all having n > 1
