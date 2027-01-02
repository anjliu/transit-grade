select 'dim_route' as model, mode || route_id as key, count(*) as n
from {{ ref('dim_route') }} group by all having n > 1
union all
select 'dim_stop', mode || stop_id, count(*) as n
from {{ ref('dim_stop') }} group by all having n > 1
union all
select 'dim_trip', gtfs_feed || gtfs_sha || trip_id, count(*) as n
from {{ ref('dim_trip') }} group by all having n > 1
union all
select 'dim_vehicle', vehicle_id, count(*) as n
from {{ ref('dim_vehicle') }} group by all having n > 1
union all
select 'fct_vehicle_position', vehicle_id || vehicle_timestamp::varchar, count(*) as n
from {{ ref('fct_vehicle_position') }} group by all having n > 1
union all
select 'fct_alert', concat_ws('|', alert_id, description_text), count(*) as n
from {{ ref('fct_alert') }} group by all having n > 1
union all
select 'fct_feed_fetch', concat_ws('|', feed, poll_started_at::varchar, fetched_at::varchar), count(*) as n
from {{ ref('fct_feed_fetch') }} group by all having n > 1
union all
select 'bridge_alert_route', alert_key::varchar || route_key::varchar, count(*) as n
from {{ ref('bridge_alert_route') }} group by all having n > 1
union all
select 'bridge_alert_stop', alert_key::varchar || stop_key::varchar, count(*) as n
from {{ ref('bridge_alert_stop') }} group by all having n > 1
