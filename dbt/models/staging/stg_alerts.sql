select
    alert_id,
    any_value(cause) as cause,
    any_value(effect) as effect,
    any_value(header_text) as header_text,
    description_text,
    any_value(route_ids) as route_ids,
    any_value(stop_ids) as stop_ids,
    min(first_seen_at) as first_seen_at,
    max(last_seen_at) as last_seen_at,
    max(lake_date) as lake_date,
    max(lake_hour) as lake_hour
from {{ ref('stg_alert_hours') }}
group by alert_id, description_text
