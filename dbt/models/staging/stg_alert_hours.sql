-- One alert observation per lake hour, before archive-wide aggregation.
select
    alert_id,
    cause,
    effect,
    header_text,
    description_text,
    route_ids,
    stop_ids,
    first_seen_at,
    last_seen_at,
    "date" as lake_date,
    lpad(cast(hour as varchar), 2, '0') as lake_hour
from {{ realtime('alerts') }}
