select
    feed,
    poll_started_at,
    fetched_at,
    status_code,
    byte_length,
    elapsed_ms,
    payload_sha256,
    feed_timestamp,
    entity_count,
    error,
    bundle,
    "date" as lake_date,
    lpad(cast(hour as varchar), 2, '0') as lake_hour
from {{ realtime('feed_fetches') }}
