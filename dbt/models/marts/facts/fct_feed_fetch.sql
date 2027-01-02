-- One collector poll of one realtime feed.
{{
    config(
        unique_key='feed_fetch_key'
    )
}}

select
    {{ surrogate_key(['f.feed', 'f.poll_started_at', 'f.fetched_at']) }} as feed_fetch_key,
    coalesce(d.date_key, {{ unknown_key() }}) as date_key,
    coalesce(tm.time_key, {{ unknown_key() }}) as time_key,
    coalesce(feed.feed_key, {{ unknown_key() }}) as feed_key,
    f.feed,
    f.poll_started_at,
    f.fetched_at,
    f.feed_timestamp,
    f.lake_date,
    f.lake_hour,
    f.status_code::integer as status_code,
    f.byte_length::bigint as byte_length,
    f.elapsed_ms::integer as elapsed_ms,
    f.entity_count::integer as entity_count,
    f.error,
    f.error is null as is_success
from {{ ref('stg_feed_fetches') }} as f
left join {{ ref('dim_date') }} as d
    on d.date_key = {{ date_key('f.poll_started_at') }}
left join {{ ref('dim_time') }} as tm
    on tm.time_key = {{ time_key('f.poll_started_at') }}
left join {{ ref('dim_feed') }} as feed
    on feed.feed = f.feed
{% if is_incremental() %}
where {{ new_realtime_hours() }}
{% endif %}
