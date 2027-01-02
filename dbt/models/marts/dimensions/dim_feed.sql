{{ config(unique_key='feed_key') }}

with observed as (
    select distinct feed
    from {{ ref('stg_feed_fetches') }}
    where feed is not null and feed <> ''
    {% if is_incremental() and var('incremental_hours', []) | length > 0 %}
        and {{ new_realtime_hours() }}
    {% endif %}
)

select
    {{ unknown_key() }} as feed_key,
    'unknown' as feed,
    'Unknown' as feed_name

union all

select
    {{ surrogate_key(['feed']) }} as feed_key,
    feed,
    feed as feed_name
from observed
