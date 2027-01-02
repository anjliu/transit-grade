with observed as (
    select distinct feed
    from {{ ref('stg_feed_fetches') }}
    where feed is not null and feed <> ''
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
