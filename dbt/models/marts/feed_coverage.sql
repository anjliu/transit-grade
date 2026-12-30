-- How complete collection was per feed and hour. Check this before trusting any metric.
select
    feed,
    date_trunc('hour', timezone('{{ var("local_timezone") }}', poll_started_at)) as local_hour,
    count(*) as polls,
    count(*) filter (where error is not null) as failed_polls,
    count(*) filter (where entity_count = 0) as empty_polls,
    count(distinct feed_timestamp) as distinct_snapshots,
    count(distinct date_trunc('minute', poll_started_at)) as minutes_covered,
    round(count(distinct date_trunc('minute', poll_started_at)) / 60.0, 3) as hour_coverage,
    round(avg(entity_count) filter (where entity_count > 0), 1) as avg_entities
from {{ ref('stg_feed_fetches') }}
group by 1, 2
order by 2, 1
