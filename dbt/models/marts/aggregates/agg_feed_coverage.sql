-- Collection completeness by feed and Toronto hour. Check this before trusting any metric.
select
    f.feed_key,
    f.date_key,
    (tm.hour * 60)::integer as hour_time_key,
    count(*) as polls,
    count(*) filter (where not f.is_success) as failed_polls,
    count(*) filter (where f.entity_count = 0) as empty_polls,
    count(distinct f.feed_timestamp) as distinct_snapshots,
    count(distinct tm.time_key) as minutes_covered,
    round(count(distinct tm.time_key) / 60.0, 3)::double as hour_coverage,
    round(avg(f.entity_count) filter (where f.entity_count > 0), 1)::double as avg_entities
from {{ ref('fct_feed_fetch') }} as f
inner join {{ ref('dim_time') }} as tm on tm.time_key = f.time_key
group by 1, 2, 3
